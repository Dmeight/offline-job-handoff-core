"""Local durable workflow queue. Lease ownership fences DB writes, not external side effects."""
from contextlib import contextmanager
import json
import math
import sqlite3
import time
import uuid

TERMINAL={"done","failed","stopped","blocked"}

def delivery_kind(kind):
    return any(x in kind.casefold() for x in ("publish","deliver","upload"))

def encode(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)

def valid(s):
    if not isinstance(s,str) or not s.strip():
        raise ValueError("nonempty identifier required")
    return s

def stamp(x):
    x=time.time() if x is None else x
    if type(x) not in (float,int) or not math.isfinite(x):
        raise ValueError("invalid timestamp")
    return x

def interval(x,positive=False):
    x=stamp(x) if x is not None else -1
    if x<0 or (positive and x==0):
        raise ValueError("invalid interval")
    return x

class LostLease(RuntimeError):
    pass

class Queue:
    def __init__(self,path):
        self.path=str(path)
        if self.path==":memory:":
            raise ValueError("durable file required")
        with self._tx() as c:
            for sql in (
                "CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,channel TEXT,kind TEXT,payload TEXT,spec TEXT,state TEXT,priority INTEGER,available_at REAL,max_attempts INTEGER,attempt INTEGER DEFAULT 0,worker TEXT,token TEXT,lease_until REAL,checkpoint TEXT,result TEXT,error TEXT)",
                "CREATE INDEX IF NOT EXISTS job_state ON jobs(state,channel,available_at,priority)",
                "CREATE TABLE IF NOT EXISTS deps(job_id TEXT REFERENCES jobs(id),parent_id TEXT REFERENCES jobs(id),PRIMARY KEY(job_id,parent_id))",
                "CREATE TABLE IF NOT EXISTS pauses(scope TEXT PRIMARY KEY)",
                "CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY,time REAL,job_id TEXT,event TEXT,data TEXT)",
                "CREATE TRIGGER IF NOT EXISTS outbox_no_update BEFORE UPDATE ON outbox BEGIN SELECT RAISE(ABORT,'immutable outbox'); END",
                "CREATE TRIGGER IF NOT EXISTS outbox_no_delete BEFORE DELETE ON outbox BEGIN SELECT RAISE(ABORT,'immutable outbox'); END",
            ): c.execute(sql)

    @contextmanager
    def _tx(self):
        c=sqlite3.connect(self.path,timeout=20,isolation_level=None)
        c.row_factory=sqlite3.Row
        try:
            c.execute("PRAGMA foreign_keys=ON")
            c.execute("BEGIN IMMEDIATE")
            yield c
            c.commit()
        except BaseException:
            c.rollback()
            raise
        finally:
            c.close()

    def _event(self,c,t,id,ev,data=None):
        c.execute("INSERT INTO outbox(time,job_id,event,data) VALUES(?,?,?,?)",(t,id,ev,encode(data)))

    def _dict(self,r):
        if r is None:return None
        d=dict(r);d.pop("spec",None)
        for k in ("payload","checkpoint","result"):
            d[k]=json.loads(d[k]) if d[k] is not None else None
        d["job_id"]=d["id"]
        return d

    def _get(self,c,j):
        return c.execute("SELECT * FROM jobs WHERE id=?",(j,)).fetchone()

    def add(self,job_id,channel,kind,payload,*,depends_on=(),priority=0,not_before=None,max_attempts=3):
        j,ch,k=map(valid,(job_id,channel,kind))
        if isinstance(depends_on,str): raise ValueError("dependencies must be a sequence")
        deps=sorted(set(map(valid,depends_on)))
        if j in deps or type(priority) is not int or type(max_attempts) is not int or max_attempts<1:
            raise ValueError("invalid job specification")
        at=stamp(not_before)
        spec=encode([ch,k,payload,deps,priority,not_before,max_attempts])
        with self._tx() as c:
            old=self._get(c,j)
            if old:
                if old["spec"]!=spec: raise ValueError("idempotency conflict")
                return self._dict(old)
            for p in deps:
                if not self._get(c,p): raise ValueError(f"unknown dependency: {p}")
            c.execute("INSERT INTO jobs(id,channel,kind,payload,spec,state,priority,available_at,max_attempts) VALUES(?,?,?,?,?,'queued',?,?,?)",
                      (j,ch,k,encode(payload),spec,priority,at,max_attempts))
            c.executemany("INSERT INTO deps VALUES(?,?)",((j,p) for p in deps))
            self._event(c,time.time(),j,"added",{"channel":ch,"kind":k,"dependencies":deps})
            return self._dict(self._get(c,j))

    def _state(self,c,j,t,state,ev,*,at=None,error=None,result=None):
        c.execute("UPDATE jobs SET state=?,available_at=COALESCE(?,available_at),worker=NULL,token=NULL,lease_until=NULL,error=?,result=? WHERE id=?",
                  (state,at,error,encode(result),j))
        self._event(c,t,j,ev,{"state":state,"error":error,"available_at":at})

    def _recover(self,c,t):
        for r in c.execute("SELECT id,attempt,max_attempts,kind FROM jobs WHERE state='running' AND lease_until<=?",(t,)).fetchall():
            state="queued" if r["attempt"]<r["max_attempts"] and not delivery_kind(r["kind"]) else "failed"
            self._state(c,r["id"],t,state,"lease_expired",at=t,error="lease expired")
        while True:
            rows=c.execute("""SELECT DISTINCT j.id FROM jobs j JOIN deps d ON d.job_id=j.id JOIN jobs p ON p.id=d.parent_id
                           WHERE j.state='queued' AND p.state IN ('failed','stopped','blocked')""").fetchall()
            if not rows:break
            for r in rows:self._state(c,r["id"],t,"blocked","dependency_blocked",error="dependency did not complete")

    def recover(self,*,now=None):
        with self._tx() as c:self._recover(c,stamp(now))

    def claim(self,worker,*,lease_seconds=60,channel=None,kinds=None,max_running=None,now=None):
        """Claim one job. None is unrestricted; an empty kind list denies all."""
        valid(worker);ttl=interval(lease_seconds,True)
        k = tuple(map(valid, kinds)) if kinds is not None else ()
        if kinds is not None and not k:
            return None
        with self._tx() as c:
            t=stamp(now)
            self._recover(c,t)
            if max_running is not None:
                if type(max_running) is not int or max_running<1:raise ValueError("invalid concurrency limit")
                if c.execute("SELECT count(*) FROM jobs WHERE state='running'").fetchone()[0]>=max_running:return None
            clause=(" AND j.kind IN ("+",".join("?" for _ in k)+")") if k else ""
            r=c.execute("""SELECT j.id FROM jobs j WHERE j.state='queued' AND j.available_at<=?
                AND (? IS NULL OR j.channel=?)
                AND NOT EXISTS(SELECT 1 FROM pauses WHERE scope='*' OR scope='c:'||j.channel)
                AND NOT EXISTS(SELECT 1 FROM deps d JOIN jobs p ON p.id=d.parent_id WHERE d.job_id=j.id AND p.state<>'done')
                """+clause+" ORDER BY j.priority DESC,j.available_at,j.rowid LIMIT 1",(t,channel,channel,*k)).fetchone()
            if not r:return None
            j=r["id"];token=uuid.uuid4().hex
            c.execute("UPDATE jobs SET state='running',attempt=attempt+1,worker=?,token=?,lease_until=?,error=NULL WHERE id=?",
                      (worker,token,t+ttl,j))
            row=self._get(c,j)
            self._event(c,t,j,"claimed",{"worker":worker,"attempt":row["attempt"],"lease_until":t+ttl})
            return self._dict(row)

    def _own(self,c,j,token,t):
        r=self._get(c,j)
        if not r or not token or r["state"]!="running" or r["token"]!=token or r["lease_until"]<=t:
            raise LostLease(f"lease lost for {j}")
        return r

    def heartbeat(self,job_id,token,*,lease_seconds=60,now=None):
        ttl=interval(lease_seconds,True)
        with self._tx() as c:
            t=stamp(now);r=self._own(c,job_id,token,t)
            end=max(r["lease_until"],t+ttl)
            c.execute("UPDATE jobs SET lease_until=? WHERE id=?",(end,job_id))
            return end

    def checkpoint(self,job_id,token,data,*,now=None):
        with self._tx() as c:
            t=stamp(now);self._own(c,job_id,token,t)
            c.execute("UPDATE jobs SET checkpoint=? WHERE id=?",(encode(data),job_id))
            self._event(c,t,job_id,"checkpoint")
            return self._dict(self._get(c,job_id))

    def complete(self,job_id,token,result=None,*,now=None):
        with self._tx() as c:
            t=stamp(now);self._own(c,job_id,token,t)
            self._state(c,job_id,t,"done","completed",result=result)
            return self._dict(self._get(c,job_id))

    def fail(self,job_id,token,error,*,retry_delay=None,now=None):
        valid(error);delay=interval(retry_delay) if retry_delay is not None else None
        with self._tx() as c:
            t=stamp(now);r=self._own(c,job_id,token,t)
            retry=delay is not None and r["attempt"]<r["max_attempts"] and not delivery_kind(r["kind"])
            self._state(c,job_id,t,"queued" if retry else "failed","retry_scheduled" if retry else "failed",
                        at=t+delay if retry else None,error=error)
            if not retry:self._recover(c,t)
            return self._dict(self._get(c,job_id))

    def defer(self,job_id,token,delay,*,now=None):
        delay=interval(delay)
        with self._tx() as c:
            t=stamp(now);r=self._own(c,job_id,token,t)
            if delivery_kind(r["kind"]):raise ValueError("delivery jobs cannot be deferred after claim")
            c.execute("UPDATE jobs SET attempt=attempt-1 WHERE id=?",(job_id,))
            self._state(c,job_id,t,"queued","deferred",at=t+delay)
            return self._dict(self._get(c,job_id))

    def pause(self,channel=None):
        scope="*" if channel is None else "c:"+valid(channel)
        with self._tx() as c:
            if c.execute("INSERT OR IGNORE INTO pauses VALUES(?)",(scope,)).rowcount:
                self._event(c,time.time(),None,"paused",{"channel":channel})

    def resume(self,channel=None):
        scope="*" if channel is None else "c:"+valid(channel)
        with self._tx() as c:
            if c.execute("DELETE FROM pauses WHERE scope=?",(scope,)).rowcount:
                self._event(c,time.time(),None,"resumed",{"channel":channel})

    def stop(self,job_id):
        with self._tx() as c:
            r=self._get(c,job_id)
            if not r:raise KeyError(job_id)
            if r["state"] not in TERMINAL:
                t=time.time();self._state(c,job_id,t,"stopped","stopped");self._recover(c,t)
            return self._dict(self._get(c,job_id))

    def get(self,job_id):
        with self._tx() as c:return self._dict(self._get(c,job_id))

    def events(self,after=0,*,limit=1000):
        if type(after) is not int or after<0 or type(limit) is not int or not 1<=limit<=10000:
            raise ValueError("invalid pagination")
        with self._tx() as c:
            return [dict(r,data=json.loads(r["data"])) for r in
                    c.execute("SELECT * FROM outbox WHERE seq>? ORDER BY seq LIMIT ?",(after,limit))]

    def retry(self,job_id,*,extra_attempts=1,now=None):
        """Explicitly retry a failed non-delivery job. Never resets attempt history."""
        if type(extra_attempts) is not int or extra_attempts<1:
            raise ValueError("extra_attempts must be a positive integer")
        with self._tx() as c:
            t=stamp(now);r=self._get(c,job_id)
            if not r:raise KeyError(job_id)
            if r["state"]!="failed" or delivery_kind(r["kind"]):
                raise ValueError("only failed non-delivery jobs are manually retryable")
            c.execute("UPDATE jobs SET max_attempts=MAX(max_attempts,attempt)+? WHERE id=?",(extra_attempts,job_id))
            self._state(c,job_id,t,"queued","manual_retry",at=t)
            while True:
                rows=c.execute("""SELECT j.id FROM jobs j WHERE j.state='blocked' AND NOT EXISTS (
                    SELECT 1 FROM deps d JOIN jobs p ON p.id=d.parent_id WHERE d.job_id=j.id
                    AND p.state IN ('failed','stopped','blocked'))""").fetchall()
                if not rows:break
                for row in rows:self._state(c,row["id"],t,"queued","dependency_retry_unblocked")
            return self._dict(self._get(c,job_id))

    def all_jobs(self,*,channel=None,state=None):
        with self._tx() as c:
            return [self._dict(r) for r in c.execute(
                "SELECT * FROM jobs WHERE (? IS NULL OR channel=?) AND (? IS NULL OR state=?) ORDER BY rowid",
                (channel,channel,state,state))]
