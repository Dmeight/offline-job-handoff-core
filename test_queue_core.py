import concurrent.futures
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from queue_core import Queue, LostLease

def get_one(path):
    q=Queue(path)
    return q.claim(str(os.getpid()),now=1)

class TestQueue(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"queue.db"
        self.q=Queue(self.path)

    def add(self,j,channel="a",kind="render",**kw):
        return self.q.add(j,channel,kind,{"job":j},not_before=0,**kw)

    def test_idempotency_and_dependency_order(self):
        self.add("x");self.add("x");self.add("y",depends_on=["x"],priority=3)
        with self.assertRaises(ValueError):self.add("x","b")
        with self.assertRaises(ValueError):self.add("z",depends_on=["missing"])
        x=self.q.claim("worker",now=1)
        self.assertEqual(x["job_id"],"x")
        self.assertIsNone(self.q.claim("worker",now=1))
        self.q.complete("x",x["token"],now=2)
        self.assertEqual(self.q.claim("worker",now=2)["id"],"y")

    def test_capacity_and_atomic_claim_1_to_20_channels(self):
        for n in range(1,21):
            with self.subTest(channels=n),tempfile.TemporaryDirectory() as folder:
                path=Path(folder)/"test.db";q=Queue(path)
                for j in range(n):q.add(str(j),f"c{j}","render",{},not_before=0)
                with concurrent.futures.ThreadPoolExecutor(max_workers=8) as p:
                    claims=list(p.map(get_one,[path]*(n+4)))
                ids=[r["id"] for r in claims if r]
                self.assertEqual(sorted(ids),sorted(map(str,range(n))))

    def test_real_process_exit_recovery_and_fencing(self):
        self.add("x",max_attempts=2)
        code="from queue_core import Queue;import sys,os;q=Queue(sys.argv[1]); j=q.claim('crashed',now=1,lease_seconds=2);q.checkpoint('x',j['token'],{'frame':8},now=2);os._exit(9)"
        p=subprocess.run([sys.executable,"-B","-c",code,str(self.path)],cwd=Path(__file__).parent)
        self.assertEqual(p.returncode,9)
        old=self.q.get("x")["token"]
        fresh=Queue(self.path).claim("fresh",now=3)
        self.assertEqual(fresh["checkpoint"],{"frame":8})
        self.assertEqual(fresh["attempt"],2)
        for f in (lambda:self.q.complete("x",old,now=3),lambda:self.q.checkpoint("x",old,{},now=3),lambda:self.q.heartbeat("x",old,now=3)):
            with self.assertRaises(LostLease):f()
        self.q.complete("x",fresh["token"],{"ok":1},now=4)
        self.assertEqual(self.q.get("x")["result"],{"ok":1})

    def test_defer_retry_and_manual_unblock(self):
        self.add("x",max_attempts=2);self.add("y",depends_on=["x"])
        t=self.q.claim("w",now=1)
        self.q.defer("x",t["token"],10,now=1)
        self.assertIsNone(self.q.claim("w",now=10))
        t=self.q.claim("w",now=11)
        self.assertEqual(t["attempt"],1)
        self.q.fail("x",t["token"],"transient",retry_delay=1,now=11)
        t=self.q.claim("w",now=12)
        self.q.fail("x",t["token"],"permanent",retry_delay=1,now=12)
        self.assertEqual(self.q.get("y")["state"],"blocked")
        self.q.retry("x",now=13);self.assertEqual(self.q.get("y")["state"],"queued")
        t=self.q.claim("w",now=13);self.assertEqual(t["attempt"],3)
        self.q.complete("x",t["token"],now=13)
        self.assertEqual(self.q.claim("w",now=13)["id"],"y")
        with self.assertRaises(ValueError):self.q.retry("x")

    def test_pause_stop_and_pagination(self):
        self.add("a");self.add("b","b");self.q.pause("a")
        b=self.q.claim("w",now=1);self.assertEqual(b["id"],"b")
        self.q.pause();self.q.resume("a")
        self.assertIsNone(self.q.claim("w",now=1));self.q.resume()
        a=self.q.claim("w",now=1);self.q.stop("a")
        with self.assertRaises(LostLease):self.q.complete("a",a["token"],now=1)
        self.assertEqual(self.q.all_jobs(channel="a")[0]["state"],"stopped")
        ev=self.q.events(limit=2);self.assertEqual(len(ev),2)
        self.assertEqual(self.q.events(ev[-1]["seq"])[0]["seq"],3)
        with closing(sqlite3.connect(self.path)) as c, c, closing(c.cursor()) as cur:
            with self.assertRaises(sqlite3.IntegrityError):
                cur.execute("DELETE FROM outbox")
        # Retain both objects: POSIX permits unlinking an open file, so test
        # physical handle closure directly instead of relying on temp cleanup.
        with self.assertRaises(sqlite3.ProgrammingError):
            c.execute("SELECT 1")
        with self.assertRaises(sqlite3.ProgrammingError):
            cur.execute("SELECT 1")

    def test_empty_kind_allowlist_claims_nothing(self):
        self.add("low", kind="verify")
        self.add("high", kind="render", priority=9)
        self.assertIsNone(self.q.claim("worker", kinds=[], now=1))
        self.assertIsNone(self.q.claim("worker", kinds=iter(()), now=1))
        self.assertEqual({j["state"] for j in self.q.all_jobs()}, {"queued"})
        self.assertEqual(self.q.claim("worker", kinds=["verify"], now=1)["id"], "low")
        self.assertEqual(self.q.claim("worker", kinds=None, now=1)["id"], "high")

    def test_expired_terminal_and_manual_publish_denial(self):
        self.add("x",kind="publish",max_attempts=3)
        self.q.claim("w",now=1,lease_seconds=2)
        self.assertIsNone(self.q.claim("w",now=3))
        self.assertEqual(self.q.get("x")["state"],"failed")
        with self.assertRaises(ValueError):self.q.retry("x")

    def test_delivery_unknown_result_is_not_retried(self):
        for kind in ("publish", "upload", "deliver"):
            with self.subTest(kind=kind):
                self.add(kind, kind=kind, max_attempts=3)
                leased = self.q.claim("delivery-worker", kinds=[kind], now=1)
                row = self.q.fail(kind, leased["token"], "remote result unknown",
                                  retry_delay=1, now=2)
                self.assertEqual(row["state"], "failed")
                self.assertIsNone(self.q.claim("second-worker", kinds=[kind], now=20))
                with self.assertRaises(ValueError):
                    self.q.retry(kind, now=20)

if __name__=="__main__":
    unittest.main()
