"""Repeatable offline demo using the unchanged queue; no external side effects."""
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

from queue_core import LostLease, Queue


def child(db):
    q = Queue(db)
    job = q.claim("demo-worker-1", now=1, lease_seconds=3)
    q.checkpoint(job["id"], job["token"], {"steps_done": 2}, now=2)
    print("worker 1: checkpoint 2 committed, exiting abruptly", flush=True)
    os._exit(9)


def main():
    with tempfile.TemporaryDirectory(prefix="handoff-demo-") as root:
        db = Path(root) / "demo.sqlite"
        q = Queue(db)
        for _ in range(2):
            q.add("demo", "examples", "verify", {"fixture": "synthetic"}, not_before=0)
        assert len(q.all_jobs()) == 1
        print("queue: duplicate delivery accepted as one job", flush=True)
        run = subprocess.run([sys.executable, "-B", str(Path(__file__).resolve()),
                              "--child", str(db)], check=False, timeout=15)
        assert run.returncode == 9
        q = Queue(db)
        old = q.get("demo")["token"]
        assert q.claim("too-early", now=3) is None
        job = q.claim("demo-worker-2", now=4)
        assert job["checkpoint"] == {"steps_done": 2} and job["attempt"] == 2
        print("worker 2: expired lease reclaimed; checkpoint 2 recovered")
        try:
            q.complete("demo", old, now=4)
        except LostLease:
            print("queue: stale completion rejected")
        else:
            raise RuntimeError("stale lease accepted")
        q.complete("demo", job["token"], {"verified": True}, now=5)
        assert q.get("demo")["state"] == "done" and q.claim("replay", now=6) is None
        with closing(sqlite3.connect(db)) as conn, closing(conn.cursor()) as cur:
            cur.execute("PRAGMA integrity_check")
            assert cur.fetchone() == ("ok",)
        print("result: 1 completion, 0 extra claims, SQLite integrity OK")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        child(sys.argv[2])
    elif len(sys.argv) == 1:
        main()
    else:
        raise SystemExit("Usage: python demo_recovery.py")
