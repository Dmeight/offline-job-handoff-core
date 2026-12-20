"""Minimal offline queue inspection and verify-only enqueue CLI."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys

from queue_core import Queue


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path, help="local SQLite file")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="initialize a local queue")
    enqueue = commands.add_parser("enqueue", help="record a verification job; execute nothing")
    enqueue.add_argument("job_id")
    enqueue.add_argument("--channel", default="local")
    status = commands.add_parser("status", help="inspect one job")
    status.add_argument("job_id")
    commands.add_parser("list", help="list jobs")
    cli = parser.parse_args(argv)
    try:
        if cli.command != "init" and not cli.db.is_file():
            parser.error("queue does not exist; run init first")
        queue = Queue(cli.db)
        if cli.command == "init":
            result = {"initialized": True}
        elif cli.command == "enqueue":
            queue.add(cli.job_id, cli.channel, "verify_artifacts", {})
            result = queue.get(cli.job_id)
        elif cli.command == "status":
            result = queue.get(cli.job_id)
            if result is None:
                print("job not found", file=sys.stderr)
                return 1
        else:
            result = queue.all_jobs()
    except (ValueError, sqlite3.Error) as exc:
        print(f"queue operation failed ({type(exc).__name__})", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
