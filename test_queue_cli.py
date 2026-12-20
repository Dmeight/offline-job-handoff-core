import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


class QueueCliTests(unittest.TestCase):
    def test_repeated_enqueue_does_not_execute_or_duplicate(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "queue with spaces.sqlite"
            cli = [sys.executable, "-B", str(Path(__file__).with_name("queue_cli.py")),
                   "--db", str(db)]

            def run(*args):
                return subprocess.run(cli + list(args), capture_output=True, text=True, timeout=15)

            self.assertNotEqual(run("list").returncode, 0)
            self.assertFalse(db.exists())
            self.assertEqual(run("init").returncode, 0)
            for _ in range(2):
                r = run("enqueue", "inspection")
                self.assertEqual(r.returncode, 0, r.stderr)
                self.assertEqual(json.loads(r.stdout)["state"], "queued")
            listing = run("list")
            self.assertEqual(listing.returncode, 0, listing.stderr)
            self.assertEqual(len(json.loads(listing.stdout)), 1)
            row = json.loads(run("status", "inspection").stdout)
            self.assertEqual((row["id"], row["kind"], row["attempt"]),
                             ("inspection", "verify_artifacts", 0))
            self.assertEqual(run("status", "absent").returncode, 1)
