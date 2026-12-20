import concurrent.futures
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import handoff as h


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.key = bytes(range(32))  # deterministic test fixture only
        self.now = 1_800_023_000
        self.contract = [
            dict(path="demo/result.txt", sha256="c"*64, bytes=43210),
            dict(path="docs/pinned-source.json", sha256="b"*64, bytes=778),
        ]
        self.p = dict(v=1, id="task-001", nonce="d"*32,
                      action="verify_artifacts", channel="example-channel",
                      revision="demo-v1", manifest_sha256="a"*64,
                      created_at=self.now-1, expires_at=self.now+1200,
                      artifacts=copy.deepcopy(self.contract))

    def verify(self, raw, key=None, **opt):
        ctx=dict(channel=self.p["channel"], revision=self.p["revision"],
                 manifest_sha256=self.p["manifest_sha256"], now=self.now)
        return h.verify(raw, self.key if key is None else key, **(ctx | opt))

    def accept(self, inbox, p=None, **opt):
        ctx=dict(channel=self.p["channel"], revision=self.p["revision"],
                 manifest_sha256=self.p["manifest_sha256"], now=self.now,
                 local_contract=self.contract)
        return inbox.accept(h.sign(self.p if p is None else p, self.key), self.key,
                            **(ctx | opt))

    def test_valid_deterministic(self):
        raw = h.sign(self.p, self.key)
        self.assertEqual(raw, h.sign(dict(reversed(list(self.p.items()))), self.key))
        self.assertEqual(self.verify(raw), self.p)
        self.assertTrue(h.match_artifacts(self.p, self.contract[::-1]))

    def test_tampered_unauthorized(self):
        raw = h.sign(self.p, self.key)
        with self.assertRaisesRegex(h.HandoffError, "^unauthorized$"):
            self.verify(raw.replace(b"43210", b"43211"))
        with self.assertRaisesRegex(h.HandoffError, "^unauthorized$"):
            self.verify(raw, key=bytes(reversed(range(32))))

    def test_weak_keys(self):
        for key in [b"tiny", b"A"*32, b"abcdefghijk"*4, "long"*15]:
            with self.subTest(key_type=type(key)):
                with self.assertRaisesRegex(h.HandoffError, "^weak_key$"):
                    h.sign(self.p, key)

    def test_bind_each_field(self):
        raw = h.sign(self.p, self.key)
        for field, val in [("channel", "different"), ("revision", "older"),
                           ("manifest_sha256", "e"*64)]:
            with self.assertRaisesRegex(h.HandoffError, "^scope_mismatch$"):
                self.verify(raw, **{field: val})

    def test_bad_schema_and_unknown_action(self):
        for k,v in [("command", "untrusted"), ("v", True), ("action","publish"),
                    ("nonce","1"), ("created_at",-3),
                    ("expires_at", self.now+h.MAX_TTL+1)]:
            with self.subTest(k=k):
                with self.assertRaises(h.HandoffError):
                    h.sign(dict(self.p, **{k:v}), self.key)

    def test_bad_paths(self):
        for path in ["../boss.mp4", "a/../b", "/etc/passwd", "C:/file", "C:file",
                     "pub\\win", "a//b", "a/%2e%2e", "AUX.mp4", "x/NUL", "x/y.",
                     "x/.hidden", "x/бар", "x/a b", "x/file:stream"]:
            with self.subTest(path=path):
                with self.assertRaisesRegex(h.HandoffError, "^invalid_artifact$"):
                    h.sign(dict(self.p, artifacts=[dict(self.contract[0], path=path)]),
                           self.key)
        with self.assertRaisesRegex(h.HandoffError, "^invalid_artifact$"):
            h.sign(dict(self.p, artifacts=[self.contract[0],
                                          dict(self.contract[0], path="DEMO/RESULT.TXT")]),
                   self.key)

    def test_noncanonical_duplicates_budget_and_freshness(self):
        raw = h.sign(self.p, self.key)
        for bad in [raw+b"\n", b" "*(h.MAX_BYTES+1),
                    raw.replace(b'"v":1', b'"v":1,"v":1'), b'['*3000]:
            with self.assertRaises(h.HandoffError):
                self.verify(bad)
        with self.assertRaisesRegex(h.HandoffError, "^stale$"):
            self.verify(raw, now=self.p["expires_at"])
        with self.assertRaisesRegex(h.HandoffError, "^stale$"):
            self.verify(raw, now=self.p["created_at"]-h.CLOCK_SKEW-1)

    def test_persistent_replay_and_immutable_id(self):
        with tempfile.TemporaryDirectory() as root:
            db=Path(root)/"replay.sqlite"
            self.assertEqual(self.accept(h.Inbox(db)), ("accepted",self.p))
            with self.assertRaisesRegex(h.HandoffError, "^replay$"):
                self.accept(h.Inbox(db))
            with self.assertRaisesRegex(h.HandoffError, "^immutable_id$"):
                self.accept(h.Inbox(db), dict(self.p, nonce="e"*32))
            with self.assertRaisesRegex(h.HandoffError, "^replay$"):
                self.accept(h.Inbox(db), dict(self.p, id="different"))

    def test_concurrent_replay(self):
        with tempfile.TemporaryDirectory() as root:
            box=h.Inbox(Path(root)/"replay.sqlite")
            def work(_):
                try:
                    return self.accept(box)[0]
                except h.HandoffError as x:
                    return x.reason
            with concurrent.futures.ThreadPoolExecutor(8) as pool:
                counts=list(pool.map(work,range(8)))
            self.assertEqual(counts.count("accepted"),1)
            self.assertEqual(counts.count("replay"),7)

    def test_manifest_artifact_contract_and_bounded_reader(self):
        with tempfile.TemporaryDirectory() as root:
            box=h.Inbox(Path(root)/"replay.sqlite")
            with self.assertRaisesRegex(h.HandoffError, "^artifact_mismatch$"):
                self.accept(box, local_contract=[dict(self.contract[0], bytes=12)])
            self.assertEqual(self.accept(box)[0],"accepted")
            path=Path(root)/"inbox.json"
            path.write_bytes(b"x"*(h.MAX_BYTES+10))
            with self.assertRaisesRegex(h.HandoffError,"^oversized$"):
                h.load_metadata(path)
            path.write_bytes(h.sign(self.p,self.key))
            self.assertEqual(self.verify(h.load_metadata(path)),self.p)


if __name__=="__main__":
    unittest.main()
