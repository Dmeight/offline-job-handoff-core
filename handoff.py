"""Authenticated metadata only. Nothing in this format is an executable command."""
from __future__ import annotations
import hashlib
import hmac
import json
from pathlib import Path
import re
import sqlite3
import time
from contextlib import closing

MAX_BYTES = 16384
MAX_ARTIFACTS = 12
MAX_ARTIFACT_BYTES = 2 * 1024**3
MAX_TTL = 48 * 3600
CLOCK_SKEW = 60
ACTIONS = frozenset({"verify_artifacts"})
VERSION = 1
DOMAIN = b"OBRIUM.HANDOFF.V1\0"
PAYLOAD_KEYS = {"v", "id", "nonce", "action", "channel", "revision",
                "manifest_sha256", "created_at", "expires_at", "artifacts"}
ARTIFACT_KEYS = {"path", "sha256", "bytes"}
SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z")
HEX64 = re.compile(r"[0-9a-f]{64}\Z")
HEX32 = re.compile(r"[0-9a-f]{32}\Z")
COMPONENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
RESERVED = {"con", "nul", "prn", "aux", *(f"com{i}" for i in range(1, 10)),
            *(f"lpt{i}" for i in range(1, 10))}


class HandoffError(ValueError):
    """Machine-readable safe reason; never reflects input or secrets."""
    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)


def _require(cond, reason="invalid_schema"):
    if not cond:
        raise HandoffError(reason)


def _is(pattern, value):
    return type(value) is str and pattern.fullmatch(value) is not None


def _key(key):
    # Weak/common accidental material rejected; a caller must still generate a random key.
    _require(type(key) is bytes and 32 <= len(key) <= 128 and len(set(key)) >= 12,
             "weak_key")
    return key


def _canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("ascii")


def _pathsafe(value):
    if type(value) is not str or not 1 <= len(value) <= 200:
        return False
    p = value.split("/")
    return len(p) <= 6 and all(_is(COMPONENT, x) and not x.endswith(".") and
                             x.split(".", 1)[0].lower() not in RESERVED for x in p)


def _payload(p):
    _require(type(p) is dict and set(p) == PAYLOAD_KEYS)
    _require(type(p["v"]) is int and p["v"] == VERSION)
    _require(all(_is(SLUG, p[k]) for k in ("id", "channel", "revision")))
    _require(_is(HEX32, p["nonce"]) and _is(HEX64, p["manifest_sha256"]))
    _require(type(p["action"]) is str and p["action"] in ACTIONS, "unsupported_action")
    created, expiry = p["created_at"], p["expires_at"]
    _require(type(created) is int and type(expiry) is int and
             0 <= created < expiry < 2**53 and expiry - created <= MAX_TTL)
    a = p["artifacts"]
    _require(type(a) is list and 1 <= len(a) <= MAX_ARTIFACTS)
    paths = []
    for item in a:
        _require(type(item) is dict and set(item) == ARTIFACT_KEYS)
        _require(_pathsafe(item["path"]) and _is(HEX64, item["sha256"]), "invalid_artifact")
        _require(type(item["bytes"]) is int and
                 1 <= item["bytes"] <= MAX_ARTIFACT_BYTES, "invalid_artifact")
        paths.append(item["path"].casefold())
    _require(len(set(paths)) == len(paths), "invalid_artifact")
    return p


def _mac(p, key):
    return hmac.new(_key(key), DOMAIN + _canonical(p), hashlib.sha256).hexdigest()


def sign(payload, key):
    """Authenticated canonical UTF-8/ASCII bytes; no newlines by design."""
    p = _payload(payload)
    raw = _canonical({"payload": p, "hmac_sha256": _mac(p, key)})
    _require(len(raw) <= MAX_BYTES, "oversized")
    return raw


def _pairs(entries):
    out = {}
    for k, v in entries:
        _require(k not in out, "invalid_json")
        out[k] = v
    return out


def _bad_number(_):
    raise HandoffError("invalid_json")


def verify(data, key, *, channel, revision, manifest_sha256, now=None):
    """Verify MAC, scope, time and strict schema; does not read files or retain replay state."""
    _key(key)
    _require(type(data) is bytes and 0 < len(data) <= MAX_BYTES, "oversized")
    try:
        envelope = json.loads(data.decode("ascii"), object_pairs_hook=_pairs,
                              parse_constant=_bad_number, parse_float=_bad_number)
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise HandoffError("invalid_json") from None
    _require(type(envelope) is dict and set(envelope) == {"payload", "hmac_sha256"})
    p = _payload(envelope["payload"])
    sig = envelope["hmac_sha256"]
    _require(_is(HEX64, sig) and hmac.compare_digest(sig, _mac(p, key)), "unauthorized")
    _require(_canonical(envelope) == data, "noncanonical")
    _require(_is(SLUG, channel) and _is(SLUG, revision) and _is(HEX64, manifest_sha256)
             and (p["channel"], p["revision"], p["manifest_sha256"]) ==
             (channel, revision, manifest_sha256), "scope_mismatch")
    t = int(time.time()) if now is None else now
    _require(type(t) is int and 0 <= t < 2**53)
    _require(p["created_at"] <= t + CLOCK_SKEW and t < p["expires_at"], "stale")
    return p


class Inbox:
    """Persistent, process-safe replay protection. Separate from worker task-state DB."""
    def __init__(self, db):
        self.db = str(db)
        _require(self.db != ":memory:", "persistent_db_required")
        with closing(sqlite3.connect(self.db, timeout=5)) as conn:
            with conn:
                conn.execute("""CREATE TABLE IF NOT EXISTS handoff_seen_v1 (
                            id TEXT PRIMARY KEY, nonce TEXT NOT NULL UNIQUE,
                            digest TEXT NOT NULL)""")

    def accept(self, data, key, *, channel, revision, manifest_sha256, local_contract, now=None):
        """Return ('accepted', payload); repeated immutable IDs/nonces are hard errors."""
        p = verify(data, key, channel=channel, revision=revision,
                   manifest_sha256=manifest_sha256, now=now)
        match_artifacts(p, local_contract)
        digest = hashlib.sha256(data).hexdigest()
        with closing(sqlite3.connect(self.db, timeout=5, isolation_level=None)) as conn:
            conn.execute("BEGIN IMMEDIATE")
            prior = conn.execute("SELECT digest FROM handoff_seen_v1 WHERE id = ?",
                                 (p["id"],)).fetchone()
            if prior:
                raise HandoffError("replay" if hmac.compare_digest(prior[0], digest)
                                   else "immutable_id")
            seen = conn.execute("SELECT 1 FROM handoff_seen_v1 WHERE nonce = ?",
                                (p["nonce"],)).fetchone()
            _require(not seen, "replay")
            conn.execute("INSERT INTO handoff_seen_v1 VALUES (?, ?, ?)",
                         (p["id"], p["nonce"], digest))
            conn.commit()
        return "accepted", p


def load_metadata(path):
    """Bounded read from a path selected out of band by the local operator."""
    with Path(path).open("rb") as fh:
        data = fh.read(MAX_BYTES + 1)
    _require(len(data) <= MAX_BYTES, "oversized")
    return data


def match_artifacts(payload, local_contract):
    """Compare verified declarations with an independently pinned local manifest.

    local_contract is a list of preselected relative artifact records, already read
    from the pinned local manifest. Never open source paths from the envelope.
    """
    p = _payload(payload)
    _require(type(local_contract) is list and 1 <= len(local_contract) <= MAX_ARTIFACTS)
    expected = dict(p, artifacts=local_contract)
    _payload(expected)
    order = lambda items: sorted(items, key=lambda row: row["path"])
    _require(_canonical(order(p["artifacts"])) == _canonical(order(local_contract)),
             "artifact_mismatch")
    return True
