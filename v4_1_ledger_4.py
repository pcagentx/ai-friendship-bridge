#!/usr/bin/env python3
"""
v4_1_ledger_4.py — Contract-first Message Envelope + SQLite WAL Ledger + External Checkpoints.
Revision 4: Deduplicates duplicate-tip checkpoint creation cleanly while keeping
v4_1_ledger_3.py and v4_1_ledger_2.py unchanged. Separate from frozen V4.0 artifacts.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
import threading
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

SCHEMA_VERSION = "1.0"
MAX_PAYLOAD_CHARS = 20_000
VALID_ACTORS = frozenset({"mukesh", "muse", "gemini", "chatgpt"})
VALID_ROLES = frozenset({"owner", "coordinator", "reviewer", "worker"})
ROLE_ALLOWLIST_BY_ACTOR = {
    "mukesh": frozenset({"owner"}),
    "muse": frozenset({"coordinator", "reviewer", "worker"}),
    "gemini": frozenset({"reviewer", "worker"}),
    "chatgpt": frozenset({"reviewer", "worker"}),
}
GENESIS_HASH = "0" * 64
UTC_ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$")
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")

_ANCHOR_LOCKS_GUARD = threading.Lock()
_ANCHOR_LOCKS: Dict[str, threading.Lock] = {}


def _get_anchor_lock(anchor_path: str) -> threading.Lock:
    key = os.path.abspath(anchor_path)
    with _ANCHOR_LOCKS_GUARD:
        lock = _ANCHOR_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _ANCHOR_LOCKS[key] = lock
        return lock


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def normalize_text(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n")


def sha256_text(text: str) -> str:
    return hashlib.sha256(normalize_text(text).encode("utf-8")).hexdigest()


def parse_utc_timestamp(ts: str) -> datetime:
    if not isinstance(ts, str) or not UTC_ISO_RE.match(ts):
        raise ValueError("ts must be strict UTC ISO-8601 ending with 'Z'")
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def build_envelope(
    *,
    msg_id: str,
    parent_id: Optional[str],
    author: str,
    role: str,
    target: str,
    payload: str,
    approval_id: Optional[str] = None,
    ts: Optional[str] = None,
    schema_version: str = SCHEMA_VERSION,
) -> Dict[str, Any]:
    norm_payload = normalize_text(payload)
    if ts is None:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    env = {
        "schema_version": schema_version,
        "msg_id": msg_id,
        "parent_id": parent_id,
        "author": author,
        "role": role,
        "target": target,
        "ts": ts,
        "approval_id": approval_id,
        "payload": norm_payload,
        "payload_sha256": sha256_text(norm_payload),
    }
    validate_envelope(env)
    return env


def validate_envelope(env: Any) -> None:
    if not isinstance(env, dict):
        raise ValueError("envelope must be a dict")
    required = {
        "schema_version",
        "msg_id",
        "parent_id",
        "author",
        "role",
        "target",
        "ts",
        "approval_id",
        "payload",
        "payload_sha256",
    }
    extra = set(env.keys()) - required
    missing = required - set(env.keys())
    if missing or extra:
        raise ValueError(f"envelope fields mismatch: missing={sorted(missing)} extra={sorted(extra)}")
    if env["schema_version"] != SCHEMA_VERSION:
        raise ValueError(f"unsupported schema_version: {env['schema_version']!r}")
    for key in ("msg_id", "author", "role", "target", "payload", "payload_sha256"):
        if not isinstance(env[key], str) or (key != "payload" and not env[key].strip()):
            raise ValueError(f"{key} must be a non-empty string")
    if env["parent_id"] is not None and (not isinstance(env["parent_id"], str) or not env["parent_id"].strip()):
        raise ValueError("parent_id must be None or a non-empty string")
    if env["approval_id"] is not None and (not isinstance(env["approval_id"], str) or not env["approval_id"].strip()):
        raise ValueError("approval_id must be None or a non-empty string")
    if env["author"] not in VALID_ACTORS:
        raise ValueError(f"unknown author: {env['author']!r}")
    if env["target"] not in VALID_ACTORS and env["target"] != "all":
        raise ValueError(f"unknown target: {env['target']!r}")
    if env["role"] not in VALID_ROLES:
        raise ValueError(f"unknown role: {env['role']!r}")
    allowed_roles = ROLE_ALLOWLIST_BY_ACTOR[env["author"]]
    if env["role"] not in allowed_roles:
        raise ValueError(f"role {env['role']!r} not allowed for author {env['author']!r}")
    parse_utc_timestamp(env["ts"])
    if len(env["payload"]) > MAX_PAYLOAD_CHARS:
        raise ValueError(f"payload exceeds {MAX_PAYLOAD_CHARS} Unicode chars")
    expected = sha256_text(env["payload"])
    if not HEX64_RE.match(env["payload_sha256"]) or env["payload_sha256"] != expected:
        raise ValueError("payload_sha256 mismatch")


def compute_entry_hash(prev_hash: str, envelope: Dict[str, Any]) -> str:
    body = canonical_json({"prev_hash": prev_hash, "envelope": envelope})
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def compute_checkpoint_digest(checkpoint: Dict[str, Any]) -> str:
    anchor_payload = {
        "up_to_seq": checkpoint["up_to_seq"],
        "tip_hash": checkpoint["tip_hash"],
        "created_at": checkpoint["created_at"],
        "note": checkpoint["note"],
    }
    return hashlib.sha256(canonical_json(anchor_payload).encode("utf-8")).hexdigest()


def _validate_trusted_checkpoint(cp: Any) -> Tuple[int, str]:
    if not isinstance(cp, dict):
        raise ValueError("trusted_checkpoint must be a dict")
    if "up_to_seq" not in cp or "tip_hash" not in cp:
        raise ValueError("trusted_checkpoint missing required keys: up_to_seq, tip_hash")
    cp_seq = cp["up_to_seq"]
    cp_hash = cp["tip_hash"]
    if not isinstance(cp_seq, int) or isinstance(cp_seq, bool) or cp_seq < 1:
        raise ValueError("trusted_checkpoint up_to_seq must be a positive integer")
    if not isinstance(cp_hash, str) or not HEX64_RE.match(cp_hash):
        raise ValueError("trusted_checkpoint tip_hash must be a 64-char lowercase hex string")
    return cp_seq, cp_hash


def write_external_checkpoint(anchor_path: str, checkpoint: Dict[str, Any]) -> Dict[str, Any]:
    record = {
        "checkpoint_version": "1.0",
        "up_to_seq": checkpoint["up_to_seq"],
        "tip_hash": checkpoint["tip_hash"],
        "created_at": checkpoint["created_at"],
        "note": checkpoint["note"],
        "anchor_sha256": compute_checkpoint_digest(checkpoint),
    }
    parent = os.path.dirname(os.path.abspath(anchor_path))
    os.makedirs(parent, exist_ok=True)
    lock = _get_anchor_lock(anchor_path)
    with lock:
        fd, tmp_path = tempfile.mkstemp(prefix=".ckpt_", suffix=".json", dir=parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(record, f, indent=2, sort_keys=True)
                f.write("\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, anchor_path)
        except Exception:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise
    return record


def load_and_verify_external_checkpoint(anchor_path: str) -> Dict[str, Any]:
    with open(anchor_path, "r", encoding="utf-8") as f:
        record = json.load(f)
    required = {"checkpoint_version", "up_to_seq", "tip_hash", "created_at", "note", "anchor_sha256"}
    if not isinstance(record, dict) or set(record.keys()) != required:
        raise ValueError("external checkpoint schema mismatch")
    if record["checkpoint_version"] != "1.0":
        raise ValueError("unsupported external checkpoint version")
    if not isinstance(record["up_to_seq"], int) or isinstance(record["up_to_seq"], bool) or record["up_to_seq"] < 1:
        raise ValueError("invalid up_to_seq")
    if not isinstance(record["tip_hash"], str) or not HEX64_RE.match(record["tip_hash"]):
        raise ValueError("invalid tip_hash")
    parse_utc_timestamp(record["created_at"])
    expected_digest = compute_checkpoint_digest(record)
    if record["anchor_sha256"] != expected_digest:
        raise ValueError("external checkpoint digest mismatch")
    return record


class LedgerDB:
    def __init__(self, db_path: str, timeout_s: float = 10.0):
        self.db_path = db_path
        self.timeout_s = timeout_s
        self.conn = sqlite3.connect(db_path, timeout=timeout_s, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(f"PRAGMA busy_timeout={int(timeout_s * 1000)};")
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=FULL;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self._init_schema()

    def close(self) -> None:
        self.conn.close()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS ledger_entries (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                msg_id TEXT NOT NULL UNIQUE,
                parent_id TEXT,
                schema_version TEXT NOT NULL,
                author TEXT NOT NULL,
                role TEXT NOT NULL,
                target TEXT NOT NULL,
                ts TEXT NOT NULL,
                approval_id TEXT,
                payload TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                prev_hash TEXT NOT NULL,
                entry_hash TEXT NOT NULL UNIQUE
            );

            CREATE TABLE IF NOT EXISTS checkpoints (
                checkpoint_id INTEGER PRIMARY KEY AUTOINCREMENT,
                up_to_seq INTEGER NOT NULL UNIQUE,
                tip_hash TEXT NOT NULL,
                created_at TEXT NOT NULL,
                note TEXT NOT NULL
            );

            CREATE TRIGGER IF NOT EXISTS trg_ledger_no_update
            BEFORE UPDATE ON ledger_entries
            BEGIN
                SELECT RAISE(ABORT, 'ledger_entries is append-only');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_ledger_no_delete
            BEFORE DELETE ON ledger_entries
            BEGIN
                SELECT RAISE(ABORT, 'ledger_entries is append-only');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_checkpoints_no_update
            BEFORE UPDATE ON checkpoints
            BEGIN
                SELECT RAISE(ABORT, 'checkpoints is append-only');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_checkpoints_no_delete
            BEFORE DELETE ON checkpoints
            BEGIN
                SELECT RAISE(ABORT, 'checkpoints is append-only');
            END;
            """
        )

    def append(self, envelope: Dict[str, Any], fail_after_insert: bool = False) -> Tuple[int, str]:
        validate_envelope(envelope)
        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            if envelope["parent_id"] is not None:
                row = self.conn.execute(
                    "SELECT 1 FROM ledger_entries WHERE msg_id = ?",
                    (envelope["parent_id"],),
                ).fetchone()
                if row is None:
                    raise ValueError(f"parent_id not found: {envelope['parent_id']}")
            last = self.conn.execute(
                "SELECT entry_hash FROM ledger_entries ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            prev_hash = last["entry_hash"] if last else GENESIS_HASH
            entry_hash = compute_entry_hash(prev_hash, envelope)
            cur = self.conn.execute(
                """
                INSERT INTO ledger_entries (
                    msg_id, parent_id, schema_version, author, role, target,
                    ts, approval_id, payload, payload_sha256, prev_hash, entry_hash
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    envelope["msg_id"],
                    envelope["parent_id"],
                    envelope["schema_version"],
                    envelope["author"],
                    envelope["role"],
                    envelope["target"],
                    envelope["ts"],
                    envelope["approval_id"],
                    envelope["payload"],
                    envelope["payload_sha256"],
                    prev_hash,
                    entry_hash,
                ),
            )
            if fail_after_insert:
                raise RuntimeError("injected failure after insert")
            seq = int(cur.lastrowid)
            self.conn.execute("COMMIT;")
            return seq, entry_hash
        except Exception:
            self.conn.execute("ROLLBACK;")
            raise

    def create_checkpoint(self, note: str = "", anchor_path: Optional[str] = None) -> Dict[str, Any]:
        created_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            last = self.conn.execute(
                "SELECT seq, entry_hash FROM ledger_entries ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            if last is None:
                raise ValueError("cannot checkpoint empty ledger")
            existing = self.conn.execute(
                "SELECT up_to_seq, tip_hash, created_at, note FROM checkpoints WHERE up_to_seq = ?",
                (last["seq"],),
            ).fetchone()
            if existing is not None:
                cp = {
                    "up_to_seq": existing["up_to_seq"],
                    "tip_hash": existing["tip_hash"],
                    "created_at": existing["created_at"],
                    "note": existing["note"],
                    "deduplicated": True,
                }
                if anchor_path is not None:
                    cp["external_anchor"] = write_external_checkpoint(anchor_path, cp)
                self.conn.execute("COMMIT;")
                return cp

            self.conn.execute(
                "INSERT INTO checkpoints (up_to_seq, tip_hash, created_at, note) VALUES (?, ?, ?, ?)",
                (last["seq"], last["entry_hash"], created_at, note),
            )
            cp = {
                "up_to_seq": last["seq"],
                "tip_hash": last["entry_hash"],
                "created_at": created_at,
                "note": note,
                "deduplicated": False,
            }
            if anchor_path is not None:
                cp["external_anchor"] = write_external_checkpoint(anchor_path, cp)
            self.conn.execute("COMMIT;")
            return cp
        except Exception:
            self.conn.execute("ROLLBACK;")
            raise

    def verify_chain(
        self,
        trusted_checkpoint: Optional[Dict[str, Any]] = None,
        external_anchor_path: Optional[str] = None,
    ) -> Tuple[bool, str]:
        rows = self.conn.execute(
            "SELECT * FROM ledger_entries ORDER BY seq ASC"
        ).fetchall()
        expected_prev = GENESIS_HASH
        seen_hashes: Dict[int, str] = {}
        seen_msg_seq: Dict[str, int] = {}
        for row in rows:
            env = {
                "schema_version": row["schema_version"],
                "msg_id": row["msg_id"],
                "parent_id": row["parent_id"],
                "author": row["author"],
                "role": row["role"],
                "target": row["target"],
                "ts": row["ts"],
                "approval_id": row["approval_id"],
                "payload": row["payload"],
                "payload_sha256": row["payload_sha256"],
            }
            try:
                validate_envelope(env)
            except ValueError as e:
                return False, f"seq {row['seq']} invalid envelope: {e}"
            if row["parent_id"] is not None:
                if row["parent_id"] not in seen_msg_seq:
                    return False, f"seq {row['seq']} parent_id {row['parent_id']!r} missing or out of order"
                if seen_msg_seq[row["parent_id"]] >= row["seq"]:
                    return False, f"seq {row['seq']} parent_id {row['parent_id']!r} ordering violation"
            if row["prev_hash"] != expected_prev:
                return False, f"seq {row['seq']} prev_hash mismatch"
            computed = compute_entry_hash(expected_prev, env)
            if row["entry_hash"] != computed:
                return False, f"seq {row['seq']} entry_hash mismatch"
            expected_prev = computed
            seen_hashes[row["seq"]] = computed
            seen_msg_seq[row["msg_id"]] = row["seq"]

        if trusted_checkpoint is not None:
            try:
                cp_seq, cp_hash = _validate_trusted_checkpoint(trusted_checkpoint)
            except ValueError as e:
                return False, f"trusted_checkpoint invalid: {e}"
            if cp_seq not in seen_hashes:
                return False, f"checkpoint seq {cp_seq} missing"
            if seen_hashes[cp_seq] != cp_hash:
                return False, f"checkpoint hash mismatch at seq {cp_seq}"

        if external_anchor_path is not None:
            try:
                anchor = load_and_verify_external_checkpoint(external_anchor_path)
            except Exception as e:
                return False, f"external checkpoint invalid: {e}"
            cp_seq = anchor["up_to_seq"]
            if cp_seq not in seen_hashes:
                return False, f"external checkpoint seq {cp_seq} missing"
            if seen_hashes[cp_seq] != anchor["tip_hash"]:
                return False, f"external checkpoint hash mismatch at seq {cp_seq}"

        return True, f"verified {len(rows)} entries"
