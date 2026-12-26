#!/usr/bin/env python3
import concurrent.futures
import json
import os
import sqlite3
import tempfile
import unittest

from v4_1_ledger_4 import (
    LedgerDB,
    build_envelope,
    compute_entry_hash,
    validate_envelope,
)


class V41Ledger4Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "ledger_v4_1_4.db")
        self.anchor_path = os.path.join(self.tmp.name, "anchors", "checkpoint_v4_1_4.json")
        self.db = LedgerDB(self.db_path)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_01_wal_mode_enabled(self):
        mode = self.db.conn.execute("PRAGMA journal_mode;").fetchone()[0]
        self.assertEqual(mode.lower(), "wal")

    def test_02_append_chain_and_external_checkpoint(self):
        e1 = build_envelope(
            msg_id="msg-001", parent_id=None, author="mukesh", role="owner",
            target="all", approval_id="APR-V41-001", payload="V4.1 authorized",
            ts="2026-12-26T18:38:00Z",
        )
        e2 = build_envelope(
            msg_id="msg-002", parent_id="msg-001", author="gemini", role="reviewer",
            target="all", approval_id="APR-V41-001", payload="Envelope + WAL ledger ready",
            ts="2026-12-26T18:38:05Z",
        )
        s1, _ = self.db.append(e1)
        s2, _ = self.db.append(e2)
        self.assertEqual((s1, s2), (1, 2))
        cp = self.db.create_checkpoint(note="milestone-1", anchor_path=self.anchor_path)
        self.assertFalse(cp["deduplicated"])
        self.assertTrue(os.path.exists(self.anchor_path))
        ok, msg = self.db.verify_chain(trusted_checkpoint=cp, external_anchor_path=self.anchor_path)
        self.assertTrue(ok, msg)

    def test_03_reject_bad_timestamp_and_payload_hash(self):
        bad_ts = build_envelope(
            msg_id="msg-003", parent_id=None, author="muse", role="worker",
            target="gemini", payload="hi", ts="2026-12-26T18:38:00Z",
        )
        bad_ts["ts"] = "2026-12-26 18:38:00"
        with self.assertRaises(ValueError):
            validate_envelope(bad_ts)

        bad_hash = dict(bad_ts)
        bad_hash["ts"] = "2026-12-26T18:38:00Z"
        bad_hash["payload_sha256"] = "a" * 64
        with self.assertRaises(ValueError):
            validate_envelope(bad_hash)

    def test_04_duplicate_msg_id_and_missing_parent(self):
        e1 = build_envelope(
            msg_id="msg-dup", parent_id=None, author="chatgpt", role="reviewer",
            target="all", payload="first", ts="2026-12-26T18:39:00Z",
        )
        self.db.append(e1)
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.append(e1)

        orphan = build_envelope(
            msg_id="msg-orphan", parent_id="does-not-exist", author="muse", role="worker",
            target="chatgpt", payload="orphan", ts="2026-12-26T18:39:01Z",
        )
        with self.assertRaises(ValueError):
            self.db.append(orphan)

    def test_05_append_only_triggers(self):
        e1 = build_envelope(
            msg_id="msg-lock", parent_id=None, author="mukesh", role="owner",
            target="all", payload="immutable", ts="2026-12-26T18:40:00Z",
        )
        self.db.append(e1)
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.conn.execute("UPDATE ledger_entries SET payload='tampered' WHERE msg_id='msg-lock'")
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.conn.execute("DELETE FROM ledger_entries WHERE msg_id='msg-lock'")

    def test_06_failure_injection_rollback(self):
        e1 = build_envelope(
            msg_id="msg-fail", parent_id=None, author="gemini", role="worker",
            target="all", payload="should rollback", ts="2026-12-26T18:41:00Z",
        )
        with self.assertRaises(RuntimeError):
            self.db.append(e1, fail_after_insert=True)
        count = self.db.conn.execute("SELECT COUNT(*) FROM ledger_entries").fetchone()[0]
        self.assertEqual(count, 0)
        ok, _ = self.db.verify_chain()
        self.assertTrue(ok)

    def test_07_external_checkpoint_tamper_detection(self):
        e1 = build_envelope(
            msg_id="msg-cp-1", parent_id=None, author="mukesh", role="owner",
            target="all", payload="trusted record", ts="2026-12-26T18:42:00Z",
        )
        self.db.append(e1)
        self.db.create_checkpoint(note="external-anchor", anchor_path=self.anchor_path)
        with open(self.anchor_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        data["tip_hash"] = "f" * 64
        with open(self.anchor_path, "w", encoding="utf-8") as f:
            json.dump(data, f)
        ok, reason = self.db.verify_chain(external_anchor_path=self.anchor_path)
        self.assertFalse(ok)
        self.assertIn("external checkpoint", reason)

    def test_08_reject_spoofed_actor_role_pairs(self):
        for author, role in [
            ("muse", "owner"), ("mukesh", "worker"),
            ("gemini", "coordinator"), ("chatgpt", "owner"),
        ]:
            with self.subTest(author=author, role=role):
                with self.assertRaises(ValueError):
                    build_envelope(
                        msg_id=f"msg-role-{author}-{role}", parent_id=None,
                        author=author, role=role, target="all", payload="spoof",
                        ts="2026-12-26T18:43:00Z",
                    )

    def test_09_concurrent_10_writers_stress(self):
        root = build_envelope(
            msg_id="msg-root", parent_id=None, author="mukesh", role="owner",
            target="all", approval_id="APR-STRESS-10", payload="root",
            ts="2026-12-26T18:44:00Z",
        )
        self.db.append(root)

        def writer(tid: int):
            db = LedgerDB(self.db_path, timeout_s=15.0)
            try:
                env = build_envelope(
                    msg_id=f"msg-w-{tid}", parent_id="msg-root",
                    author="muse" if tid % 2 == 0 else "gemini", role="worker",
                    target="all", approval_id="APR-STRESS-10",
                    payload=f"worker-{tid}\r\nline2", ts="2026-12-26T18:44:05Z",
                )
                return db.append(env)
            finally:
                db.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
            results = list(pool.map(writer, range(10)))
        self.assertEqual(len(results), 10)
        count = self.db.conn.execute("SELECT COUNT(*) FROM ledger_entries").fetchone()[0]
        self.assertEqual(count, 11)
        ok, msg = self.db.verify_chain()
        self.assertTrue(ok, msg)

    def test_10_concurrent_append_and_checkpoint_race(self):
        root = build_envelope(
            msg_id="msg-race-root", parent_id=None, author="mukesh", role="owner",
            target="all", payload="root", ts="2026-12-26T18:45:00Z",
        )
        self.db.append(root)

        def append_worker(tid: int):
            db = LedgerDB(self.db_path, timeout_s=15.0)
            try:
                env = build_envelope(
                    msg_id=f"msg-race-{tid}", parent_id="msg-race-root",
                    author="gemini", role="worker", target="all",
                    payload=f"race-{tid}", ts="2026-12-26T18:45:01Z",
                )
                return db.append(env)
            finally:
                db.close()

        def checkpoint_worker(idx: int):
            db = LedgerDB(self.db_path, timeout_s=15.0)
            try:
                return db.create_checkpoint(note=f"cp-{idx}", anchor_path=self.anchor_path)
            finally:
                db.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            futs = [pool.submit(append_worker, i) for i in range(5)]
            futs += [pool.submit(checkpoint_worker, i) for i in range(3)]
            checkpoints = [f.result() for f in futs if isinstance(f.result(), dict)]

        self.assertEqual(len(checkpoints), 3)
        ok, msg = self.db.verify_chain(external_anchor_path=self.anchor_path)
        self.assertTrue(ok, msg)

    def test_11_checkpoints_table_immutable(self):
        e1 = build_envelope(
            msg_id="msg-cp-imm", parent_id=None, author="mukesh", role="owner",
            target="all", payload="lock checkpoint", ts="2026-12-26T18:46:00Z",
        )
        self.db.append(e1)
        self.db.create_checkpoint(note="immutable-cp")
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.conn.execute("UPDATE checkpoints SET note='tampered' WHERE up_to_seq=1")
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.conn.execute("DELETE FROM checkpoints WHERE up_to_seq=1")

    def test_12_malformed_trusted_checkpoint_clean_failure(self):
        e1 = build_envelope(
            msg_id="msg-mal-cp", parent_id=None, author="mukesh", role="owner",
            target="all", payload="valid", ts="2026-12-26T18:47:00Z",
        )
        self.db.append(e1)
        bad_inputs = [
            "not-a-dict",
            {},
            {"up_to_seq": 1},
            {"up_to_seq": True, "tip_hash": "a" * 64},
            {"up_to_seq": 0, "tip_hash": "a" * 64},
            {"up_to_seq": 1, "tip_hash": "BAD"},
        ]
        for bad in bad_inputs:
            with self.subTest(bad=bad):
                ok, reason = self.db.verify_chain(trusted_checkpoint=bad)
                self.assertFalse(ok)
                self.assertIn("trusted_checkpoint invalid", reason)

    def test_13_verify_chain_detects_parent_ordering_violation(self):
        e1 = build_envelope(
            msg_id="child-first", parent_id="parent-later", author="muse", role="worker",
            target="all", payload="out of order", ts="2026-12-26T18:48:00Z",
        )
        prev = "0" * 64
        h1 = compute_entry_hash(prev, e1)
        self.db.conn.execute(
            """
            INSERT INTO ledger_entries (
                msg_id, parent_id, schema_version, author, role, target,
                ts, approval_id, payload, payload_sha256, prev_hash, entry_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                e1["msg_id"], e1["parent_id"], e1["schema_version"], e1["author"],
                e1["role"], e1["target"], e1["ts"], e1["approval_id"],
                e1["payload"], e1["payload_sha256"], prev, h1,
            ),
        )
        ok, reason = self.db.verify_chain()
        self.assertFalse(ok)
        self.assertIn("missing or out of order", reason)

    def test_14_valid_append_succeeds_after_rollback(self):
        bad = build_envelope(
            msg_id="msg-rb-1", parent_id=None, author="gemini", role="worker",
            target="all", payload="fail once", ts="2026-12-26T18:49:00Z",
        )
        with self.assertRaises(RuntimeError):
            self.db.append(bad, fail_after_insert=True)
        good = build_envelope(
            msg_id="msg-rb-2", parent_id=None, author="mukesh", role="owner",
            target="all", payload="succeed after rollback", ts="2026-12-26T18:49:01Z",
        )
        seq, _ = self.db.append(good)
        self.assertEqual(seq, 1)
        ok, msg = self.db.verify_chain()
        self.assertTrue(ok, msg)

    def test_15_duplicate_tip_checkpoint_deduplicated_cleanly(self):
        e1 = build_envelope(
            msg_id="msg-dedup-1", parent_id=None, author="mukesh", role="owner",
            target="all", payload="checkpoint tip", ts="2026-12-26T18:50:00Z",
        )
        self.db.append(e1)
        cp1 = self.db.create_checkpoint(note="first-cp", anchor_path=self.anchor_path)
        cp2 = self.db.create_checkpoint(note="second-cp", anchor_path=self.anchor_path)
        self.assertFalse(cp1["deduplicated"])
        self.assertTrue(cp2["deduplicated"])
        self.assertEqual(cp2["up_to_seq"], cp1["up_to_seq"])
        self.assertEqual(cp2["tip_hash"], cp1["tip_hash"])
        self.assertEqual(cp2["note"], "first-cp")
        count = self.db.conn.execute("SELECT COUNT(*) FROM checkpoints").fetchone()[0]
        self.assertEqual(count, 1)
        ok, msg = self.db.verify_chain(trusted_checkpoint=cp2, external_anchor_path=self.anchor_path)
        self.assertTrue(ok, msg)


if __name__ == "__main__":
    unittest.main(verbosity=2)
