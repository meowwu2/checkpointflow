"""Opt-in start-label evidence is distinct from count-only lineage budgets."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.journal import Journal, JournalError, _SCHEMA, _ADD_RETRY_DEADLINE
from checkpointflow.lineage import lineage_run
from checkpointflow.model import WorkflowError


class LineageStartAuditTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.database = self.directory / "journal.sqlite"
        self.writer = Journal(self.database)
        self.addCleanup(self.writer.close)
        self.writer.initialize_run("root", "digest", "{}", ("done", "gate", "never"))
        self.writer.start_task("root", "done")
        self.writer.succeed_task("root", "done", {"saved": "result"})
        self.writer.start_task("root", "gate")
        self.writer.fail_task("root", "gate", "first failure")
        self.writer.finish_run("root", "failed")

    def read(self, run_id="root", **kwargs):
        return lineage_run(self.database, run_id, verify_starts=True, **kwargs)

    def start_rows(self, run_id="root", task="gate"):
        return self.writer._db().execute(
            "SELECT seq,payload_json FROM events WHERE run_id=? AND task_id=? "
            "AND kind='task_started' ORDER BY seq", (run_id, task),
        ).fetchall()

    def change_start(self, value, run_id="root", task="gate"):
        row = self.start_rows(run_id, task)[0]
        self.writer._db().execute("UPDATE events SET payload_json=? WHERE seq=?", (value, row["seq"]))
        return row["seq"]

    def chain(self):
        self.writer.request_cancel("root")
        self.writer.fork_cancelled_run("root", "child")
        self.writer.request_cancel("child")
        self.writer.fork_cancelled_run("child", "grandchild")
        self.writer.start_task("grandchild", "gate")
        self.writer.succeed_task("grandchild", "gate", None)
        self.writer.start_task("grandchild", "never")
        self.writer.succeed_task("grandchild", "never", None)
        self.writer.finish_run("grandchild", "succeeded")

    def test_real_chain_uses_inherited_offset_without_inventing_reused_starts(self):
        self.chain()
        before = {run: self.writer.read_run_record(run) for run in ("root", "child", "grandchild")}
        report = self.read("grandchild", task_id="gate")
        self.assertTrue(report["ok"])
        self.assertTrue(report["verify_starts"])
        self.assertEqual([run["task"]["inherited_attempts"] for run in report["runs"]], [1, 1, 0])
        self.assertEqual([run["start_audit"]["checked"] for run in report["runs"]], [2, 0, 2])
        self.assertEqual([run["task"]["start_audit"]["checked"] for run in report["runs"]], [1, 0, 1])
        self.assertTrue(all(run["start_audit"]["invalid"] == 0 for run in report["runs"]))
        reused = self.read("grandchild", task_id="done")["runs"][0]["task"]
        self.assertEqual(reused["start_audit"], {"checked": 0, "invalid": 0, "first_issue": None})
        self.assertTrue(reused["consistent"])
        self.assertEqual({run: self.writer.read_run_record(run) for run in before}, before)

    def test_duplicate_gap_and_reordered_labels_are_not_hidden_by_equal_counts(self):
        for _ in range(2):
            self.writer.start_task("root", "gate")
            self.writer.fail_task("root", "gate", "again")
        rows = self.start_rows()
        for values, invalid in (((1, 1, 3), 1), ((1, 3, 4), 2), ((2, 1, 3), 2)):
            with self.subTest(values=values):
                for row, number in zip(rows, values):
                    self.writer._db().execute("UPDATE events SET payload_json=? WHERE seq=?",
                                              (json.dumps({"attempt": number}), row["seq"]))
                self.assertTrue(lineage_run(self.database, "root")["ok"])
                report = self.read(task_id="gate")
                self.assertFalse(report["ok"])
                self.assertEqual(report["runs"][0]["budget"]["inconsistent_tasks"], 0)
                evidence = report["runs"][0]["task"]["start_audit"]
                self.assertEqual((evidence["checked"], evidence["invalid"]), (3, invalid))
                self.assertEqual(evidence["first_issue"]["reason"], "attempt_mismatch")

    def test_removed_start_cannot_be_hidden_by_lowering_checkpoint_to_same_row_count(self):
        for _ in range(2):
            self.writer.start_task("root", "gate")
            self.writer.fail_task("root", "gate", "again")
        rows = self.start_rows()
        self.writer._db().execute("DELETE FROM events WHERE seq=?", (rows[1]["seq"],))
        self.writer._db().execute("UPDATE tasks SET attempts=2 WHERE run_id='root' AND task_id='gate'")
        self.assertTrue(lineage_run(self.database, "root")["ok"])
        issue = self.read(task_id="gate")["runs"][0]["task"]["start_audit"]["first_issue"]
        self.assertEqual((issue["seq"], issue["expected_attempt"], issue["observed_attempt"]), (rows[2]["seq"], 2, 3))

    def test_malformed_missing_noninteger_and_ambiguous_payloads_are_evidence(self):
        values = ["{", "null", "[]", "{}", '{"attempt":true}', '{"attempt":0}',
                  '{"attempt":-1}', '{"attempt":1.0}', '{"attempt":"1"}', '{"attempt":NaN}',
                  '{"attempt":2,"attempt":1}', '{"attempt":1,"extra":{"x":1,"x":2}}']
        for payload in values:
            with self.subTest(payload=payload):
                seq = self.change_start(payload)
                self.assertTrue(lineage_run(self.database, "root")["ok"])
                report = self.read(task_id="gate")
                self.assertFalse(report["ok"])
                issue = report["runs"][0]["task"]["start_audit"]["first_issue"]
                self.assertEqual((issue["seq"], issue["expected_attempt"], issue["observed_attempt"]), (seq, 1, None))
                self.assertIn(issue["reason"], ("invalid_payload", "invalid_attempt"))

    def test_counter_disagreement_is_not_replaced_by_valid_numbering(self):
        self.writer._db().execute("UPDATE tasks SET attempts=2 WHERE run_id='root' AND task_id='gate'")
        report = self.read(task_id="gate")
        self.assertFalse(report["ok"])
        self.assertEqual(report["runs"][0]["budget"]["inconsistent_tasks"], 1)
        self.assertEqual(report["runs"][0]["start_audit"]["invalid"], 0)
        self.assertFalse(report["runs"][0]["task"]["consistent"])

    def test_task_selection_does_not_hide_issues_elsewhere_and_default_json_is_unchanged(self):
        baseline = lineage_run(self.database, "root", task_id="done")
        self.change_start('{"attempt":7}')
        self.assertEqual(lineage_run(self.database, "root", task_id="done", verify_starts=False), baseline)
        report = self.read(task_id="done")
        self.assertFalse(report["ok"])
        self.assertTrue(report["runs"][0]["task"]["consistent"])
        self.assertEqual(report["runs"][0]["start_audit"]["first_issue"]["task_id"], "gate")
        self.assertNotIn("verify_starts", baseline)
        self.assertNotIn("start_audit", baseline["runs"][0])

    def test_reused_task_cannot_gain_a_local_start_with_matching_total(self):
        self.writer.request_cancel("root")
        self.writer.fork_cancelled_run("root", "child")
        self.writer._event(self.writer._db(), "child", "task_started", "done", {"attempt": 2})
        self.writer._db().execute("UPDATE tasks SET attempts=2 WHERE run_id='child' AND task_id='done'")
        self.assertTrue(lineage_run(self.database, "child")["ok"])
        report = self.read("child", task_id="done")
        self.assertFalse(report["ok"])
        self.assertEqual(report["runs"][0]["task"]["start_audit"]["first_issue"]["reason"], "reused_task_started")

    def test_child_start_before_fork_is_not_valid_even_with_expected_number(self):
        self.writer.request_cancel("root")
        self.writer.fork_cancelled_run("root", "child")
        self.writer._db().execute("UPDATE events SET kind='task_started',task_id='gate',payload_json=? "
                                  "WHERE run_id='child' AND kind='run_created'", ('{"attempt":2}',))
        self.writer._db().execute("UPDATE tasks SET attempts=2,status='failed' WHERE run_id='child' AND task_id='gate'")
        self.assertTrue(lineage_run(self.database, "child")["ok"])
        report = self.read("child", task_id="gate")
        issue = report["runs"][0]["task"]["start_audit"]["first_issue"]
        self.assertFalse(report["ok"])
        self.assertEqual(issue["reason"], "before_fork")
        self.assertLess(issue["seq"], report["runs"][0]["fork_seq"])

    def test_truncation_does_not_verify_omitted_source_start_payloads(self):
        self.chain()
        self.change_start('{"attempt":9}')
        report = self.read("grandchild", limit=2)
        self.assertTrue(report["ok"])
        self.assertEqual(report["ancestry"], {"limit": 2, "complete": False, "next_source_run_id": "root"})
        root = self.read(report["ancestry"]["next_source_run_id"])
        self.assertFalse(root["ok"])
        self.assertFalse(self.read("grandchild")["ok"])

    def test_first_issue_and_summary_are_compact_without_returning_payloads(self):
        marker = "private fixture marker" * 1000
        self.change_start(json.dumps({"attempt": 9, "extension": marker}), task="done")
        self.change_start('{"attempt":8}')
        report = self.read()
        audit = report["runs"][0]["start_audit"]
        self.assertEqual((audit["checked"], audit["invalid"], audit["inconsistent_tasks"]), (2, 2, 2))
        self.assertEqual(audit["first_issue"]["task_id"], "done")
        self.assertLess(len(json.dumps(report)), 1500)
        self.assertNotIn(marker, json.dumps(report))

    def test_payload_scan_shares_snapshot_with_saved_counters_and_fork_metadata(self):
        with Journal(self.database, read_only=True) as reader:
            before = reader.read_lineage_snapshot("root", verify_starts=True)
            commits, errors = [], []
            def advance(statement):
                if "kind = 'task_started' ORDER BY seq" in statement and not commits:
                    try:
                        self.writer.start_task("root", "gate")
                        self.writer.fail_task("root", "gate", "second failure")
                        commits.append(True)
                    except BaseException as exc:
                        errors.append(exc)
            reader._db().set_trace_callback(advance)
            captured = reader.read_lineage_snapshot("root", verify_starts=True)
            reader._db().set_trace_callback(None)
            self.assertEqual(errors, [])
            self.assertEqual(commits, [True])
            self.assertEqual(captured, before)
            after = reader.read_lineage_snapshot("root", verify_starts=True)
        self.assertEqual(after["nodes"][0]["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(after["nodes"][0]["starts"]["gate"], 2)
        self.assertEqual(after["nodes"][0]["start_audit"]["gate"]["invalid"], 0)

    def test_only_start_and_fork_payloads_are_decoded_without_definition_or_results(self):
        self.chain()
        self.writer._db().execute("UPDATE runs SET workflow_json='{' ")
        self.writer._db().execute("UPDATE tasks SET result_json='{' ")
        self.writer._db().execute("UPDATE events SET payload_json='{' WHERE kind NOT IN ('task_started','run_forked')")
        with Journal(self.database, read_only=True) as reader:
            def authorize(action, table, column, *unused):
                if action == sqlite3.SQLITE_READ and (table, column) in {("runs", "workflow_json"), ("tasks", "result_json")}:
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK
            reader._db().set_authorizer(authorize)
            snapshot = reader.read_lineage_snapshot("grandchild", verify_starts=True)
            self.assertEqual([node["starts"] for node in snapshot["nodes"]], [{"gate": 1, "never": 1}, {}, {"done": 1, "gate": 1}])
            reader._db().set_authorizer(None)
        self.assertTrue(self.read("grandchild")["ok"])

    def test_strict_boolean_option_and_caller_transactions_are_preserved(self):
        for value in (None, 0, 1, "yes", [], {}):
            with self.subTest(value=value), self.assertRaisesRegex(WorkflowError, "boolean"):
                lineage_run(self.directory / "missing.sqlite", "root", verify_starts=value)
            with self.assertRaisesRegex(JournalError, "boolean"):
                self.writer.read_lineage_snapshot("root", verify_starts=value)
            self.assertFalse(self.writer._db().in_transaction)
        self.assertFalse((self.directory / "missing.sqlite").exists())
        with Journal(self.database, read_only=True) as reader:
            reader._db().execute("BEGIN")
            with self.assertRaisesRegex(JournalError, "active transaction"):
                reader.read_lineage_snapshot("root", verify_starts=True)
            self.assertTrue(reader._db().in_transaction)
            reader._db().rollback()

    def test_interruption_rolls_back_owned_read_transaction_and_does_not_write(self):
        before = self.writer.read_run_record("root")
        with Journal(self.database, read_only=True) as reader:
            with mock.patch("checkpointflow.journal._decode_json", side_effect=KeyboardInterrupt("stop audit")):
                with self.assertRaisesRegex(KeyboardInterrupt, "stop audit"):
                    reader.read_lineage_snapshot("root", verify_starts=True)
            self.assertFalse(reader._db().in_transaction)
            self.assertTrue(reader.read_lineage_snapshot("root", verify_starts=True)["complete"])
        self.assertEqual(self.writer.read_run_record("root"), before)

    def test_unknown_start_identity_is_a_structural_error(self):
        self.writer._event(self.writer._db(), "root", "task_started", None, {"attempt": 1})
        for option in (False, True):
            with self.subTest(verify_starts=option), self.assertRaisesRegex(JournalError, "checkpoints"):
                lineage_run(self.database, "root", verify_starts=option)

    def test_real_v1_v2_keep_bytes_version_and_missing_labels_are_not_invented(self):
        for version in (1, 2):
            legacy = self.directory / f"v{version}.sqlite"
            with closing(sqlite3.connect(legacy)) as db:
                for statement in _SCHEMA:
                    db.execute(statement)
                if version == 2:
                    db.execute(_ADD_RETRY_DEADLINE)
                db.executemany("INSERT INTO runs VALUES (?,?,?,?)", self.writer._db().execute(
                    "SELECT id,workflow_digest,workflow_json,status FROM runs"))
                columns = "run_id,task_id,position,status,attempts,result_json,error" + (",retry_not_before" if version == 2 else "")
                marks = ",".join("?" for _ in columns.split(","))
                db.executemany(f"INSERT INTO tasks VALUES ({marks})", self.writer._db().execute("SELECT " + columns + " FROM tasks"))
                db.executemany("INSERT INTO events VALUES (?,?,?,?,?,?)", self.writer._db().execute("SELECT seq,run_id,kind,task_id,payload_json,created_at FROM events"))
                db.execute(f"PRAGMA user_version={version}")
                db.commit()
            before = legacy.read_bytes()
            self.assertTrue(lineage_run(legacy, "root", verify_starts=True)["ok"])
            self.assertEqual(legacy.read_bytes(), before)
            with closing(sqlite3.connect(legacy)) as db:
                db.execute("UPDATE events SET payload_json='{}' WHERE kind='task_started' AND task_id='gate'")
                db.commit()
            damaged = legacy.read_bytes()
            report = lineage_run(legacy, "root", verify_starts=True, task_id="gate")
            self.assertFalse(report["ok"])
            self.assertEqual(report["runs"][0]["task"]["start_audit"]["first_issue"]["reason"], "invalid_attempt")
            self.assertEqual(legacy.read_bytes(), damaged)
            with closing(sqlite3.connect(legacy)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], version)
