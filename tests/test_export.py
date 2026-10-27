from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.backup import backup_journal
from checkpointflow.exporting import export_run
from checkpointflow.journal import Journal, JournalError
from checkpointflow.locking import run_lock
from checkpointflow.model import WorkflowError, canonical_json, parse_workflow, workflow_digest


class RunExportTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "unavailable-work"
        self.definition = {"name": "export", "tasks": [
            {"id": "zeta", "op": "write_json", "params": {"path": "out.json", "data": 7}},
            {"id": "alpha", "op": "fail_once", "needs": ["zeta"]},
        ]}

    def initialize(self, run_id="selected", *, definition=None, workdir=None):
        definition = self.definition if definition is None else definition
        workflow = parse_workflow(definition)
        with Journal(self.database) as journal:
            journal.initialize_run(run_id, workflow_digest(workflow), json.dumps({
                "workflow": definition,
                "workdir": str(self.workdir) if workdir is None else workdir,
            }, ensure_ascii=False), tuple(task.id for task in workflow.tasks))
        return workflow

    def database_state(self, run_id="selected"):
        with Journal(self.database, read_only=True) as journal:
            return journal.get_run(run_id), journal.task_states(run_id), journal.events(run_id)

    @staticmethod
    def encoded(record):
        return json.dumps(record, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")

    def test_legacy_definition_results_errors_and_event_order_roundtrip(self):
        workflow = self.initialize()
        with Journal(self.database) as journal:
            journal.start_task("selected", "zeta")
            journal.succeed_task("selected", "zeta", {
                "message": "完成", "values": [True, None, 12.5], "bytes": 9,
            })
            journal.start_task("selected", "alpha")
            journal.fail_task("selected", "alpha", "first attempt failed")
            journal.finish_run("selected", "failed")
            journal.start_task("selected", "alpha")
            journal.fail_task("selected", "alpha", "second attempt failed")
            journal.finish_run("selected", "failed")
        run, states, events = self.database_state()
        before = self.database.read_bytes()
        record = export_run(self.database, "selected")
        self.assertEqual(record, {
            "format": "checkpointflow.run-export", "format_version": 1,
            "run": {"id": "selected", "status": "failed", "digest": run["digest"],
                    "workflow": json.loads(canonical_json(workflow)), "workdir": str(self.workdir)},
            "tasks": states, "events": events,
        })
        self.assertEqual(list(record["tasks"]), ["alpha", "zeta"])
        self.assertEqual(record["tasks"]["alpha"], {
            "status": "failed", "attempts": 2, "result": None, "error": "second attempt failed",
        })
        self.assertEqual([task["id"] for task in record["run"]["workflow"]["tasks"]],
                         ["alpha", "zeta"])
        self.assertTrue(all("retry" not in task for task in record["run"]["workflow"]["tasks"]))
        self.assertEqual(json.loads(self.encoded(record)), record)
        self.assertEqual(self.database.read_bytes(), before)
        self.assertEqual(self.database_state(), (run, states, events))
        self.assertFalse(self.workdir.exists())

    def test_retry_policy_budget_and_decisions_are_preserved(self):
        definition = {"name": "retry-export", "tasks": [
            {"id": "gate", "op": "fail_once",
             "retry": {"max_attempts": 2, "delay_seconds": 0.25}},
        ]}
        self.initialize(definition=definition)
        with Journal(self.database) as journal:
            journal.start_task("selected", "gate")
            journal.fail_task("selected", "gate", "RetryableOperationError: temporary")
            journal.schedule_retry("selected", "gate", max_attempts=2, delay_seconds=0.25,
                                   error_type="RetryableOperationError")
            journal.start_task("selected", "gate")
            journal.fail_task("selected", "gate", "RetryableOperationError: still unavailable")
            journal.exhaust_task("selected", "gate", max_attempts=2)
            journal.finish_run("selected", "failed")
        before = self.database_state()
        record = export_run(self.database, "selected")
        self.assertEqual(record["run"]["workflow"]["tasks"][0]["retry"],
                         {"max_attempts": 2, "delay_seconds": 0.25})
        self.assertEqual(record["tasks"]["gate"]["attempts"], 2)
        self.assertIn("retry limit exhausted", record["tasks"]["gate"]["error"])
        self.assertEqual(record["events"], before[2])
        self.assertEqual([event["kind"] for event in record["events"]], [
            "run_created", "task_started", "task_failed", "task_retry_scheduled",
            "task_started", "task_failed", "task_retry_exhausted", "run_failed",
        ])
        self.assertEqual(json.loads(self.encoded(record)), record)
        self.assertEqual(self.database_state(), before)

    def test_running_attempt_export_does_not_acquire_run_lock_or_recover(self):
        self.initialize()
        with Journal(self.database) as journal:
            journal.start_task("selected", "zeta")
        before = self.database_state()
        with run_lock(self.database, "selected"), mock.patch.object(
                Journal, "recover_interrupted", side_effect=AssertionError("unexpected recovery")):
            record = export_run(self.database, "selected")
        self.assertEqual(record["run"]["status"], "running")
        self.assertEqual(record["tasks"]["zeta"], {
            "status": "running", "attempts": 1, "result": None, "error": None,
        })
        self.assertEqual(record["tasks"]["alpha"]["status"], "pending")
        self.assertEqual(self.database_state(), before)
        self.assertFalse(self.workdir.exists())

    def test_empty_run_retains_persisted_status(self):
        self.initialize(definition={"name": "empty", "tasks": []})
        pending = export_run(self.database, "selected")
        self.assertEqual(pending["run"]["status"], "running")
        self.assertEqual(pending["tasks"], {})
        self.assertEqual([event["kind"] for event in pending["events"]], ["run_created"])
        with Journal(self.database) as journal:
            journal.finish_run("selected", "succeeded")
        completed = export_run(self.database, "selected")
        self.assertEqual(completed["run"]["status"], "succeeded")
        self.assertEqual(completed["tasks"], {})
        self.assertFalse(self.workdir.exists())

    def test_other_run_is_excluded_and_global_event_sequence_gaps_remain(self):
        self.initialize()
        self.initialize("private-other", definition={"name": "secret-other", "tasks": []})
        with Journal(self.database) as journal:
            journal.start_task("selected", "zeta")
            journal.finish_run("private-other", "succeeded")
            journal.succeed_task("selected", "zeta", {"selected": True})
        record = export_run(self.database, "selected")
        sequences = [event["seq"] for event in record["events"]]
        self.assertEqual(sequences, [1, 3, 5])
        self.assertNotIn("private-other", self.encoded(record).decode("utf-8"))
        self.assertNotIn("secret-other", self.encoded(record).decode("utf-8"))
        self.assertEqual(set(record), {"format", "format_version", "run", "tasks", "events"})
        self.assertEqual(set(record["run"]), {"id", "status", "digest", "workflow", "workdir"})

    def test_original_json_and_workdir_are_unneeded_and_saved_string_is_exact(self):
        original = self.root / "original.json"
        original.write_text(json.dumps(self.definition), encoding="utf-8")
        saved_directory = self.workdir.as_posix() + "/missing/../original//"
        self.initialize(workdir=saved_directory)
        original.unlink()
        original_resolve = Path.resolve

        def resolve_database_only(path, *args, **kwargs):
            if path == Path(saved_directory):
                raise AssertionError("export must not resolve saved workdir")
            return original_resolve(path, *args, **kwargs)

        with mock.patch.object(Path, "resolve", resolve_database_only):
            record = export_run(self.database, "selected")
        self.assertEqual(record["run"]["workdir"], saved_directory)
        self.assertFalse(original.exists())
        self.assertFalse(self.workdir.exists())

    def test_unchanged_backup_and_original_produce_identical_export_bytes(self):
        self.initialize()
        with Journal(self.database) as journal:
            journal.start_task("selected", "zeta")
            journal.succeed_task("selected", "zeta", {"answer": 42})
        backup = self.root / "backup.sqlite"
        backup_journal(self.database, backup)
        source_before = self.database.read_bytes()
        backup_before = backup.read_bytes()
        original = self.encoded(export_run(self.database, "selected"))
        copied = self.encoded(export_run(backup, "selected"))
        self.assertEqual(original, copied)
        self.assertEqual(original, self.encoded(export_run(self.database, "selected")))
        self.assertEqual(self.database.read_bytes(), source_before)
        self.assertEqual(backup.read_bytes(), backup_before)

    def test_missing_database_does_not_create_parent_directory(self):
        missing = self.root / "not-created" / "state.sqlite"
        with self.assertRaisesRegex(WorkflowError, "journal does not exist"):
            export_run(missing, "selected")
        self.assertFalse(missing.parent.exists())

    def test_unknown_run_is_a_structured_error_without_database_changes(self):
        self.initialize()
        before = self.database.read_bytes()
        with self.assertRaisesRegex(JournalError, "Unknown run"):
            export_run(self.database, "absent")
        self.assertEqual(self.database.read_bytes(), before)

    def test_malformed_schema_is_rejected_without_modification(self):
        self.database.parent.mkdir(parents=True)
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("PRAGMA user_version = 1")
            connection.execute("CREATE TABLE runs (id TEXT)")
            connection.commit()
        before = self.database.read_bytes()
        with self.assertRaisesRegex(JournalError, "schema mismatch"):
            export_run(self.database, "selected")
        self.assertEqual(self.database.read_bytes(), before)

    def test_future_schema_version_is_rejected_without_modification(self):
        self.initialize()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("PRAGMA user_version = 99")
            connection.commit()
        before = self.database.read_bytes()
        with self.assertRaisesRegex(JournalError, "schema version"):
            export_run(self.database, "selected")
        self.assertEqual(self.database.read_bytes(), before)

    def test_malformed_snapshot_and_fingerprint_are_structured_errors(self):
        self.initialize()
        original_run = self.database_state()[0]
        snapshot = json.loads(original_run["workflow_json"])
        invalid = [
            ("{", original_run["digest"], "not valid JSON"),
            ("[]", original_run["digest"], "contain workflow and workdir"),
            (json.dumps({"workflow": self.definition}), original_run["digest"],
             "contain workflow and workdir"),
            (json.dumps({**snapshot, "workdir": "relative/path"}), original_run["digest"],
             "must be absolute"),
            (json.dumps({**snapshot, "workdir": None}), original_run["digest"], "path string"),
            (original_run["workflow_json"], "different-digest", "fingerprint"),
        ]
        for workflow_json, digest, message in invalid:
            with self.subTest(message=message):
                with closing(sqlite3.connect(self.database)) as connection:
                    connection.execute("UPDATE runs SET workflow_json=?, workflow_digest=? WHERE id=?",
                                       (workflow_json, digest, "selected"))
                    connection.commit()
                before = self.database.read_bytes()
                with self.assertRaisesRegex(WorkflowError, message):
                    export_run(self.database, "selected")
                self.assertEqual(self.database.read_bytes(), before)

    def test_task_identity_mismatch_is_rejected_without_repair(self):
        self.initialize()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("UPDATE tasks SET task_id='unexpected' WHERE task_id='alpha'")
            connection.commit()
        before = self.database.read_bytes()
        with self.assertRaisesRegex(WorkflowError, "checkpoints do not match"):
            export_run(self.database, "selected")
        self.assertEqual(self.database.read_bytes(), before)

    def test_malformed_committed_result_or_event_json_is_rejected(self):
        for table, field, condition in (
                ("tasks", "result_json", "task_id='zeta'"),
                ("events", "payload_json", "kind='run_created'")):
            with self.subTest(table=table):
                database = self.root / f"invalid-{table}.sqlite"
                workflow = parse_workflow(self.definition)
                with Journal(database) as journal:
                    journal.initialize_run("selected", workflow_digest(workflow), json.dumps({
                        "workflow": self.definition, "workdir": str(self.workdir),
                    }), ("zeta", "alpha"))
                with closing(sqlite3.connect(database)) as connection:
                    connection.execute(f"UPDATE {table} SET {field}='{{' WHERE {condition}")
                    connection.commit()
                before = database.read_bytes()
                with self.assertRaisesRegex(JournalError, "Invalid JSON"):
                    export_run(database, "selected")
                self.assertEqual(database.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
