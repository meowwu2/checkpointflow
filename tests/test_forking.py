"""Create explicitly linked cancelled-run successors without resetting budgets."""

from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.attempts import report_attempts
from checkpointflow.exporting import export_run
import checkpointflow.forking as forking
from checkpointflow.integrity import preflight_run
from checkpointflow.journal import Journal, JournalError
from checkpointflow.locking import RunLockedError, run_lock
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.runner import cancel_run, resume_run, run_workflow


class ForkingTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.database = self.root / "journal.sqlite"
        self.workdir = self.root / "work"

    def start_failed(self, *, limited=False):
        gate = {"id": "gate", "op": "fail_once", "needs": ["prepare"]}
        if limited:
            gate["retry"] = {"max_attempts": 1}
        workflow = parse_workflow({"name": "cancelled-source", "tasks": [
            {"id": "prepare", "op": "write_json",
             "params": {"path": "input.json", "data": {"value": 1}}},
            gate,
            {"id": "report", "op": "collect", "needs": ["gate", "prepare"],
             "params": {"path": "report.json"}},
        ]})
        result = run_workflow(workflow, self.database, self.workdir, "source")
        self.assertEqual(result["status"], "failed")
        return result

    def cancelled_source(self, *, limited=False):
        self.start_failed(limited=limited)
        result = cancel_run(self.database, "source")
        self.assertEqual(result["status"], "cancelled")
        return result

    def files(self):
        return {path.name: (path.read_bytes(), path.stat().st_mtime_ns)
                for path in self.workdir.iterdir() if path.is_file()}

    def run_ids(self):
        with Journal(self.database, read_only=True) as journal:
            return [run["id"] for run in journal.list_runs()]

    def test_reuses_success_and_inherits_budget_without_fabricating_execution(self):
        cancelled = self.cancelled_source()
        source = export_run(self.database, "source")
        files = self.files()
        target = forking.fork_cancelled_run(self.database, "source", "child")
        self.assertEqual(target["fork"], {"source_run_id": "source", "attempt_policy": "inherit"})
        self.assertEqual(target["status"], "running")
        self.assertEqual(target["digest"], source["run"]["digest"])
        self.assertEqual(target["tasks"]["prepare"], cancelled["tasks"]["prepare"])
        self.assertEqual(target["tasks"]["gate"],
                         {"status": "pending", "attempts": 1, "result": None, "error": None})
        target_record = export_run(self.database, "child")
        self.assertEqual(target_record["run"]["workdir"], source["run"]["workdir"])
        self.assertEqual(target_record["run"]["workflow"], source["run"]["workflow"])
        self.assertEqual([event["kind"] for event in target_record["events"]],
                         ["run_created", "run_forked"])
        provenance = target_record["events"][-1]["payload"]
        self.assertEqual(provenance["source_run_id"], "source")
        self.assertEqual(provenance["attempt_policy"], "inherit")
        self.assertEqual(provenance["reused_tasks"], ["prepare"])
        self.assertEqual(provenance["inherited_attempts"], {"gate": 1, "prepare": 1, "report": 0})
        self.assertEqual(report_attempts(self.database, "child", "prepare")["attempts"], [])
        self.assertEqual(export_run(self.database, "source"), source)
        self.assertEqual(self.files(), files)

        resumed = resume_run(self.database, "child", jobs=2)
        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual(resumed["tasks"]["prepare"], cancelled["tasks"]["prepare"])
        self.assertEqual(resumed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(report_attempts(self.database, "child", "gate")["attempts"][0]["attempt"], 2)
        self.assertEqual(self.files()["input.json"], files["input.json"])
        self.assertEqual(export_run(self.database, "source"), source)

    def test_changed_successful_file_refuses_before_creating_a_target(self):
        self.cancelled_source()
        artifact = self.workdir / "input.json"
        artifact.write_bytes(artifact.read_bytes().replace(b"1", b"2"))
        before = export_run(self.database, "source")
        files = self.files()
        database_bytes = self.database.read_bytes()
        with self.assertRaises(forking.ForkPreflightError) as caught:
            forking.fork_cancelled_run(self.database, "source", "child")
        self.assertEqual(caught.exception.report["summary"]["modified"], 1)
        self.assertEqual(self.run_ids(), ["source"])
        self.assertEqual(export_run(self.database, "source"), before)
        self.assertEqual(self.files(), files)
        self.assertEqual(self.database.read_bytes(), database_bytes)

    def test_identity_errors_are_rejected_before_creating_state(self):
        missing = self.root / "missing" / "journal.sqlite"
        for source, target in (("source", "source"), ("bad/id", "child"), ("source", "bad/id")):
            with self.subTest(source=source, target=target):
                with self.assertRaises(WorkflowError):
                    forking.fork_cancelled_run(missing, source, target)
                self.assertFalse(missing.parent.exists())
        with self.assertRaises(WorkflowError):
            forking.fork_cancelled_run(missing, "source", "child")
        self.assertFalse(missing.parent.exists())

    def test_source_must_be_confirmed_cancelled_before_probing(self):
        self.start_failed()
        with mock.patch("checkpointflow.forking.preflight_run", side_effect=AssertionError("unexpected probe")):
            with self.assertRaisesRegex(WorkflowError, "confirmed cancelled"):
                forking.fork_cancelled_run(self.database, "source", "child")
        resume_run(self.database, "source")
        with mock.patch("checkpointflow.forking.preflight_run", side_effect=AssertionError("unexpected probe")):
            with self.assertRaises(WorkflowError):
                forking.fork_cancelled_run(self.database, "source", "child")
        self.assertEqual(self.run_ids(), ["source"])

    def test_probes_hold_both_locks_in_stable_order_and_lock_conflicts_stop_early(self):
        self.cancelled_source()
        order = []

        @contextmanager
        def recorded_lock(database, run_id):
            order.append(run_id)
            with run_lock(database, run_id):
                yield

        def probe(database, run_id):
            for locked in ("source", "a-child"):
                with self.assertRaises(RunLockedError):
                    with run_lock(database, locked):
                        pass
            return preflight_run(database, run_id)

        with mock.patch("checkpointflow.forking.run_lock", side_effect=recorded_lock), \
                mock.patch("checkpointflow.forking.preflight_run", side_effect=probe):
            forking.fork_cancelled_run(self.database, "source", "a-child")
        self.assertEqual(order, ["a-child", "source"])
        before = export_run(self.database, "source")
        with run_lock(self.database, "z-child"), \
                mock.patch("checkpointflow.forking.preflight_run", side_effect=AssertionError("lockless probe")):
            with self.assertRaises(RunLockedError):
                forking.fork_cancelled_run(self.database, "source", "z-child")
        self.assertEqual(export_run(self.database, "source"), before)
        self.assertEqual(self.run_ids(), ["a-child", "source"])
        with run_lock(self.database, "source"):
            pass

    def test_single_child_policy_and_cancelled_successor_chain_preserve_counts(self):
        self.cancelled_source()
        forking.fork_cancelled_run(self.database, "source", "child")
        with self.assertRaises(JournalError):
            forking.fork_cancelled_run(self.database, "source", "sibling")
        cancel_run(self.database, "child")
        child_before = export_run(self.database, "child")
        grandchild = forking.fork_cancelled_run(self.database, "child", "grandchild")
        self.assertEqual(grandchild["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(grandchild["tasks"]["prepare"]["attempts"], 1)
        self.assertEqual(export_run(self.database, "child"), child_before)
        with self.assertRaises(JournalError):
            forking.fork_cancelled_run(self.database, "source", "sibling")
        self.assertEqual(self.run_ids(), ["child", "grandchild", "source"])

    def test_fork_does_not_refresh_an_exhausted_lifetime_cap(self):
        self.cancelled_source(limited=True)
        forking.fork_cancelled_run(self.database, "source", "child")
        result = resume_run(self.database, "child")
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(report_attempts(self.database, "child", "gate")["attempts"], [])
        self.assertFalse((self.workdir / "report.json").exists())

    def test_successful_source_checkpoint_requires_successful_dependencies(self):
        self.cancelled_source()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("UPDATE tasks SET status = 'succeeded', attempts = 1, result_json = '{}' WHERE task_id = 'report'")
            connection.commit()
        with mock.patch("checkpointflow.forking.preflight_run", side_effect=AssertionError("inconsistent evidence")):
            with self.assertRaisesRegex(WorkflowError, "unfinished dependencies"):
                forking.fork_cancelled_run(self.database, "source", "child")
        self.assertEqual(self.run_ids(), ["source"])
