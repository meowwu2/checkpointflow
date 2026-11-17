"""Explicit root relocation preserves source identity and lifetime budgets."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import threading
import unittest
from unittest import mock

from checkpointflow.attempts import report_attempts
from checkpointflow.exporting import export_run
import checkpointflow.forking as forking
from checkpointflow.journal import Journal, JournalError, _decode_fork_provenance, _SCHEMA, _ADD_RETRY_DEADLINE
from checkpointflow.lineage import lineage_run
from checkpointflow.locking import RunLockedError, run_lock
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.runner import cancel_run, resume_run, run_workflow


class MappedForkTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local/test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.db = self.root / "journal.sqlite"
        self.work = self.root / "original"
        self.target = self.root / "candidate"
        self.work.mkdir()
        (self.work / "input.bin").write_bytes(b"x")

    def start(self, *, limited=False, cancel=True, supersede=False):
        reader = {"path": "input.bin", "expected": {"bytes": 1, "sha256": sha256(b"x").hexdigest()}}
        if supersede:
            reader["superseded_by"] = "writer"
        gate = {"id": "gate", "op": "fail_once", "needs": ["writer"]}
        if limited:
            gate["retry"] = {"max_attempts": 1}
        workflow = parse_workflow({"name": "mapped-fork", "tasks": [
            {"id": "reader", "op": "hash_file", "params": reader},
            {"id": "writer", "op": "write_json", "needs": ["reader"],
             "params": {"path": "input.bin" if supersede else "output.json", "data": 42}},
            gate,
            {"id": "report", "op": "collect", "needs": ["reader", "writer", "gate"],
             "params": {"path": "report.json"}},
        ]})
        self.assertEqual(run_workflow(workflow, self.db, self.work, "source", jobs=2)["status"], "failed")
        if cancel:
            self.assertEqual(cancel_run(self.db, "source")["status"], "cancelled")
        shutil.copytree(self.work, self.target)  # The caller, not the product, copies files.

    def record(self, run_id="source"):
        with Journal(self.db, read_only=True) as journal:
            return journal.read_run_record(run_id)

    def absent(self, run_id="child"):
        with Journal(self.db, read_only=True) as journal:
            for table in ("runs", "tasks", "events"):
                column = "id" if table == "runs" else "run_id"
                self.assertEqual(journal._db().execute(
                    f"SELECT COUNT(*) FROM {table} WHERE {column}=?", (run_id,)).fetchone()[0], 0)

    def files(self):
        return {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.target.iterdir() if p.is_file()}

    def fork(self):
        return forking.fork_mapped_run(self.db, "source", "child", self.target)

    def offline(self):
        destination = self.root / "offline-original"
        self.assertTrue(self.work.resolve().is_relative_to(self.root))
        self.assertTrue(destination.absolute().is_relative_to(self.root))
        self.work.rename(destination)

    def test_offline_source_reuses_results_and_resumes_only_in_new_root(self):
        self.start(supersede=True)
        original, files = export_run(self.db, "source"), self.files()
        self.offline()
        target = self.fork()
        self.assertEqual(target["tasks"]["reader"], original["tasks"]["reader"])
        self.assertEqual(target["tasks"]["gate"]["attempts"], 1)
        created = export_run(self.db, "child")
        self.assertEqual(created["run"]["workdir"], str(self.target))
        self.assertEqual(created["run"]["workflow"], original["run"]["workflow"])
        self.assertEqual([e["kind"] for e in created["events"]], ["run_created", "run_forked"])
        origin = created["events"][-1]["payload"]
        self.assertEqual(origin["format_version"], 2)
        self.assertEqual(origin["mapping"], {"source_workdir": str(self.work), "target_workdir": str(self.target)})
        self.assertEqual(report_attempts(self.db, "child", "reader")["attempts"], [])
        self.assertEqual(self.files(), files)
        result = resume_run(self.db, "child", preflight=True, jobs=2)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(result["tasks"]["reader"], original["tasks"]["reader"])
        self.assertEqual(self.files()["input.bin"], files["input.bin"])
        self.assertFalse(self.work.exists())
        self.assertEqual(export_run(self.db, "source"), original)
        audit = lineage_run(self.db, "child", task_id="gate", verify_starts=True)
        self.assertTrue(audit["ok"])
        self.assertEqual(audit["runs"][0]["mapping"], origin["mapping"])
        self.assertEqual(audit["runs"][0]["task"]["local_starts"], 1)
        self.assertEqual(audit["runs"][0]["task"]["inherited_attempts"], 1)
        self.assertNotIn("mapping", audit["runs"][1])

    def test_drift_refuses_before_writable_open_and_keeps_target_absent(self):
        self.start()
        (self.target / "input.bin").write_bytes(b"y")
        before, raw, files = self.record(), self.db.read_bytes(), self.files()
        with self.assertRaises(forking.ForkPreflightError) as caught:
            self.fork()
        self.assertFalse(caught.exception.report["ok"])
        self.assertEqual(caught.exception.report["mapping"]["target_workdir"], str(self.target))
        self.absent()
        self.assertEqual(self.record(), before)
        self.assertEqual(self.db.read_bytes(), raw)
        self.assertEqual(self.files(), files)

    def test_nonterminal_source_is_refused_before_file_probe(self):
        self.start(cancel=False)
        before = self.record()
        with mock.patch.object(forking, "_preflight_report", side_effect=AssertionError("unexpected probe")):
            with self.assertRaisesRegex(WorkflowError, "confirmed cancelled"):
                self.fork()
        self.absent()
        self.assertEqual(self.record(), before)

    def test_invalid_target_identity_locations_and_existing_identity_fail_without_probe(self):
        self.start()
        before = self.record()
        for source, target, root in (("source", "source", self.target), ("source", "bad/id", self.target),
                                     ("source", "child", self.root / "missing"),
                                     ("source", "child", self.db), ("source", "child", self.root),
                                     ("source", "source", self.target)):
            with self.subTest(target=target, root=root):
                with mock.patch.object(forking, "_preflight_report", side_effect=AssertionError("unexpected probe")):
                    with self.assertRaises(WorkflowError):
                        forking.fork_mapped_run(self.db, source, target, root)
        self.absent()
        self.assertEqual(self.record(), before)
        self.assertFalse((self.root / "missing").exists())
        with Journal(self.db) as journal:
            journal.initialize_run("occupied", "fixture", "{}", ())
        with mock.patch.object(forking, "_preflight_report", side_effect=AssertionError("unexpected probe")):
            with self.assertRaisesRegex(WorkflowError, "already exists"):
                forking.fork_mapped_run(self.db, "source", "occupied", self.target)

    def test_foreign_root_is_preserved_as_a_label_and_never_resolved(self):
        self.start()
        foreign = "/old-host/unavailable/work" if Path("C:/").is_absolute() else "Z:/old-host/work"
        with closing(sqlite3.connect(self.db)) as db:
            snapshot = json.loads(db.execute("SELECT workflow_json FROM runs").fetchone()[0])
            snapshot["workdir"] = foreign
            db.execute("UPDATE runs SET workflow_json=?", (json.dumps(snapshot),))
            db.commit()
        before = self.record()
        resolve = Path.resolve
        def guard(path, *args, **kwargs):
            if path == Path(foreign):
                raise AssertionError("old root resolved")
            return resolve(path, *args, **kwargs)
        with mock.patch.object(Path, "resolve", guard):
            result = self.fork()
        self.assertEqual(result["fork"]["mapping"]["source_workdir"], foreign)
        self.assertEqual(self.record(), before)
        self.assertEqual(resume_run(self.db, "child", preflight=True)["status"], "succeeded")

    def test_checkpoint_change_after_probe_is_rejected_including_bool_equal_to_int(self):
        self.start()
        probe = forking._preflight_report
        def mutate(*args):
            report = probe(*args)
            with closing(sqlite3.connect(self.db)) as db:
                result = json.loads(db.execute("SELECT result_json FROM tasks WHERE task_id='reader'").fetchone()[0])
                self.assertEqual(result["bytes"], 1)
                result["bytes"] = True  # A plain Python dict comparison would accept True == 1.
                db.execute("UPDATE tasks SET result_json=? WHERE task_id='reader'", (json.dumps(result),))
                db.commit()
            return report
        with mock.patch.object(forking, "_preflight_report", side_effect=mutate):
            with self.assertRaisesRegex(JournalError, "source changed"):
                self.fork()
        self.absent()

    def test_definition_change_after_probe_is_rejected(self):
        self.start()
        probe = forking._preflight_report
        def mutate(*args):
            report = probe(*args)
            with closing(sqlite3.connect(self.db)) as db:
                snapshot = json.loads(db.execute("SELECT workflow_json FROM runs").fetchone()[0])
                snapshot["workdir"] = str(self.root / "different")
                db.execute("UPDATE runs SET workflow_json=?", (json.dumps(snapshot),))
                db.commit()
            return report
        with mock.patch.object(forking, "_preflight_report", side_effect=mutate):
            with self.assertRaisesRegex(JournalError, "source changed"):
                self.fork()
        self.absent()

    def test_both_locks_are_held_in_sorted_order_during_probe(self):
        self.start()
        order, probe = [], forking._preflight_report
        def lock(database, run_id):
            order.append(run_id)
            return run_lock(database, run_id)
        def guarded(*args):
            for run_id in ("source", "child"):
                with self.assertRaises(RunLockedError):
                    with run_lock(self.db, run_id):
                        pass
            return probe(*args)
        with mock.patch.object(forking, "run_lock", side_effect=lock), \
                mock.patch.object(forking, "_preflight_report", side_effect=guarded):
            self.fork()
        self.assertEqual(order, ["child", "source"])

    def test_probe_interrupt_releases_locks_without_creating_a_child(self):
        self.start()
        before = self.record()
        with mock.patch.object(forking, "_preflight_report", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.fork()
        self.absent()
        self.assertEqual(self.record(), before)
        self.fork()  # Both locks can be reacquired.

    def test_mixed_same_root_and_mapped_forks_share_one_child_policy(self):
        self.start()
        self.fork()
        with self.assertRaisesRegex(JournalError, "already has a fork child"):
            forking.fork_cancelled_run(self.db, "source", "sibling")
        cancel_run(self.db, "child")
        forking.fork_cancelled_run(self.db, "child", "grandchild")
        with self.assertRaisesRegex(JournalError, "already has a fork child"):
            forking.fork_mapped_run(self.db, "child", "sibling", self.target)
        cancel_run(self.db, "grandchild")
        last_root = self.root / "last-root"
        shutil.copytree(self.target, last_root)
        forking.fork_mapped_run(self.db, "grandchild", "last", last_root)
        self.assertEqual(resume_run(self.db, "last", preflight=True, jobs=2)["status"], "succeeded")
        report = lineage_run(self.db, "last", verify_starts=True, task_id="gate")
        self.assertTrue(report["ok"])
        self.assertEqual(["mapping" in run for run in report["runs"]], [True, False, True, False])
        self.assertEqual(report["runs"][0]["task"]["attempts"], 2)
        self.assertEqual(report["runs"][1]["child_run_id"], "last")

    def test_exhausted_budget_is_inherited_and_cannot_be_refreshed_by_mapping(self):
        self.start(limited=True)
        self.fork()
        state = resume_run(self.db, "child", jobs=2)
        self.assertEqual(state["status"], "failed")
        self.assertEqual(state["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(report_attempts(self.db, "child", "gate")["attempts"], [])
        record = self.record("child")
        resume_run(self.db, "child")
        self.assertEqual(self.record("child"), record)
        self.assertTrue(lineage_run(self.db, "child", verify_starts=True)["ok"])

    def test_transaction_event_failure_rolls_back_target_and_provenance_slot(self):
        self.start()
        before = self.record()
        event = Journal._event
        def fail(connection, run_id, kind, task_id=None, payload=None):
            if kind == "run_forked":
                raise JournalError("injected provenance failure")
            return event(connection, run_id, kind, task_id, payload)
        with mock.patch.object(Journal, "_event", side_effect=fail):
            with self.assertRaisesRegex(JournalError, "injected provenance"):
                self.fork()
        self.absent()
        self.assertEqual(self.record(), before)
        self.fork()

    def test_concurrent_same_root_and_mapped_creation_commit_only_one_child(self):
        self.start()
        before = self.record()
        source, states, _ = before
        barrier = threading.Barrier(2)
        def create(mapped):
            with Journal(self.db) as journal:
                barrier.wait(timeout=10)
                try:
                    if mapped:
                        journal.fork_mapped_run("source", "mapped", str(self.target),
                                                expected_source=source, expected_states=states)
                    else:
                        journal.fork_cancelled_run("source", "same")
                    return "success"
                except JournalError as exc:
                    self.assertIn("already has a fork child", str(exc))
                    return "refused"
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(create, (False, True)))
        self.assertCountEqual(results, ["success", "refused"])
        with Journal(self.db, read_only=True) as journal:
            self.assertEqual(journal._db().execute("SELECT COUNT(*) FROM runs").fetchone()[0], 2)
        self.assertEqual(self.record(), before)

    def test_legacy_source_refuses_without_upgrade_then_explicit_cancel_prepares_it(self):
        self.start(cancel=False)
        for version in (1, 2):
            legacy = self.root / f"v{version}.sqlite"
            with closing(sqlite3.connect(self.db)) as source, closing(sqlite3.connect(legacy)) as db:
                for statement in _SCHEMA:
                    db.execute(statement)
                if version == 2:
                    db.execute(_ADD_RETRY_DEADLINE)
                db.executemany("INSERT INTO runs VALUES (?,?,?,?)", source.execute("SELECT id,workflow_digest,workflow_json,status FROM runs"))
                columns = "run_id,task_id,position,status,attempts,result_json,error" + (",retry_not_before" if version == 2 else "")
                db.executemany("INSERT INTO tasks VALUES (" + ",".join("?" for _ in columns.split(",")) + ")",
                               source.execute("SELECT " + columns + " FROM tasks"))
                db.executemany("INSERT INTO events VALUES (?,?,?,?,?,?)", source.execute("SELECT seq,run_id,kind,task_id,payload_json,created_at FROM events"))
                db.execute(f"PRAGMA user_version={version}")
                db.commit()
            before = legacy.read_bytes()
            with self.assertRaisesRegex(WorkflowError, "confirmed cancelled"):
                forking.fork_mapped_run(legacy, "source", "child", self.target)
            self.assertEqual(legacy.read_bytes(), before)
            with closing(sqlite3.connect(legacy)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], version)
            cancel_run(legacy, "source")
            forking.fork_mapped_run(legacy, "source", "child", self.target)
            self.assertEqual(resume_run(legacy, "child", preflight=True)["status"], "succeeded")
            # Restore only our copied file set for the next independent fixture.
            if (self.target / "report.json").exists():
                (self.target / "report.json").unlink()

    def test_malformed_mapping_payloads_are_rejected_by_creator_and_lineage(self):
        self.start()
        self.fork()
        with Journal(self.db, read_only=True) as journal:
            payload = journal.events("child")[-1]["payload"]
        for mapping in ({}, {"source_workdir": str(self.work)},
                        {"source_workdir": "relative", "target_workdir": str(self.target)},
                        {"source_workdir": str(self.work), "target_workdir": True},
                        {"source_workdir": str(self.work), "target_workdir": "/bad\0root"}):
            with self.subTest(mapping=mapping):
                invalid = {**payload, "mapping": mapping}
                with self.assertRaises(JournalError):
                    _decode_fork_provenance(json.dumps(invalid))
        invalid = {**payload, "mapping": {"source_workdir": "relative", "target_workdir": str(self.target)}}
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE events SET payload_json=? WHERE run_id='child' AND kind='run_forked'", (json.dumps(invalid),))
            db.commit()
        with self.assertRaises(JournalError):
            lineage_run(self.db, "source")
        with self.assertRaises(JournalError):
            forking.fork_cancelled_run(self.db, "source", "sibling")
