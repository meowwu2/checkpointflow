"""Log-only inventory retains evidence distinctions and one committed snapshot."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.forking import fork_mapped_run
from checkpointflow.journal import Journal, JournalError, _SCHEMA, _ADD_RETRY_DEADLINE
from checkpointflow.locking import run_lock
import checkpointflow.manifest as manifest
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.runner import cancel_run, run_workflow


class ManifestTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local/test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.db = self.root / "journal.sqlite"
        self.work = self.root / "work"
        self.work.mkdir()
        (self.work / "input.bin").write_bytes(b"before")
        self.expected = {"bytes": 6, "sha256": sha256(b"before").hexdigest()}

    def start(self, *, declared=True, overwrite=False, twice=False):
        params = {"path": "input.bin"}
        if declared:
            params["expected"] = self.expected
        if overwrite:
            params["superseded_by"] = "writer"
        tasks = [{"id": "reader", "op": "hash_file", "params": params}]
        needs = ["reader"]
        if twice:
            tasks.append({"id": "reader2", "op": "hash_file", "needs": ["reader"],
                          "params": {"path": "input.bin"}})
            needs.append("reader2")
        tasks.extend([
            {"id": "writer", "op": "write_json", "needs": needs,
             "params": {"path": "input.bin" if overwrite else "output.json", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["writer"]},
            {"id": "unread", "op": "hash_file", "needs": ["gate"],
             "params": {"path": "unread.bin", "expected": self.expected}},
            {"id": "report", "op": "collect", "needs": ["gate", "reader"],
             "params": {"path": "report.json"}},
        ])
        self.assertEqual(run_workflow(parse_workflow({"name": "manifest", "tasks": tasks}),
                                     self.db, self.work, "source")["status"], "failed")

    def report(self, **kwargs):
        return manifest.build_manifest(self.db, "source", **kwargs)

    def update_result(self, value):
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE tasks SET result_json=? WHERE task_id='reader'", (value,))
            db.commit()

    def test_offline_root_and_running_lock_do_not_affect_inventory_or_saved_bytes(self):
        self.start()
        report, raw = self.report(), self.db.read_bytes()
        offline = self.root / "offline"
        self.assertTrue(self.work.resolve().is_relative_to(self.root))
        self.assertTrue(offline.absolute().is_relative_to(self.root))
        self.work.rename(offline)
        resolve, opened, stat = Path.resolve, Path.open, Path.stat
        def guard(function):
            def invoke(path, *args, **kwargs):
                if path == self.work or path.is_relative_to(self.work):
                    raise AssertionError("work directory accessed")
                return function(path, *args, **kwargs)
            return invoke
        with run_lock(self.db, "source"), mock.patch.object(Path, "resolve", guard(resolve)), \
                mock.patch.object(Path, "open", guard(opened)), mock.patch.object(Path, "stat", guard(stat)):
            self.assertEqual(self.report(), report)
        self.assertEqual(self.db.read_bytes(), raw)
        self.assertFalse(report["scope"]["files_checked"])
        self.assertFalse(report["scope"]["self_contained_backup"])
        self.assertEqual([e["path"] for e in report["files"]], ["input.bin", "output.json"])

    def test_same_fingerprint_is_deduplicated_and_different_versions_are_retained(self):
        self.start(overwrite=True, twice=True)
        report = self.report()
        self.assertEqual(report["summary"]["files"], 1)
        self.assertEqual(report["summary"]["recorded_references"], 3)
        self.assertEqual(report["summary"]["multiple_version_paths"], 1)
        entry = report["files"][0]
        self.assertTrue(entry["multiple_versions"])
        versions = entry["versions"]
        self.assertEqual(len(versions), 2)
        old = next(v for v in versions if v["fingerprint"] == self.expected)
        self.assertEqual([r["task_id"] for r in old["references"]], ["reader", "reader2"])
        self.assertEqual(report["supersessions"], [{"task_id": "reader", "producer_task_id": "writer",
            "producer_selected": True, "producer_status": "succeeded", "status": "declared_unverified"}])

    def test_unobserved_inputs_and_outputs_are_not_added_as_successful_files(self):
        self.start()
        report = self.report()
        self.assertEqual(report["unobserved_inputs"], [{"task_id": "unread", "op": "hash_file",
            "attempts": 0, "declared_path": "unread.bin", "task_status": "pending", "declared_expected": self.expected}])
        self.assertEqual(report["unobserved_outputs"][0]["task_id"], "report")
        self.assertEqual(report["unobserved_outputs"][0]["task_status"], "pending")
        self.assertNotIn("unread.bin", [f["path"] for f in report["files"]])

    def test_selection_is_sorted_and_does_not_implicitly_include_a_producer(self):
        self.start(overwrite=True)
        report = self.report(task_ids=("unread", "reader"))
        self.assertEqual(report["selection"]["task_ids"], ["reader", "unread"])
        self.assertFalse(report["selection"]["complete_file_tasks"])
        self.assertFalse(report["supersessions"][0]["producer_selected"])
        self.assertEqual(report["files"][0]["versions"][0]["fingerprint"], self.expected)
        self.assertEqual(report["summary"]["excluded_file_tasks"], 2)

    def test_unselected_results_errors_and_events_do_not_cross_into_python(self):
        self.start()
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE tasks SET result_json=? WHERE task_id='writer'", ('not JSON' * 10000,))
            db.execute("UPDATE tasks SET error=?", ('private fixture error',))
            db.execute("UPDATE events SET payload_json='not JSON'")
            db.commit()
        original = Journal
        class RestrictedJournal(original):
            def __init__(inner, *args, **kwargs):
                super().__init__(*args, **kwargs)
                def authorize(action, table, column, *rest):
                    if action == sqlite3.SQLITE_READ and (table == 'events' or column == 'error'):
                        return sqlite3.SQLITE_DENY
                    return sqlite3.SQLITE_OK
                inner._db().set_authorizer(authorize)
        with mock.patch.object(manifest, "Journal", RestrictedJournal):
            report = self.report(task_ids=("reader",))
        self.assertNotIn("private", json.dumps(report))
        self.assertEqual(report["files"][0]["versions"][0]["fingerprint"], self.expected)
        with self.assertRaises(JournalError):
            self.report()

    def test_result_budget_counts_utf8_bytes_and_does_not_return_arbitrary_fields(self):
        self.start()
        value = {"path": "input.bin", **self.expected, "extra": ""}
        raw = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        value["extra"] = "x" * (16384 - len(raw.encode("utf-8")))
        self.update_result(json.dumps(value, ensure_ascii=False, separators=(",", ":")))
        self.assertNotIn("extra", json.dumps(self.report(task_ids=("reader",))))
        value["extra"] = "中" * 6000
        self.update_result(json.dumps(value, ensure_ascii=False))
        with self.assertRaisesRegex(JournalError, "16384"):
            self.report(task_ids=("reader",))

    def test_corrupt_selected_metadata_is_rejected_without_partial_inventory(self):
        self.start()
        malformed = [None, b"blob", "not JSON", '{"path":"input.bin","path":"other"}',
                     json.dumps({"path": "input.bin", **self.expected, "bytes": True}),
                     json.dumps({"path": "../escape", **self.expected}),
                     json.dumps({"path": "/absolute", **self.expected}),
                     json.dumps({"path": ".", **self.expected}),
                     json.dumps({"path": "a//b", **self.expected}),
                     json.dumps({"path": "a\0b", **self.expected}),
                     json.dumps({"path": "input.bin", **self.expected, "sha256": "A" * 64})]
        for raw in malformed:
            with self.subTest(raw=repr(raw)[:65]):
                self.update_result(raw)
                with self.assertRaises((WorkflowError, JournalError)):
                    self.report(task_ids=("reader",))

    def test_historical_input_must_agree_with_its_declared_fingerprint(self):
        self.start()
        self.update_result(json.dumps({"path": "input.bin", "bytes": 1, "sha256": sha256(b"x").hexdigest()}))
        with self.assertRaisesRegex(WorkflowError, "declared expected"):
            self.report()

    def test_historical_labels_are_preserved_without_resolving_aliases_on_this_host(self):
        self.start()
        with closing(sqlite3.connect(self.db)) as db:
            snapshot = json.loads(db.execute("SELECT workflow_json FROM runs").fetchone()[0])
            snapshot["workdir"] = "Z:/foreign/work" if not Path("C:/").is_absolute() else "/foreign/work"
            db.execute("UPDATE runs SET workflow_json=?", (json.dumps(snapshot),))
            db.commit()
        self.update_result(json.dumps({"path": "literal\\name.bin", **self.expected}))
        report = self.report(task_ids=("reader",))
        self.assertEqual(report["run"]["workdir"], snapshot["workdir"])
        self.assertEqual(report["files"][0]["path"], "literal\\name.bin")
        self.assertEqual(report["files"][0]["versions"][0]["references"][0]["declared_path"], "input.bin")

    def test_snapshot_includes_definition_counts_and_selected_results_before_wal_commit(self):
        self.start(declared=False)
        before = self.report(task_ids=("reader",))
        original, committed, errors = Journal, [], []
        def mutate(sql):
            if "CASE WHEN typeof(result_json)" in sql and not committed:
                committed.append(True)
                try:
                    with closing(sqlite3.connect(self.db)) as db:
                        snapshot = json.loads(db.execute("SELECT workflow_json FROM runs").fetchone()[0])
                        snapshot["workdir"] = "/new-host/work"
                        db.execute("UPDATE runs SET workflow_json=?", (json.dumps(snapshot),))
                        db.execute("UPDATE tasks SET attempts=2,result_json=? WHERE task_id='reader'",
                                   (json.dumps({"path":"input.bin","bytes":3,"sha256":sha256(b'new').hexdigest()}),))
                        db.commit()
                except BaseException as exc:
                    errors.append(exc)
        class TracedJournal(original):
            def __init__(inner, *args, **kwargs):
                super().__init__(*args, **kwargs)
                inner._db().set_trace_callback(mutate)
        with mock.patch.object(manifest, "Journal", TracedJournal):
            self.assertEqual(self.report(task_ids=("reader",)), before)
        self.assertEqual(committed, [True])
        self.assertEqual(errors, [])
        after = self.report(task_ids=("reader",))
        self.assertEqual(after["run"]["workdir"], "/new-host/work")
        self.assertEqual(after["files"][0]["versions"][0]["fingerprint"]["bytes"], 3)
        self.assertEqual(after["files"][0]["versions"][0]["references"][0]["attempts"], 2)

    def test_real_v1_v2_journals_are_unchanged(self):
        self.start()
        expected = self.report()
        for version in (1, 2):
            legacy = self.root / f"v{version}.sqlite"
            with closing(sqlite3.connect(self.db)) as src, closing(sqlite3.connect(legacy)) as dst:
                for statement in _SCHEMA:
                    dst.execute(statement)
                if version == 2:
                    dst.execute(_ADD_RETRY_DEADLINE)
                dst.executemany("INSERT INTO runs VALUES (?,?,?,?)", src.execute("SELECT id,workflow_digest,workflow_json,status FROM runs"))
                cols = "run_id,task_id,position,status,attempts,result_json,error" + (",retry_not_before" if version == 2 else "")
                dst.executemany("INSERT INTO tasks VALUES (" + ",".join("?" for _ in cols.split(",")) + ")", src.execute("SELECT " + cols + " FROM tasks"))
                dst.executemany("INSERT INTO events VALUES (?,?,?,?,?,?)", src.execute("SELECT seq,run_id,kind,task_id,payload_json,created_at FROM events"))
                dst.execute(f"PRAGMA user_version={version}")
                dst.commit()
            raw = legacy.read_bytes()
            self.assertEqual(manifest.build_manifest(legacy, "source"), expected)
            self.assertEqual(legacy.read_bytes(), raw)
            with closing(sqlite3.connect(legacy)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], version)

    def test_caller_transaction_and_interrupt_are_preserved(self):
        self.start()
        with Journal(self.db) as journal:
            connection = journal._db()
            connection.execute("BEGIN")
            connection.execute("UPDATE tasks SET attempts=2 WHERE task_id='reader'")
            with self.assertRaisesRegex(JournalError, "active transaction"):
                manifest._capture(journal, "source", None)
            self.assertTrue(connection.in_transaction)
            connection.rollback()
            with mock.patch.object(manifest, "_stored_definition", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    manifest._capture(journal, "source", None)
            self.assertFalse(connection.in_transaction)
            self.assertEqual(manifest._capture(journal, "source", None), self.report())

    def test_invalid_selection_and_missing_database_do_not_create_paths(self):
        missing = self.root / "missing/journal.sqlite"
        for choice in ((), [], "reader", ("reader", "reader"), (True,), ("",), ("a\0b",), tuple(str(n) for n in range(1001))):
            with self.subTest(choice=repr(choice)[:50]):
                with self.assertRaises(WorkflowError):
                    manifest.build_manifest(missing, "source", task_ids=choice)
        with self.assertRaises(WorkflowError):
            manifest.build_manifest(missing, "source")
        self.assertFalse(missing.parent.exists())
        self.start()
        for choice in (("absent",), ("gate",)):
            with self.assertRaises(WorkflowError):
                self.report(task_ids=choice)

    def test_more_than_a_thousand_file_tasks_requires_an_explicit_subset(self):
        workflow = parse_workflow({"name":"large", "tasks":[
            {"id": f"t{n}", "op":"hash_file", "params":{"path":"input.bin"}} for n in range(1001)]})
        from checkpointflow.model import canonical_json, workflow_digest
        with Journal(self.db) as journal:
            journal.initialize_run("source", workflow_digest(workflow),
                json.dumps({"workflow":json.loads(canonical_json(workflow)),"workdir":str(self.work)}),
                tuple(t.id for t in workflow.tasks))
        with self.assertRaisesRegex(WorkflowError, "more than 1000"):
            self.report()
        report = self.report(task_ids=("t1",))
        self.assertEqual(report["summary"]["selected_tasks"], 1)
        self.assertEqual(report["summary"]["excluded_file_tasks"], 1000)
        self.assertEqual(report["unobserved_inputs"][0]["task_id"], "t1")

    def test_reused_checkpoints_keep_counts_without_claiming_local_execution(self):
        self.start()
        cancel_run(self.db, "source")
        (self.work / "unread.bin").write_bytes(b"before")  # Satisfy the declared unobserved input for real fork admission.
        candidate = self.root / "candidate"
        shutil.copytree(self.work, candidate)
        before = self.report()
        fork_mapped_run(self.db, "source", "child", candidate)
        child = manifest.build_manifest(self.db, "child")
        self.assertEqual(child["files"], before["files"])
        self.assertEqual(child["run"]["workdir"], str(candidate))
        with Journal(self.db, read_only=True) as journal:
            self.assertNotIn('task_started', [e['kind'] for e in journal.events('child')])

    def test_corrupt_task_set_or_unfinished_success_dependencies_are_rejected(self):
        self.start()
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE tasks SET status='pending' WHERE task_id='reader'")
            db.commit()
        with self.assertRaisesRegex(WorkflowError, "unfinished dependencies"):
            self.report()
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("DELETE FROM tasks WHERE task_id='reader'")
            db.commit()
        with self.assertRaisesRegex(WorkflowError, "do not match"):
            self.report()

    def test_zero_file_evidence_is_not_a_self_contained_backup_claim(self):
        workflow = parse_workflow({"name":"zero", "tasks":[{"id":"gate", "op":"fail_once"}]})
        run_workflow(workflow, self.db, self.work, "source")
        report = self.report()
        self.assertEqual(report["files"], [])
        self.assertEqual(report["summary"]["selected_tasks"], 0)
        self.assertTrue(report["selection"]["complete_file_tasks"])
        self.assertFalse(report["scope"]["self_contained_backup"])

    def test_utf16_storage_guard_and_utf8_acceptance_budget_are_distinct(self):
        self.start()
        expected = self.report(task_ids=("reader",))
        with closing(sqlite3.connect(self.db)) as source:
            dump = "\n".join(source.iterdump())
        for encoding in ("UTF-16le", "UTF-16be"):
            with self.subTest(encoding=encoding):
                path = self.root / (encoding + ".sqlite")
                with closing(sqlite3.connect(path)) as db:
                    db.execute("PRAGMA encoding='" + encoding + "'")
                    db.executescript(dump)
                    db.execute("PRAGMA user_version=3")
                    value = {"path":"input.bin", **self.expected, "padding":""}
                    empty = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
                    value["padding"] = "x" * (16384 - len(empty.encode("utf-8")))
                    raw = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
                    self.assertEqual(len(raw.encode("utf-8")), 16384)
                    db.execute("UPDATE tasks SET result_json=? WHERE task_id='reader'", (raw,))
                    db.commit()
                    self.assertEqual(db.execute("SELECT length(CAST(result_json AS BLOB)) FROM tasks WHERE task_id='reader'").fetchone()[0], 32768)
                before = path.read_bytes()
                self.assertEqual(manifest.build_manifest(path,"source",task_ids=("reader",)), expected)
                self.assertEqual(path.read_bytes(), before)
                value["padding"] = "中" * 6000
                raw = json.dumps(value,ensure_ascii=False,separators=(",", ":"))
                with closing(sqlite3.connect(path)) as db:
                    db.execute("UPDATE tasks SET result_json=? WHERE task_id='reader'", (raw,))
                    db.commit()
                    self.assertLess(db.execute("SELECT length(CAST(result_json AS BLOB)) FROM tasks WHERE task_id='reader'").fetchone()[0],32768)
                before = path.read_bytes()
                with self.assertRaisesRegex(JournalError,"16384 UTF-8"):
                    manifest.build_manifest(path,"source",task_ids=("reader",))
                self.assertEqual(path.read_bytes(), before)
