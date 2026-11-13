"""Explicit successor evidence can replace a preflight conclusion, never history."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.baseline import capture_inputs
from checkpointflow.exporting import export_run
from checkpointflow.forking import fork_cancelled_run
from checkpointflow.integrity import check_run, preflight_run
from checkpointflow.journal import Journal, _SCHEMA, _ADD_RETRY_DEADLINE
from checkpointflow.model import WorkflowError, canonical_json, parse_workflow, workflow_digest
from checkpointflow.operations import safe_path
from checkpointflow.planner import plan
from checkpointflow.runner import ResumePreflightError, cancel_run, resume_run, run_workflow


class SupersessionTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name).resolve()
        self.work = self.directory / "work"
        self.work.mkdir()
        self.source = self.work / "input.bin"
        self.source.write_bytes(b"before")
        self.database = self.directory / "journal.sqlite"
        self.expected = {"bytes": 6, "sha256": sha256(b"before").hexdigest()}

    def definition(self, *, declared=True, reader_path="input.bin", writer_path="input.bin"):
        params = {"path": reader_path, "expected": self.expected}
        if declared:
            params["superseded_by"] = "writer"
        return {"name": "supersession", "tasks": [
            {"id": "reader", "op": "hash_file", "params": params},
            {"id": "middle", "op": "write_json", "needs": ["reader"],
             "params": {"path": "middle.json", "data": 42}},
            {"id": "writer", "op": "write_json", "needs": ["middle"],
             "params": {"path": writer_path, "data": {"value": "normalized"}}},
            {"id": "gate", "op": "fail_once", "needs": ["writer"]},
            {"id": "report", "op": "collect", "needs": ["gate", "reader", "writer"],
             "params": {"path": "report.json"}},
        ]}

    def start(self, **options):
        workflow = parse_workflow(self.definition(**options))
        result = run_workflow(workflow, self.database, self.work, "source")
        self.assertEqual(result["status"], "failed")
        return result

    def input_entry(self, report):
        return next(entry for entry in report["inputs"] if entry["task_id"] == "reader")

    def test_invalid_references_types_and_dependency_order_fail_before_state(self):
        cases = []
        for target in (None, True, [], "missing", "reader", "gate"):
            data = self.definition()
            data["tasks"][0]["params"]["superseded_by"] = target
            cases.append(data)
        data = self.definition()
        data["tasks"][2]["needs"] = []
        cases.append(data)
        data = self.definition()
        data["tasks"][1]["params"]["superseded_by"] = "writer"
        cases.append(data)
        for data in cases:
            with self.subTest(data=data):
                with mock.patch.object(Path, "open", side_effect=AssertionError("invalid relation opened content")):
                    with self.assertRaises(WorkflowError):
                        run_workflow(parse_workflow(data), self.database, self.work, "invalid")
                self.assertFalse(self.database.exists())

    def test_wrong_paths_fail_plan_execution_and_baseline_before_observation(self):
        workflow = parse_workflow(self.definition(writer_path="other.bin"))
        self.assertEqual(len(plan(workflow)), 5)  # Dependency-only planning stays filesystem-free.
        with self.assertRaisesRegex(WorkflowError, "same input path"):
            run_workflow(workflow, self.database, self.work, "invalid")
        with mock.patch("checkpointflow.baseline.observe_file", side_effect=AssertionError("invalid paths captured")):
            with self.assertRaisesRegex(WorkflowError, "same input path"):
                capture_inputs(workflow, self.work, ("reader",))
        self.assertFalse(self.database.exists())

    def test_opt_in_identity_is_stable_and_legacy_overwrite_stays_conservative(self):
        legacy = parse_workflow(self.definition(declared=False))
        declared = parse_workflow(self.definition())
        self.assertNotEqual(workflow_digest(legacy), workflow_digest(declared))
        self.assertEqual(canonical_json(declared), canonical_json(parse_workflow(json.loads(canonical_json(declared)))))
        self.start(declared=False)
        report = preflight_run(self.database, "source")
        self.assertFalse(report["ok"])
        self.assertEqual(self.input_entry(report)["status"], "modified")
        self.assertNotIn("supersession", self.input_entry(report))
        self.assertNotIn("superseded", report["summary"])

    def test_transitive_successor_allows_guarded_resume_in_serial_and_parallel(self):
        for jobs in (1, 2):
            root = self.work / f"jobs-{jobs}"
            root.mkdir()
            source = root / "input.bin"
            source.write_bytes(b"before")
            database = self.directory / f"jobs-{jobs}.sqlite"
            workflow = parse_workflow(self.definition())
            failed = run_workflow(workflow, database, root, "source", jobs=jobs)
            before = export_run(database, "source")
            metadata = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in root.iterdir()}
            report = preflight_run(database, "source")
            entry = self.input_entry(report)
            self.assertTrue(report["ok"])
            self.assertEqual(entry["status"], "superseded")
            self.assertEqual(entry["expected"], self.expected)
            self.assertEqual(entry["declared_expected"], self.expected)
            self.assertEqual(entry["supersession"]["status"], "verified")
            self.assertEqual(entry["supersession"]["task_id"], "writer")
            self.assertEqual(entry["observed"], entry["supersession"]["expected"])
            self.assertEqual(report["summary"]["superseded"], 1)
            self.assertEqual(export_run(database, "source"), before)
            self.assertTrue(check_run(database, "source")["ok"])
            success = resume_run(database, "source", preflight=True, jobs=jobs)
            self.assertEqual(success["status"], "succeeded")
            self.assertEqual(success["tasks"]["reader"], failed["tasks"]["reader"])
            self.assertEqual(success["tasks"]["writer"], failed["tasks"]["writer"])
            self.assertEqual(success["tasks"]["gate"]["attempts"], 2)
            for name, data in metadata.items():
                p = root / name
                self.assertEqual((p.read_bytes(), p.stat().st_mtime_ns), data)

    def test_non_success_producer_cannot_replace_changed_input_even_with_saved_result(self):
        self.start()
        with closing(sqlite3.connect(self.database)) as db:
            for status in ("pending", "running", "failed"):
                db.execute("UPDATE tasks SET status=? WHERE task_id='writer'", (status,))
                db.commit()
                report = preflight_run(self.database, "source")
                self.assertFalse(report["ok"])
                entry = self.input_entry(report)
                self.assertEqual(entry["status"], "modified")
                self.assertEqual(entry["supersession"]["status"], "not_succeeded")
                self.assertEqual(report["summary"]["superseded"], 0)

    def test_pending_producer_still_allows_matching_original_evidence(self):
        data = self.definition()
        data["tasks"][1] = {"id": "middle", "op": "fail_once", "needs": ["reader"]}
        failed = run_workflow(parse_workflow(data), self.database, self.work, "source")
        self.assertEqual(failed["tasks"]["writer"]["attempts"], 0)
        report = preflight_run(self.database, "source")
        self.assertTrue(report["ok"])
        self.assertEqual(self.input_entry(report)["status"], "ok")
        self.assertEqual(self.input_entry(report)["supersession"]["status"], "not_succeeded")

    def test_unobserved_reader_does_not_gain_success_or_supersession_evidence(self):
        self.start()
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE tasks SET status='pending',attempts=0,result_json=NULL WHERE task_id='reader'")
            db.commit()
        report = preflight_run(self.database, "source")
        self.assertEqual(report["inputs"], [])
        self.assertEqual(report["summary"]["superseded"], 0)
        self.assertEqual(report["declared_inputs"][0]["status"], "modified")
        self.assertFalse(report["ok"])

    def test_different_historical_output_path_cannot_hide_a_matching_original(self):
        self.start()
        self.source.write_bytes(b"before")
        other = self.work / "other.bin"
        other.write_bytes(b"before")
        forged = {"path": "other.bin", **self.expected}
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE tasks SET result_json=? WHERE task_id='writer'", (json.dumps(forged),))
            db.commit()
        report = preflight_run(self.database, "source")
        self.assertFalse(report["ok"])
        entry = self.input_entry(report)
        self.assertEqual(entry["status"], "invalid")
        self.assertIn("historical path differs", entry["supersession"]["reason"])
        self.assertEqual(next(e for e in report["artifacts"] if e["task_id"] == "writer")["status"], "ok")

    def test_reader_or_producer_retarget_rejects_identical_replacement_bytes(self):
        for who in ("reader", "writer"):
            database = self.directory / f"{who}.sqlite"
            root = self.work / who
            root.mkdir()
            source = root / "input.bin"
            source.write_bytes(b"before")
            data = self.definition(reader_path="./input.bin" if who == "reader" else "input.bin",
                                   writer_path="./input.bin" if who == "writer" else "input.bin")
            run_workflow(parse_workflow(data), database, root, "source")
            replacement = root / "replacement.bin"
            replacement.write_bytes(source.read_bytes())
            def retarget(current_root, value):
                return replacement if value == "./input.bin" else safe_path(current_root, value)
            with mock.patch("checkpointflow.integrity.safe_path", side_effect=retarget):
                report = preflight_run(database, "source")
            self.assertFalse(report["ok"])
            entry = self.input_entry(report)
            self.assertNotEqual(entry["status"], "superseded")
            if who == "reader":
                self.assertEqual(entry["status"], "retargeted")
            else:
                self.assertIn("retargeted", entry["supersession"]["reason"])

    def test_malformed_success_metadata_or_zero_attempts_never_verify_replacement(self):
        self.start()
        original = export_run(self.database, "source")["tasks"]["writer"]["result"]
        with closing(sqlite3.connect(self.database)) as db:
            for result in (None, {**original, "bytes": True}, {**original, "sha256": "bad"}):
                db.execute("UPDATE tasks SET result_json=? WHERE task_id='writer'", (json.dumps(result),))
                db.commit()
                report = preflight_run(self.database, "source")
                self.assertFalse(report["ok"])
                self.assertEqual(self.input_entry(report)["supersession"]["status"], "unverified")
            db.execute("UPDATE tasks SET result_json=?,attempts=0 WHERE task_id='writer'", (json.dumps(original),))
            db.commit()
        report = preflight_run(self.database, "source")
        self.assertFalse(report["ok"])
        self.assertIn("successful attempts", self.input_entry(report)["supersession"]["reason"])

    def test_disagreeing_observations_do_not_pass_when_both_separately_match(self):
        failed = self.start()
        new = failed["tasks"]["writer"]["result"]
        producer_expected = {key: new[key] for key in ("bytes", "sha256")}
        # reader is checked before writer in this fixed definition; a concurrent
        # change can make both old standalone checks ok at different instants.
        values = [self.expected, producer_expected]
        from checkpointflow.fingerprints import observe_file
        def inconsistent(target):
            if target == self.source:
                return values.pop(0)
            return observe_file(target)
        with mock.patch("checkpointflow.integrity._observe", side_effect=inconsistent):
            report = preflight_run(self.database, "source")
        self.assertFalse(report["ok"])
        self.assertEqual(self.input_entry(report)["status"], "invalid")
        self.assertIn("observation differs", self.input_entry(report)["supersession"]["reason"])

    def test_tampered_missing_or_nonregular_current_file_stays_rejected(self):
        self.start()
        self.source.write_bytes(b"tamper")
        report = preflight_run(self.database, "source")
        self.assertFalse(report["ok"])
        self.assertNotEqual(self.input_entry(report)["status"], "superseded")
        self.source.unlink()
        self.assertEqual(self.input_entry(preflight_run(self.database, "source"))["status"], "missing")
        self.source.mkdir()
        original_open = Path.open
        def guard_open(path, *args, **kwargs):
            if path == self.source:
                raise AssertionError("directory opened")
            return original_open(path, *args, **kwargs)
        with mock.patch.object(Path, "open", autospec=True, side_effect=guard_open):
            self.assertEqual(self.input_entry(preflight_run(self.database, "source"))["status"], "not_file")

    def test_guarded_refusal_does_not_spend_budget_and_restored_output_resumes(self):
        failed = self.start()
        produced = self.source.read_bytes()
        self.source.write_bytes(b"tamper")
        before = export_run(self.database, "source")
        with self.assertRaises(ResumePreflightError):
            resume_run(self.database, "source", preflight=True)
        self.assertEqual(export_run(self.database, "source"), before)
        self.source.write_bytes(produced)
        success = resume_run(self.database, "source", preflight=True)
        self.assertEqual(success["tasks"]["reader"], failed["tasks"]["reader"])
        self.assertEqual(success["tasks"]["writer"], failed["tasks"]["writer"])
        self.assertEqual(success["tasks"]["gate"]["attempts"], 2)

    def test_cancelled_source_fork_reuses_original_results_and_supersession(self):
        failed = self.start()
        cancel_run(self.database, "source")
        before = export_run(self.database, "source")
        fork_cancelled_run(self.database, "source", "child")
        self.assertTrue(preflight_run(self.database, "child")["ok"])
        success = resume_run(self.database, "child", preflight=True, jobs=2)
        self.assertEqual(success["status"], "succeeded")
        self.assertEqual(success["tasks"]["reader"], failed["tasks"]["reader"])
        self.assertEqual(export_run(self.database, "source"), before)
        with Journal(self.database, read_only=True) as journal:
            self.assertFalse(any(e["kind"] == "task_started" and e["task_id"] == "reader" for e in journal.events("child")))

    def test_real_v1_v2_readonly_evidence_and_guarded_upgrade_preserve_prefix(self):
        failed = self.start()
        for version in (1, 2):
            legacy = self.directory / f"legacy-{version}.sqlite"
            with closing(sqlite3.connect(self.database)) as source, closing(sqlite3.connect(legacy)) as db:
                for statement in _SCHEMA:
                    db.execute(statement)
                if version == 2:
                    db.execute(_ADD_RETRY_DEADLINE)
                db.executemany("INSERT INTO runs VALUES (?,?,?,?)", source.execute("SELECT id,workflow_digest,workflow_json,status FROM runs"))
                columns = "run_id,task_id,position,status,attempts,result_json,error" + (",retry_not_before" if version == 2 else "")
                marks = ",".join("?" for _ in columns.split(","))
                db.executemany(f"INSERT INTO tasks VALUES ({marks})", source.execute("SELECT " + columns + " FROM tasks"))
                db.executemany("INSERT INTO events VALUES (?,?,?,?,?,?)", source.execute("SELECT seq,run_id,kind,task_id,payload_json,created_at FROM events"))
                db.execute(f"PRAGMA user_version={version}")
                db.commit()
            before = legacy.read_bytes()
            self.assertTrue(preflight_run(legacy, "source")["ok"])
            self.assertEqual(legacy.read_bytes(), before)
            with closing(sqlite3.connect(legacy)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], version)
            success = resume_run(legacy, "source", preflight=True, jobs=2)
            self.assertEqual(success["tasks"]["reader"], failed["tasks"]["reader"])
            self.assertEqual(success["tasks"]["writer"], failed["tasks"]["writer"])
            self.assertEqual(success["tasks"]["gate"]["attempts"], 2)

    def test_baseline_capture_preserves_explicit_relation_in_new_definition(self):
        original = parse_workflow(self.definition())
        captured = capture_inputs(original, self.work, ("reader",))
        self.assertEqual(captured.tasks[next(i for i,t in enumerate(captured.tasks) if t.id=='reader')].params['superseded_by'], 'writer')
        self.assertEqual(workflow_digest(captured), workflow_digest(original))
