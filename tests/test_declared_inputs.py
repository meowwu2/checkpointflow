"""Pinned input assertions distinguish declared baselines from successful reads."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.exporting import export_run
from checkpointflow.fingerprints import expected_fingerprint
from checkpointflow.forking import ForkPreflightError, fork_cancelled_run
from checkpointflow.integrity import preflight_run
from checkpointflow.journal import Journal, _SCHEMA, _ADD_RETRY_DEADLINE
from checkpointflow.locking import run_lock
from checkpointflow.model import Task, WorkflowError, canonical_json, parse_workflow, workflow_digest
from checkpointflow.operations import execute_operation
from checkpointflow.runner import ResumePreflightError, cancel_run, resume_run, run_workflow


class DeclaredInputTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name).resolve()
        self.work = self.directory / "work"
        self.work.mkdir()
        self.database = self.directory / "journal.sqlite"
        self.source = self.work / "input.bin"
        self.source.write_bytes(b"before")
        self.expected = {"bytes": 6, "sha256": sha256(b"before").hexdigest()}

    def reader(self, needs=(), **params):
        return {"id": "reader", "op": "hash_file", "needs": list(needs),
                "params": {"path": "input.bin", "expected": self.expected, **params}}

    def workflow(self, tasks):
        return parse_workflow({"name": "declared-input", "tasks": tasks})

    def pending_run(self):
        workflow = self.workflow([{"id": "gate", "op": "fail_once"}, self.reader(("gate",))])
        result = run_workflow(workflow, self.database, self.work, "source")
        self.assertEqual(result["tasks"]["reader"]["attempts"], 0)
        return result

    def test_legacy_canonical_json_and_new_expectation_identity(self):
        raw = {"name": "legacy", "tasks": [{"id": "reader", "op": "hash_file", "params": {"path": "input.bin"}}]}
        golden = '{"name":"legacy","tasks":[{"id":"reader","needs":[],"op":"hash_file","params":{"path":"input.bin"}}],"version":1}'
        self.assertEqual(canonical_json(parse_workflow(raw)), golden)
        self.assertEqual(workflow_digest(parse_workflow(raw)), sha256(golden.encode()).hexdigest())
        raw["tasks"][0]["params"]["expected"] = self.expected
        pinned = parse_workflow(raw)
        self.assertNotEqual(workflow_digest(pinned), sha256(golden.encode()).hexdigest())
        raw["tasks"][0]["params"]["expected"] = dict(reversed(list(self.expected.items())))
        self.assertEqual(workflow_digest(pinned), workflow_digest(parse_workflow(raw)))
        self.assertEqual(canonical_json(pinned), canonical_json(parse_workflow(json.loads(canonical_json(pinned)))))

    def test_invalid_expectations_fail_before_state_or_file_reads(self):
        invalid = [None, [], {}, {"bytes": 6}, {**self.expected, "extra": 1},
                   {**self.expected, "bytes": True}, {**self.expected, "bytes": -1},
                   {**self.expected, "bytes": 6.0}, {**self.expected, "sha256": "A" * 64},
                   {**self.expected, "sha256": "g" * 64}, {**self.expected, "sha256": "ab"}]
        for value in invalid:
            with self.subTest(value=value):
                workflow = self.workflow([self.reader(expected=value)])
                with mock.patch.object(Path, "open", side_effect=AssertionError("invalid declaration read file")):
                    with self.assertRaises(WorkflowError):
                        run_workflow(workflow, self.database, self.work, "invalid")
                self.assertFalse(self.database.exists())
        empty = {"bytes": 0, "sha256": sha256(b"").hexdigest()}
        self.assertEqual(expected_fingerprint(empty), empty)

    def test_runtime_mismatch_is_hard_failure_then_restoration_preserves_prefix(self):
        for jobs in (1, 2):
            database = self.directory / f"jobs-{jobs}.sqlite"
            root = self.work / f"jobs-{jobs}"
            root.mkdir()
            source = root / "input.bin"
            source.write_bytes(b"after!")
            read = self.reader(("prepare",))
            read["retry"] = {"max_attempts": 3}
            workflow = self.workflow([
                {"id": "prepare", "op": "write_json", "params": {"path": "prefix.json", "data": 42}},
                read, {"id": "report", "op": "collect", "needs": ["reader"], "params": {"path": "report.json"}},
            ])
            failed = run_workflow(workflow, database, root, "source", jobs=jobs)
            self.assertEqual((failed["status"], failed["tasks"]["reader"]["attempts"]), ("failed", 1))
            self.assertIsNone(failed["tasks"]["reader"]["result"])
            self.assertIn("differs from expected", failed["tasks"]["reader"]["error"])
            self.assertEqual(failed["tasks"]["report"]["attempts"], 0)
            self.assertFalse((root / "report.json").exists())
            prefix = root / "prefix.json"
            metadata = prefix.read_bytes(), prefix.stat().st_mtime_ns
            source.write_bytes(b"before")
            success = resume_run(database, "source", jobs=jobs)
            self.assertEqual(success["status"], "succeeded")
            self.assertEqual(success["tasks"]["reader"]["attempts"], 2)
            self.assertEqual(success["tasks"]["prepare"]["attempts"], 1)
            self.assertEqual(success["tasks"]["reader"]["result"], {"path": "input.bin", **self.expected})
            self.assertEqual((prefix.read_bytes(), prefix.stat().st_mtime_ns), metadata)
            report = preflight_run(database, "source")
            self.assertTrue(report["ok"])
            self.assertEqual(report["declared_inputs"], [])
            self.assertEqual(report["inputs"][0]["declared_expected"], self.expected)

    def test_empty_file_and_nonregular_input_do_not_record_false_success(self):
        self.source.write_bytes(b"")
        expectation = {"bytes": 0, "sha256": sha256(b"").hexdigest()}
        task = Task("reader", "hash_file", params={"path": "input.bin", "expected": expectation})
        self.assertEqual(execute_operation(task, self.work, 1, {}), {"path": "input.bin", **expectation})
        self.source.unlink()
        self.source.mkdir()
        with mock.patch.object(Path, "open", side_effect=AssertionError("directory opened")):
            with self.assertRaisesRegex(WorkflowError, "regular file"):
                execute_operation(task, self.work, 1, {})

    def test_observable_growth_during_bounded_read_is_rejected(self):
        content = b"a" * (1024 * 1024 + 3)
        self.source.write_bytes(content)
        task = Task("reader", "hash_file", params={"path": "input.bin",
                    "expected": {"bytes": len(content), "sha256": sha256(content).hexdigest()}})
        stream = self.source.open("rb")
        sizes = []
        source = self.source
        class GrowingReader:
            def __enter__(self):
                return self
            def __exit__(self, *unused):
                stream.close()
            def fileno(self):
                return stream.fileno()
            def read(self, size):
                sizes.append(size)
                chunk = stream.read(size)
                if len(sizes) == 1:
                    with open(source, "ab") as writer:
                        writer.write(b"!")
                return chunk
        with mock.patch.object(Path, "open", return_value=GrowingReader()):
            with self.assertRaisesRegex(OSError, "changed"):
                execute_operation(task, self.work, 1, {})
        self.assertTrue(sizes)
        self.assertLessEqual(max(sizes), 1024 * 1024)

    def test_pending_declaration_is_checked_but_not_claimed_as_successful_read(self):
        self.pending_run()
        before = export_run(self.database, "source")
        metadata = self.source.read_bytes(), self.source.stat().st_mtime_ns
        with run_lock(self.database, "source"):
            report = preflight_run(self.database, "source")
        entry = report["declared_inputs"][0]
        self.assertTrue(report["ok"])
        self.assertEqual((entry["source"], entry["task_status"], entry["status"]), ("definition", "pending", "ok"))
        self.assertIsNone(entry["path"])
        self.assertEqual(entry["resolved_path"], "input.bin")
        self.assertEqual(entry["observed"], self.expected)
        self.assertEqual(report["inputs"], [])
        self.assertEqual(report["summary"]["unobserved_inputs"], 1)
        self.assertEqual(report["summary"]["declared_inputs"], 1)
        self.assertEqual(export_run(self.database, "source"), before)
        self.assertEqual((self.source.read_bytes(), self.source.stat().st_mtime_ns), metadata)

    def test_declared_drift_refuses_guarded_resume_without_spending_attempts(self):
        self.pending_run()
        self.source.write_bytes(b"after!")
        before = export_run(self.database, "source")
        with self.assertRaises(ResumePreflightError) as caught:
            resume_run(self.database, "source", preflight=True)
        self.assertEqual(caught.exception.report["declared_inputs"][0]["status"], "modified")
        self.assertEqual(export_run(self.database, "source"), before)
        self.source.write_bytes(b"before")
        succeeded = resume_run(self.database, "source", preflight=True, jobs=2)
        self.assertEqual(succeeded["status"], "succeeded")
        self.assertEqual(succeeded["tasks"]["reader"]["attempts"], 1)
        self.assertEqual(succeeded["tasks"]["gate"]["attempts"], 2)

    def test_success_result_must_agree_with_declaration_before_file_probe(self):
        run_workflow(self.workflow([self.reader()]), self.database, self.work, "source")
        wrong = {"path": "input.bin", "bytes": 6, "sha256": sha256(b"after!").hexdigest()}
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE tasks SET result_json=?", (json.dumps(wrong),))
            db.commit()
        with mock.patch("checkpointflow.integrity._observe", side_effect=AssertionError("invalid metadata probed")):
            report = preflight_run(self.database, "source")
        self.assertFalse(report["ok"])
        self.assertEqual(report["inputs"][0]["status"], "invalid")
        self.assertEqual(report["inputs"][0]["declared_expected"], self.expected)

    def test_baseline_does_not_erase_historical_retarget_or_claim_pre_read_path_identity(self):
        replacement = self.work / "replacement.bin"
        replacement.write_bytes(b"before")
        self.pending_run()
        with mock.patch("checkpointflow.integrity.safe_path", return_value=replacement):
            pending = preflight_run(self.database, "source")
        self.assertTrue(pending["ok"])
        self.assertEqual(pending["declared_inputs"][0]["resolved_path"], "replacement.bin")
        resume_run(self.database, "source")
        with mock.patch("checkpointflow.integrity.safe_path", return_value=replacement),                 mock.patch("checkpointflow.integrity._observe", side_effect=AssertionError("retarget opened")):
            completed = preflight_run(self.database, "source")
        self.assertEqual(completed["inputs"][0]["status"], "retargeted")

    def test_ordered_overwrite_remains_conservatively_reported(self):
        workflow = self.workflow([self.reader(),
            {"id": "overwrite", "op": "write_json", "needs": ["reader"], "params": {"path": "input.bin", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["overwrite"]}])
        run_workflow(workflow, self.database, self.work, "source")
        report = preflight_run(self.database, "source")
        self.assertFalse(report["ok"])
        self.assertEqual(report["inputs"][0]["status"], "modified")
        self.assertEqual(report["artifacts"][0]["status"], "ok")

    def test_fork_checks_pending_declaration_and_keeps_source_terminal(self):
        self.pending_run()
        cancel_run(self.database, "source")
        self.source.write_bytes(b"after!")
        before = export_run(self.database, "source")
        with self.assertRaises(ForkPreflightError):
            fork_cancelled_run(self.database, "source", "child")
        self.assertEqual(export_run(self.database, "source"), before)
        with Journal(self.database, read_only=True) as journal:
            self.assertEqual([r["id"] for r in journal.list_runs()], ["source"])
        self.source.write_bytes(b"before")
        fork_cancelled_run(self.database, "source", "child")
        self.assertEqual(resume_run(self.database, "child")["status"], "succeeded")
        self.assertEqual(export_run(self.database, "source"), before)

    def test_cancellation_during_declared_probe_keeps_control_priority(self):
        self.pending_run()
        self.source.write_bytes(b"after!")
        from checkpointflow.fingerprints import observe_file
        def cancel_and_observe(target):
            cancel_run(self.database, "source")
            return observe_file(target)
        with mock.patch("checkpointflow.integrity._observe", side_effect=cancel_and_observe):
            result = resume_run(self.database, "source", preflight=True)
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(result["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(result["tasks"]["reader"]["attempts"], 0)

    def test_real_v1_v2_refusal_preserves_version_and_bytes_until_admission(self):
        self.pending_run()
        for version in (1, 2):
            legacy = self.directory / f"version-{version}.sqlite"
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
            self.source.write_bytes(b"after!")
            original = legacy.read_bytes()
            with self.assertRaises(ResumePreflightError):
                resume_run(legacy, "source", preflight=True)
            self.assertEqual(legacy.read_bytes(), original)
            with closing(sqlite3.connect(legacy)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], version)
            self.source.write_bytes(b"before")
            result = resume_run(legacy, "source", preflight=True)
            self.assertEqual(result["status"], "succeeded")
            self.assertEqual(result["tasks"]["gate"]["attempts"], 2)
            self.assertEqual(result["tasks"]["reader"]["attempts"], 1)
