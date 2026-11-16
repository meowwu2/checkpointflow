"""An explicit candidate root changes diagnostic IO, never a saved run."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.exporting import export_run
from checkpointflow.integrity import preflight_mapped_run, preflight_run
from checkpointflow.journal import Journal, _SCHEMA, _ADD_RETRY_DEADLINE
from checkpointflow.locking import run_lock
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.operations import safe_path
from checkpointflow.runner import ResumePreflightError, resume_run, run_workflow
from checkpointflow.snapshot import load_mapped_definition


class MappedPreflightTests(unittest.TestCase):
    def setUp(self):
        base=Path(__file__).resolve().parents[1]/".local/test-temp"
        base.mkdir(parents=True,exist_ok=True)
        temporary=tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory=Path(temporary.name).resolve()
        self.database=self.directory/"journal.sqlite"
        self.work=self.directory/"original"
        self.target=self.directory/"candidate"
        self.work.mkdir()
        (self.work/"input.bin").write_bytes(b"before")
        self.expected={"bytes":6,"sha256":sha256(b"before").hexdigest()}

    def definition(self):
        return {"name":"mapped-preview","tasks":[
            {"id":"reader","op":"hash_file","params":{"path":"input.bin","expected":self.expected}},
            {"id":"writer","op":"write_json","needs":["reader"],"params":{"path":"output.json","data":42}},
            {"id":"gate","op":"fail_once","needs":["writer"]},
            {"id":"report","op":"collect","needs":["gate","reader","writer"],"params":{"path":"report.json"}},
        ]}

    def start(self, definition=None):
        state=run_workflow(parse_workflow(definition or self.definition()),self.database,self.work,"source",jobs=2)
        self.assertEqual(state["status"],"failed")
        shutil.copytree(self.work,self.target)
        return state

    def metadata(self, root):
        return {p.relative_to(root).as_posix():(p.read_bytes(),p.stat().st_mtime_ns)
                for p in root.rglob("*") if p.is_file()}

    def offline(self):
        destination=self.directory/"offline-original"
        self.assertTrue(self.work.resolve().is_relative_to(self.directory))
        self.assertTrue(destination.absolute().is_relative_to(self.directory))
        self.work.rename(destination)  # Both paths are verified, newly created test fixtures.

    def raw(self):
        with Journal(self.database,read_only=True) as journal:
            run,states,events=journal.read_run_record("source")
            return {"run":run,"tasks":states,"events":events}

    def save_directory_label(self, label):
        record=self.raw()
        snapshot=json.loads(record["run"]["workflow_json"])
        snapshot["workdir"]=label
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE runs SET workflow_json=? WHERE id='source'",(json.dumps(snapshot),))
            db.commit()

    def test_unavailable_original_is_never_resolved_or_opened_and_query_ignores_run_lock(self):
        state=self.start()
        before=export_run(self.database,"source")
        metadata=self.metadata(self.target)
        self.offline()
        original_resolve=Path.resolve
        def resolve(path,*args,**kwargs):
            if path==self.work:
                raise AssertionError("saved root resolved")
            return original_resolve(path,*args,**kwargs)
        with run_lock(self.database,"source"),mock.patch.object(Path,"resolve",autospec=True,side_effect=resolve):
            report=preflight_mapped_run(self.database,"source",self.target)
        self.assertTrue(report["ok"])
        self.assertEqual(report["mapping"],{"mode":"preview","recorded_workdir":str(self.work),"target_workdir":str(self.target)})
        self.assertEqual(report["digest"],state["digest"])
        self.assertEqual(report["summary"]["checked"],2)
        self.assertEqual(export_run(self.database,"source"),before)
        self.assertEqual(self.metadata(self.target),metadata)
        self.assertFalse(self.work.exists())

    def test_explicit_original_root_only_adds_preview_metadata_to_old_json(self):
        self.start()
        normal=preflight_run(self.database,"source")
        self.assertNotIn("mapping",normal)
        mapped=preflight_mapped_run(self.database,"source",self.work)
        self.assertEqual(mapped.pop("mapping")["target_workdir"],str(self.work))
        self.assertEqual(mapped,normal)
        self.assertEqual(preflight_run(self.database,"source"),normal)

    def test_candidate_content_is_used_even_if_original_now_differs(self):
        self.start()
        (self.work/"input.bin").write_bytes(b"change")
        self.assertFalse(preflight_run(self.database,"source")["ok"])
        self.assertTrue(preflight_mapped_run(self.database,"source",self.target)["ok"])
        (self.target/"input.bin").write_bytes(b"drift!")
        before=self.raw(),self.metadata(self.target)
        report=preflight_mapped_run(self.database,"source",self.target)
        self.assertFalse(report["ok"])
        self.assertEqual(report["inputs"][0]["status"],"modified")
        self.assertEqual((self.raw(),self.metadata(self.target)),before)

    def test_missing_or_nonregular_target_is_not_treated_as_verified(self):
        self.start()
        source=self.target/"input.bin"
        source.unlink()
        self.assertEqual(preflight_mapped_run(self.database,"source",self.target)["inputs"][0]["status"],"missing")
        source.mkdir()
        original_open=Path.open
        def open_file(path,*args,**kwargs):
            if path==source:
                raise AssertionError("directory opened")
            return original_open(path,*args,**kwargs)
        with mock.patch.object(Path,"open",autospec=True,side_effect=open_file):
            report=preflight_mapped_run(self.database,"source",self.target)
        self.assertFalse(report["ok"])
        self.assertEqual(report["inputs"][0]["status"],"not_file")

    def test_foreign_absolute_labels_are_preserved_without_host_resolution(self):
        self.start()
        for label in ("/unavailable/remote/work", "Z:\\offline-machine\\work", "\\\\offline-machine\\share\\work"):
            with self.subTest(label=label):
                self.save_directory_label(label)  # Disclosed stored-label fixture, not a real machine move.
                before=self.raw()
                report=preflight_mapped_run(self.database,"source",self.target)
                self.assertTrue(report["ok"])
                self.assertEqual(report["mapping"]["recorded_workdir"],label)
                self.assertEqual(self.raw(),before)

    def test_relative_or_invalid_saved_labels_are_rejected_before_content_reads(self):
        self.start()
        for label in ("relative/work","Z:relative","",None,"/bad\0label"):
            self.save_directory_label(label)
            with self.subTest(label=label),mock.patch("checkpointflow.integrity._observe",side_effect=AssertionError("invalid label read")):
                with self.assertRaises(WorkflowError):
                    preflight_mapped_run(self.database,"source",self.target)

    def test_target_must_exist_be_a_directory_and_keep_journal_outside(self):
        self.start()
        for target in (None,True,1,b"path","","bad\0path",self.directory/"missing",self.target/"input.bin",self.directory):
            with self.subTest(target=target),mock.patch("checkpointflow.integrity._observe",side_effect=AssertionError("invalid target read")):
                with self.assertRaises(WorkflowError):
                    preflight_mapped_run(self.database,"source",target)
        self.assertFalse((self.directory/"missing").exists())
        with self.assertRaises(WorkflowError):
            preflight_mapped_run(self.directory/"missing-parent/log.sqlite","source",self.target)
        self.assertFalse((self.directory/"missing-parent").exists())

    def test_target_path_resolution_runtime_error_is_structured_with_cause(self):
        self.start()
        original=Path.resolve
        error=RuntimeError("injected target resolution loop")
        def resolve(path,*args,**kwargs):
            if path==self.target:
                raise error
            return original(path,*args,**kwargs)
        with mock.patch.object(Path,"resolve",autospec=True,side_effect=resolve):
            with self.assertRaisesRegex(WorkflowError,"mapped work directory") as caught:
                preflight_mapped_run(self.database,"source",self.target)
        self.assertIs(caught.exception.__cause__,error)

    def test_identical_bytes_at_retargeted_relative_path_remain_rejected(self):
        self.start()
        alternative=self.target/"other.bin"
        alternative.write_bytes(b"before")
        observed=[]
        from checkpointflow.fingerprints import observe_file
        def path(root,value):
            return alternative if value=="input.bin" else safe_path(root,value)
        def observe(target):
            observed.append(target)
            return observe_file(target)
        with mock.patch("checkpointflow.integrity.safe_path",side_effect=path),mock.patch("checkpointflow.integrity._observe",side_effect=observe):
            report=preflight_mapped_run(self.database,"source",self.target)
        self.assertFalse(report["ok"])
        self.assertEqual(report["inputs"][0]["status"],"retargeted")
        self.assertNotIn(alternative,observed)

    def test_declared_unobserved_input_is_checked_without_creating_read_history(self):
        data=self.definition()
        data["tasks"]=[{"id":"gate","op":"fail_once"},{"id":"reader","op":"hash_file","needs":["gate"],
                        "params":{"path":"input.bin","expected":self.expected}}]
        self.start(data)
        report=preflight_mapped_run(self.database,"source",self.target)
        self.assertTrue(report["ok"])
        self.assertEqual(report["inputs"],[])
        self.assertEqual(report["declared_inputs"][0]["source"],"definition")
        self.assertIsNone(report["declared_inputs"][0]["path"])
        self.assertEqual(report["unobserved_inputs"][0]["task_id"],"reader")
        (self.target/"input.bin").write_bytes(b"change")
        self.assertFalse(preflight_mapped_run(self.database,"source",self.target)["ok"])
        self.assertEqual(self.raw()["tasks"]["reader"]["attempts"],0)

    def test_zero_evidence_remains_explicit_and_does_not_authorize_resume(self):
        data={"name":"no-evidence","tasks":[{"id":"reader","op":"hash_file","params":{"path":"missing.bin"}}]}
        self.start(data)
        report=preflight_mapped_run(self.database,"source",self.target)
        self.assertTrue(report["ok"])
        self.assertEqual(report["summary"]["checked"],0)
        self.assertEqual(len(report["unobserved_inputs"]),1)
        self.assertFalse((self.target/"missing.bin").exists())

    def test_existing_explicit_supersession_is_verified_in_target_and_old_read_is_retained(self):
        data=self.definition()
        data["tasks"][0]["params"]["superseded_by"]="writer"
        data["tasks"][1]["params"]["path"]="input.bin"
        failed=self.start(data)
        self.offline()
        report=preflight_mapped_run(self.database,"source",self.target)
        self.assertTrue(report["ok"])
        entry=report["inputs"][0]
        self.assertEqual(entry["status"],"superseded")
        self.assertEqual(entry["expected"],self.expected)
        self.assertEqual(entry["supersession"]["status"],"verified")
        self.assertEqual(self.raw()["tasks"]["reader"],failed["tasks"]["reader"])

    def test_snapshot_captures_definition_and_results_before_a_real_wal_writer_commit(self):
        self.start()
        original=Journal
        changed,errors=[],[]
        with Journal(self.database) as writer:
            snapshot=json.loads(writer.get_run("source")["workflow_json"])
            snapshot["workdir"]=str(self.directory/"another-recorded-root")
            def advance(statement):
                if statement.startswith("SELECT * FROM tasks") and not changed:
                    try:
                        connection=writer._db()
                        connection.execute("BEGIN IMMEDIATE")
                        connection.execute("UPDATE runs SET workflow_json=? WHERE id='source'",(json.dumps(snapshot),))
                        connection.execute("UPDATE tasks SET result_json=? WHERE run_id='source' AND task_id='reader'",
                                           (json.dumps({"path":"input.bin","bytes":6,"sha256":sha256(b"change").hexdigest()}),))
                        connection.commit()
                        changed.append(True)
                    except BaseException as exc:
                        errors.append(exc)
            class TracedJournal(original):
                def __init__(inner,*args,**kwargs):
                    super().__init__(*args,**kwargs)
                    inner._db().set_trace_callback(advance)
            with mock.patch("checkpointflow.integrity.Journal",TracedJournal):
                report=preflight_mapped_run(self.database,"source",self.target)
        self.assertEqual(errors,[])
        self.assertEqual(changed,[True])
        self.assertTrue(report["ok"])
        self.assertEqual(report["mapping"]["recorded_workdir"],str(self.work))
        fresh=preflight_mapped_run(self.database,"source",self.target)
        self.assertFalse(fresh["ok"])
        self.assertEqual(fresh["mapping"]["recorded_workdir"],snapshot["workdir"])

    def test_real_legacy_versions_are_not_upgraded_or_modified_by_mapped_reads(self):
        self.start()
        with closing(sqlite3.connect(self.database)) as source:
            for version in (1,2):
                legacy=self.directory/f"v{version}.sqlite"
                with closing(sqlite3.connect(legacy)) as db:
                    for statement in _SCHEMA:
                        db.execute(statement)
                    if version==2:
                        db.execute(_ADD_RETRY_DEADLINE)
                    db.executemany("INSERT INTO runs VALUES (?,?,?,?)",source.execute("SELECT id,workflow_digest,workflow_json,status FROM runs"))
                    columns="run_id,task_id,position,status,attempts,result_json,error"+(",retry_not_before" if version==2 else "")
                    db.executemany("INSERT INTO tasks VALUES ("+",".join("?" for _ in columns.split(","))+")",source.execute("SELECT "+columns+" FROM tasks"))
                    db.executemany("INSERT INTO events VALUES (?,?,?,?,?,?)",source.execute("SELECT seq,run_id,kind,task_id,payload_json,created_at FROM events"))
                    db.execute(f"PRAGMA user_version={version}")
                    db.commit()
                before=legacy.read_bytes()
                self.assertTrue(preflight_mapped_run(legacy,"source",self.target)["ok"])
                self.assertEqual(legacy.read_bytes(),before)
                with closing(sqlite3.connect(legacy)) as db:
                    self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],version)

    def test_preview_never_rebinds_guarded_resume_to_the_target(self):
        self.start()
        self.offline()
        before=export_run(self.database,"source"),self.metadata(self.target)
        self.assertTrue(preflight_mapped_run(self.database,"source",self.target)["ok"])
        with self.assertRaises(ResumePreflightError) as caught:
            resume_run(self.database,"source",preflight=True)
        self.assertNotIn("mapping",caught.exception.report)
        self.assertFalse(self.work.exists())
        self.assertEqual((export_run(self.database,"source"),self.metadata(self.target)),before)

    def test_bad_identity_or_checkpoint_set_is_rejected_before_target_content(self):
        self.start()
        with closing(sqlite3.connect(self.database)) as db:
            old=db.execute("SELECT workflow_digest FROM runs WHERE id='source'").fetchone()[0]
            db.execute("UPDATE runs SET workflow_digest='bad' WHERE id='source'")
            db.commit()
            with mock.patch("checkpointflow.integrity._observe",side_effect=AssertionError("bad identity read")):
                with self.assertRaisesRegex(WorkflowError,"fingerprint"):
                    preflight_mapped_run(self.database,"source",self.target)
            db.execute("UPDATE runs SET workflow_digest=? WHERE id='source'",(old,))
            db.execute("DELETE FROM tasks WHERE run_id='source' AND task_id='report'")
            db.commit()
        with mock.patch("checkpointflow.integrity._observe",side_effect=AssertionError("bad checkpoint set read")):
            with self.assertRaisesRegex(WorkflowError,"checkpoints"):
                preflight_mapped_run(self.database,"source",self.target)
