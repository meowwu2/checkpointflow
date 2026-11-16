"""Actual CLI target preview never changes where resume executes."""

from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.exporting import export_run

REPOSITORY=Path(__file__).resolve().parents[1]


class MappedPreflightCliTests(unittest.TestCase):
    def setUp(self):
        base=REPOSITORY/".local/test-temp"
        base.mkdir(parents=True,exist_ok=True)
        temporary=tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory=Path(temporary.name).resolve()
        self.database=self.directory/"journal.sqlite"
        self.work=self.directory/"original"
        self.target=self.directory/"candidate"
        self.definition=self.directory/"workflow.json"
        self.definition.write_bytes((REPOSITORY/"examples/supersession.json").read_bytes())
        self.work.mkdir()
        (self.work/"input.bin").write_bytes(b"before")
        self.environment=os.environ.copy()
        self.environment["PYTHONPATH"]=str(REPOSITORY)
        self.environment["PYTHONIOENCODING"]="utf-8"

    def cli(self,expected,*args):
        process=subprocess.run([sys.executable,"-m","checkpointflow",*map(str,args),"--db",str(self.database)],
                               cwd=self.directory,env=self.environment,capture_output=True,encoding="utf-8",timeout=20)
        self.assertEqual(process.returncode,expected,process.stderr or process.stdout)
        if process.stderr:
            self.assertEqual(process.stdout,"")
            self.assertNotIn("Traceback",process.stderr)
        return json.loads(process.stderr or process.stdout)

    def start(self):
        failed=self.cli(1,"run",self.definition,"--run-id","source","--workdir",self.work,"--jobs",2)
        shutil.copytree(self.work,self.target)
        offline=self.directory/"offline-original"
        self.assertTrue(self.work.resolve().is_relative_to(self.directory))
        self.assertTrue(offline.absolute().is_relative_to(self.directory))
        self.work.rename(offline)
        self.definition.unlink()
        return failed

    def test_actual_preview_accepts_verified_target_but_guarded_resume_keeps_old_root(self):
        failed=self.start()
        before=export_run(self.database,"source")
        metadata={p.name:(p.read_bytes(),p.stat().st_mtime_ns) for p in self.target.iterdir()}
        report=self.cli(0,"preflight","source","--workdir",self.target)
        self.assertTrue(report["ok"])
        self.assertEqual(report["mapping"],{"mode":"preview","recorded_workdir":str(self.work),"target_workdir":str(self.target)})
        self.assertEqual(report["inputs"][0]["status"],"superseded")
        default=self.cli(1,"preflight","source")
        self.assertNotIn("mapping",default)
        error=self.cli(1,"resume","source","--preflight")
        self.assertEqual(error["type"],"ResumePreflightError")
        self.assertNotIn("mapping",error["preflight"])
        self.assertEqual(export_run(self.database,"source"),before)
        self.assertEqual({p.name:(p.read_bytes(),p.stat().st_mtime_ns) for p in self.target.iterdir()},metadata)
        self.assertFalse(self.work.exists())
        self.assertEqual(before["tasks"]["reader"],failed["tasks"]["reader"])

    def test_actual_drift_returns_target_evidence_and_preserves_source_records(self):
        self.start()
        (self.target/"input.bin").write_bytes(b"tamper")
        before=export_run(self.database,"source")
        report=self.cli(1,"preflight","source","--workdir",self.target)
        self.assertFalse(report["ok"])
        self.assertNotEqual(report["inputs"][0]["status"],"superseded")
        self.assertEqual(report["mapping"]["target_workdir"],str(self.target))
        self.assertEqual(export_run(self.database,"source"),before)
        self.assertEqual((self.target/"input.bin").read_bytes(),b"tamper")

    def test_invalid_target_is_structured_and_no_directory_is_created(self):
        self.start()
        for target in (self.directory/"missing",self.target/"input.bin",self.directory):
            with self.subTest(target=target):
                error=self.cli(2,"preflight","source","--workdir",target)
                self.assertTrue(error["error"])
        self.assertFalse((self.directory/"missing").exists())

    def test_foreign_saved_label_is_reported_exactly_without_rewriting_snapshot(self):
        self.start()
        label="/offline/other-host/work"
        with closing(sqlite3.connect(self.database)) as db:
            snapshot=json.loads(db.execute("SELECT workflow_json FROM runs WHERE id='source'").fetchone()[0])
            snapshot["workdir"]=label
            serialized=json.dumps(snapshot)
            db.execute("UPDATE runs SET workflow_json=? WHERE id='source'",(serialized,))
            db.commit()
        report=self.cli(0,"preflight","source","--workdir",self.target)
        self.assertEqual(report["mapping"]["recorded_workdir"],label)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("SELECT workflow_json FROM runs WHERE id='source'").fetchone()[0],serialized)
