"""File inventory CLI remains informational, independent of current file IO."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.exporting import export_run


REPOSITORY = Path(__file__).resolve().parents[1]


class ManifestCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local/test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.db = self.root / "journal.sqlite"
        self.work = self.root / "work"
        self.work.mkdir()
        (self.work / "input.bin").write_bytes(b"before")
        self.workflow = self.root / "workflow.json"
        self.workflow.write_bytes((REPOSITORY / "examples/supersession.json").read_bytes())
        self.environment = {**os.environ, "PYTHONPATH":str(REPOSITORY)}

    def cli(self, code, *args):
        result = subprocess.run([sys.executable, "-m", "checkpointflow", *map(str,args), "--db", str(self.db)],
            cwd=self.root, env=self.environment, capture_output=True, text=True, encoding="utf-8", timeout=25)
        self.assertEqual(result.returncode, code, result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback",result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def start(self):
        self.cli(1,"run",self.workflow,"--run-id","source","--workdir",self.work)
        self.workflow.unlink()

    def test_full_inventory_keeps_multiple_versions_and_saved_run_unchanged(self):
        self.start()
        before = export_run(self.db,"source")
        raw = self.db.read_bytes()
        file = self.work / "input.bin"
        metadata = file.read_bytes(),file.stat().st_mtime_ns
        report = self.cli(0,"manifest","source")
        self.assertEqual(report["format"],"checkpointflow.file-manifest")
        self.assertEqual(report["format_version"],1)
        self.assertEqual(report["summary"]["multiple_version_paths"],1)
        self.assertEqual(len(report["files"][0]["versions"]),2)
        self.assertFalse(report["scope"]["files_checked"])
        self.assertEqual(self.db.read_bytes(),raw)
        self.assertEqual((file.read_bytes(),file.stat().st_mtime_ns),metadata)
        self.assertEqual(export_run(self.db,"source"),before)

    def test_selected_inventory_survives_offline_work_directory(self):
        self.start()
        expected = self.cli(0,"manifest","source","--task","reader")
        offline = self.root / "offline-work"
        self.assertTrue(self.work.resolve().is_relative_to(self.root))
        self.assertTrue(offline.absolute().is_relative_to(self.root))
        self.work.rename(offline)
        actual = self.cli(0,"manifest","source","--task","reader")
        self.assertEqual(actual,expected)
        self.assertFalse(actual["selection"]["complete_file_tasks"])
        self.assertFalse(actual["supersessions"][0]["producer_selected"])
        self.assertFalse(self.work.exists())

    def test_bad_selection_and_missing_run_are_structured_errors(self):
        self.start()
        for args in (("manifest","source","--task","gate"),
                     ("manifest","source","--task","reader","--task","reader"),
                     ("manifest","source","--task","unknown"),("manifest","unknown")):
            error=self.cli(2,*args)
            self.assertIn(error["type"],("WorkflowError","JournalError"))
            self.assertNotIn("files",error)

    def test_missing_database_does_not_create_parent_or_lock(self):
        self.db = self.root / "missing/journal.sqlite"
        self.assertEqual(self.cli(2,"manifest","source")["type"],"WorkflowError")
        self.assertFalse(self.db.parent.exists())
