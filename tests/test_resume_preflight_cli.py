"""Real command-line refusal and recovery with an explicit file evidence gate."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.exporting import export_run


REPOSITORY = Path(__file__).resolve().parents[1]


class ResumePreflightCliTests(unittest.TestCase):
    def test_refusal_is_structured_and_restore_allows_preserved_success(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as temporary:
            directory = Path(temporary)
            workdir = directory / "work"
            workdir.mkdir()
            source = workdir / "source.bin"
            source.write_bytes(b"before")
            database = directory / "journal.sqlite"
            definition = directory / "workflow.json"
            definition.write_text(json.dumps({"name": "guarded-cli", "tasks": [
                {"id": "reader", "op": "hash_file", "params": {"path": "source.bin"}},
                {"id": "gate", "op": "fail_once", "needs": ["reader"]},
                {"id": "output", "op": "write_json", "needs": ["gate"],
                 "params": {"path": "output.json", "data": {"ok": True}}},
            ]}), encoding="utf-8")
            environment = os.environ.copy()
            environment["PYTHONPATH"] = str(REPOSITORY)

            def cli(*arguments):
                return subprocess.run(
                    [sys.executable, "-m", "checkpointflow", *map(str, arguments), "--db", str(database)],
                    cwd=directory, env=environment, capture_output=True, text=True,
                    encoding="utf-8", timeout=20,
                )

            first = cli("run", definition, "--run-id", "demo", "--workdir", workdir)
            self.assertEqual(first.returncode, 1, first.stderr)
            self.assertEqual(first.stderr, "")
            definition.unlink()
            source.write_bytes(b"after!")
            before = export_run(database, "demo")
            modified_at = source.stat().st_mtime_ns
            rejected = cli("resume", "demo", "--preflight", "--jobs", 2)
            self.assertEqual(rejected.returncode, 1)
            self.assertEqual(rejected.stdout, "")
            self.assertNotIn("Traceback", rejected.stderr)
            error = json.loads(rejected.stderr)
            self.assertEqual(error["type"], "ResumePreflightError")
            self.assertFalse(error["preflight"]["ok"])
            self.assertEqual(error["preflight"]["inputs"][0]["status"], "modified")
            self.assertEqual(export_run(database, "demo"), before)
            self.assertEqual(source.read_bytes(), b"after!")
            self.assertEqual(source.stat().st_mtime_ns, modified_at)
            self.assertFalse((workdir / "output.json").exists())

            source.write_bytes(b"before")
            resumed = cli("resume", "demo", "--preflight", "--jobs", 2)
            self.assertEqual(resumed.returncode, 0, resumed.stderr)
            self.assertEqual(resumed.stderr, "")
            result = json.loads(resumed.stdout)
            self.assertEqual(result["status"], "succeeded")
            self.assertEqual(result["tasks"]["reader"], before["tasks"]["reader"])
            self.assertEqual(result["tasks"]["gate"]["attempts"], 2)
            self.assertEqual(json.loads((workdir / "output.json").read_text("utf-8")), {"ok": True})
