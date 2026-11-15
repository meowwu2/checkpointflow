"""Cost measurements must retain semantics, fixtures and every real sample."""

from contextlib import closing, redirect_stderr, redirect_stdout
from io import StringIO
import json
import math
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from checkpointflow import journal as journal_module, lineage as lineage_module
from checkpointflow.journal import JournalError
from tools import benchmark_lineage as benchmark


REPOSITORY = Path(__file__).resolve().parents[1]


class LineageBenchmarkTests(unittest.TestCase):
    def setUp(self):
        base=REPOSITORY/".local/test-temp"
        base.mkdir(parents=True,exist_ok=True)
        temporary=tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name)

    def small(self, path, **kwargs):
        options=dict(unrelated=(0,2),depth=3,tasks=2,attempts=1,limits=(1,100),repeats=1,seed=11)
        options.update(kwargs)
        return benchmark.run_benchmark(path,**options)

    def test_fixed_real_transition_fixtures_have_stable_logical_identity_and_exact_sizes(self):
        first=benchmark._fixture(self.root/"one",2,3,2,2,7)
        same=benchmark._fixture(self.root/"two",2,3,2,2,7)
        other=benchmark._fixture(self.root/"other",2,3,2,2,8)
        self.assertEqual(first["logical_events_sha256"],same["logical_events_sha256"])
        self.assertNotEqual(first["logical_events_sha256"],other["logical_events_sha256"])
        self.assertEqual(first["counts"]["runs"],7)
        self.assertEqual(first["counts"]["forks"],4)
        self.assertEqual(first["counts"]["starts"],28)
        self.assertFalse((self.root/"one/absent-work").exists())
        report=lineage_module.lineage_run(first["database"],"focus-002",verify_starts=True,task_id="task_0000")
        self.assertTrue(report["ok"])
        self.assertEqual(report["runs"][0]["task"]["attempts"],6)
        self.assertTrue(first["query_plans"]["children"])

    def test_small_matrix_keeps_all_modes_repetitions_and_work_evidence(self):
        report=self.small(self.root/"matrix",repeats=2)
        self.assertEqual(report["status"],"passed")
        self.assertEqual(len(report["samples"]),16)
        self.assertEqual(report,json.loads((self.root/"matrix/report.json").read_text("utf-8")))
        self.assertTrue(report["source_identity"]["files_sha256"]["tools/benchmark_lineage.py"])
        self.assertTrue(report["source_identity"]["files_sha256"]["tools/benchmark.py"])
        self.assertTrue(all(f["read_only_bytes_preserved"] for f in report["fixtures"]))
        for sample in report["samples"]:
            self.assertEqual(sample["status"],"passed")
            self.assertTrue(all(sample["checks"].values()))
            self.assertTrue(math.isfinite(sample["timings_seconds"]["lineage"]))
            self.assertGreaterEqual(sample["timings_seconds"]["lineage"],0)
            self.assertGreaterEqual(sample["work"]["fork_payload_decodes"],sample["unrelated"]+2)
            self.assertEqual(sample["work"]["start_payload_decodes"],2*min(sample["limit"],3) if sample["verify_starts"] else 0)
            self.assertGreater(sample["work"]["sql_statements"],0)
            self.assertGreaterEqual(sample["work"]["sqlite_progress_callbacks"],0)
        for limit in (1,100):
            self.assertEqual(len({s["normalized_sha256"] for s in report["samples"] if s["limit"]==limit}),1)
        for summary in report["summary"]:
            values=[s["timings_seconds"][summary["phase"]] for s in report["samples"]
                    if all(s[k]==summary[k] for k in ("unrelated","limit","verify_starts"))]
            self.assertEqual(summary["count"],len(values))
            self.assertEqual(summary["min_seconds"],min(values))
            self.assertEqual(summary["max_seconds"],max(values))
        self.assertEqual([s["verify_starts"] for s in report["samples"][:4]],[False,True,True,False])

    def test_invalid_parameters_and_existing_targets_never_overwrite_or_create_parents(self):
        for kwargs in ({"tasks":True},{"depth":0},{"attempts":0},{"limits":(0,)},{"unrelated":(1,1)},
                       {"repeats":11},{"seed":-1},{"unrelated":(5000,),"tasks":100,"attempts":10}):
            with self.subTest(kwargs=kwargs),self.assertRaises(ValueError):
                self.small(self.root/"invalid",**kwargs)
            self.assertFalse((self.root/"invalid").exists())
        output=self.root/"exists"
        output.mkdir()
        keep=output/"keep.txt"
        keep.write_text("keep",encoding="utf-8")
        with self.assertRaises(FileExistsError):
            self.small(output)
        self.assertEqual(keep.read_text("utf-8"),"keep")
        with self.assertRaises(FileNotFoundError):
            self.small(self.root/"missing-parent/child")
        self.assertFalse((self.root/"missing-parent").exists())

    def test_corrupt_unrelated_fork_is_still_rejected_and_recorded(self):
        original=benchmark._fixture
        def damaged(*args):
            fixture=original(*args)
            with closing(sqlite3.connect(fixture["database"])) as db:
                db.execute("UPDATE events SET payload_json='{' WHERE kind='run_forked' AND run_id LIKE 'noise-%'")
                db.commit()
            return fixture
        with mock.patch.object(benchmark,"_fixture",side_effect=damaged):
            with self.assertRaises(JournalError):
                self.small(self.root/"damaged",unrelated=(1,))
        saved=json.loads((self.root/"damaged/report.json").read_text("utf-8"))
        self.assertEqual(saved["status"],"failed")
        self.assertEqual(saved["failure"]["scope"]["kind"],"query")
        self.assertEqual(saved["failure"]["error"]["type"],"JournalError")
        self.assertTrue((self.root/"damaged/unrelated-1/journal.sqlite").is_file())
        self.assertEqual(saved["samples"],[])

    def test_failed_instrumented_query_retains_completed_and_current_samples(self):
        original=benchmark._work
        sentinel=RuntimeError("injected second instrumentation failure")
        calls=[]
        def fail_second(*args):
            calls.append(True)
            if len(calls)==2:
                raise sentinel
            return original(*args)
        with mock.patch.object(benchmark,"_work",side_effect=fail_second):
            with self.assertRaises(RuntimeError) as caught:
                self.small(self.root/"failed",unrelated=(0,))
        self.assertIs(caught.exception,sentinel)
        saved=json.loads((self.root/"failed/report.json").read_text("utf-8"))
        self.assertEqual(saved["status"],"failed")
        self.assertEqual([s["status"] for s in saved["samples"]],["passed","measured"])
        self.assertEqual(len(saved["summary"]),1)
        self.assertIn("lineage",saved["samples"][1]["timings_seconds"])
        self.assertEqual(saved["failure"]["scope"]["verify_starts"],True)

    def test_control_interruption_keeps_partial_report_and_original_exception(self):
        sentinel=KeyboardInterrupt("injected stop")
        with mock.patch.object(benchmark,"_work",side_effect=sentinel):
            with self.assertRaises(KeyboardInterrupt) as caught:
                self.small(self.root/"interrupted",unrelated=(0,))
        self.assertIs(caught.exception,sentinel)
        saved=json.loads((self.root/"interrupted/report.json").read_text("utf-8"))
        self.assertEqual(saved["status"],"interrupted")
        self.assertEqual(len(saved["samples"]),1)
        self.assertEqual(saved["samples"][0]["status"],"measured")

    def test_instrumentation_hooks_are_restored_when_decoder_is_interrupted(self):
        fixture=benchmark._fixture(self.root/"hooks",0,2,1,1,1)
        original_journal=lineage_module.Journal
        original_json=journal_module._decode_json
        original_fork=journal_module._decode_fork_provenance
        metrics={"progress_interval":100,"sqlite_progress_callbacks":0,"sql_statements":0,
                 "fork_payload_decodes":0,"fork_payload_utf8_bytes":0,"start_payload_decodes":0,"start_payload_utf8_bytes":0}
        with mock.patch.object(journal_module,"_decode_fork_provenance",side_effect=KeyboardInterrupt("decoder stop")):
            with self.assertRaises(KeyboardInterrupt):
                benchmark._work(fixture["database"],"focus-001",1,True,metrics)
        self.assertIs(lineage_module.Journal,original_journal)
        self.assertIs(journal_module._decode_json,original_json)
        self.assertIs(journal_module._decode_fork_provenance,original_fork)
        self.assertTrue(lineage_module.lineage_run(fixture["database"],"focus-001",verify_starts=True)["ok"])

    def test_report_mismatch_stops_experiment_instead_of_publishing_performance_success(self):
        original=benchmark._work
        def mismatched(*args):
            result=original(*args)
            result["run_id"]="different"
            return result
        with mock.patch.object(benchmark,"_work",side_effect=mismatched):
            with self.assertRaisesRegex(RuntimeError,"preserves exact report"):
                self.small(self.root/"mismatch",unrelated=(0,))
        saved=json.loads((self.root/"mismatch/report.json").read_text("utf-8"))
        self.assertEqual(saved["status"],"failed")
        self.assertEqual(saved["summary"],[])

    def test_optimized_isolated_cli_runs_without_optional_packages_and_saves_exact_report(self):
        output=self.root/"cli"
        result=subprocess.run([sys.executable,"-I","-S","-O",str(REPOSITORY/"tools/benchmark_lineage.py"),
             "--output",str(output),"--unrelated","0","--depth","2","--tasks","1","--attempts","1",
             "--limits","1","100","--repeats","1"],cwd=self.root,capture_output=True,encoding="utf-8",timeout=30)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(result.stderr,"")
        report=json.loads(result.stdout)
        self.assertEqual(report["status"],"passed")
        self.assertEqual(len(report["samples"]),4)
        self.assertEqual(report,json.loads((output/"report.json").read_text("utf-8")))

    def test_cli_validation_and_control_exits_are_structured(self):
        stdout,stderr=StringIO(),StringIO()
        with redirect_stdout(stdout),redirect_stderr(stderr):
            code=benchmark.main(["--output",str(self.root/"bad-cli"),"--limits","0"])
        self.assertEqual(code,2)
        self.assertEqual(stdout.getvalue(),"")
        self.assertEqual(json.loads(stderr.getvalue())["type"],"ValueError")
        self.assertFalse((self.root/"bad-cli").exists())
        stdout,stderr=StringIO(),StringIO()
        with mock.patch.object(benchmark,"run_benchmark",side_effect=KeyboardInterrupt),redirect_stdout(stdout),redirect_stderr(stderr):
            code=benchmark.main(["--output",str(self.root/"stop-cli")])
        self.assertEqual(code,130)
        self.assertEqual(stdout.getvalue(),"")
        self.assertEqual(json.loads(stderr.getvalue())["type"],"KeyboardInterrupt")
