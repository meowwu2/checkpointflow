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
                       {"repeats":11},{"seed":-1},{"compare_indexes":1},{"unrelated":(5000,),"tasks":100,"attempts":10}):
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


    def test_index_matrix_rotates_all_arms_and_keeps_full_data_and_report_equivalence(self):
        report=self.small(self.root/"indexes",compare_indexes=True,repeats=3)
        self.assertEqual(report["format_version"],2)
        self.assertEqual(len(report["samples"]),72)
        self.assertTrue(report["parameters"]["compare_indexes"])
        self.assertEqual(report,json.loads((self.root/"indexes/report.json").read_text("utf-8")))
        arms=list(benchmark._INDEX_ARMS)
        for repeat in (1,2,3):
            first=[s["index_arm"] for s in report["samples"] if s["unrelated"]==0 and s["limit"]==1 and s["repeat"]==repeat][:3]
            self.assertEqual(first,arms[repeat-1:]+arms[:repeat-1])
        for size in (0,2):
            for limit in (1,100):
                for verify in (False,True):
                    samples=[s for s in report["samples"] if (s["unrelated"],s["limit"],s["verify_starts"])==(size,limit,verify)]
                    self.assertEqual(len(samples),9)
                    self.assertEqual(len({s["result_sha256"] for s in samples}),1)
                    self.assertEqual(len({s["work"]["fork_payload_decodes"] for s in samples}),1)
                    self.assertEqual(len({s["work"]["fork_payload_utf8_bytes"] for s in samples}),1)
                    self.assertTrue(all(s["checks"]["index_arm_equivalence"] for s in samples))
        for fixture in report["fixtures"]:
            self.assertTrue(fixture["read_only_bytes_preserved"])
            copies=fixture["index_copies"]
            self.assertEqual([c["index_arm"] for c in copies],arms)
            self.assertTrue(all(c["data_identity"]==copies[0]["data_identity"] for c in copies))
            for copy in copies:
                self.assertTrue(all(copy["checks"].values()))
                self.assertGreaterEqual(copy["pages_after_index"],copy["pages_before_index"])
                self.assertGreater(copy["database_bytes"],0)
                self.assertTrue(math.isfinite(copy["index_build_seconds"]))
                self.assertTrue(copy["query_plans"]["children"])
            database=self.root/f"indexes/unrelated-{fixture['unrelated']}/journal.sqlite"
            with closing(sqlite3.connect(database)) as db:
                indexes={r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='index'")}
                self.assertFalse(any(name.startswith("lineage_bench_") for name in indexes))
        for summary in report["summary"]:
            values=[s["timings_seconds"][summary["phase"]] for s in report["samples"]
                    if all(s[k]==summary[k] for k in ("unrelated","limit","verify_starts","index_arm"))]
            self.assertEqual(summary["count"],3)
            self.assertEqual(summary["min_seconds"],min(values))
            self.assertEqual(summary["max_seconds"],max(values))

    def test_each_candidate_rejects_damaged_unrelated_provenance_even_when_truncated(self):
        fixture=benchmark._fixture(self.root/"bad-fork",1,3,1,1,9)
        with closing(sqlite3.connect(fixture["database"])) as db:
            db.execute("UPDATE events SET payload_json='{' WHERE kind='run_forked' AND run_id LIKE 'noise-%'")
            db.commit()
        before=fixture["database"].read_bytes()
        errors=[]
        for arm in benchmark._INDEX_ARMS:
            database,metadata=benchmark._index_copy(fixture["database"],self.root/arm,arm)
            copy_before=database.read_bytes()
            for verify in (False,True):
                with self.assertRaises(JournalError) as caught:
                    lineage_module.lineage_run(database,"focus-002",limit=1,verify_starts=verify)
                errors.append(str(caught.exception))
            self.assertEqual(database.read_bytes(),copy_before)
            self.assertEqual(metadata["data_identity"]["user_version"],3)
        self.assertEqual(len(set(errors)),1)
        self.assertEqual(fixture["database"].read_bytes(),before)

    def test_index_copies_keep_real_v1_v2_tables_values_and_version(self):
        for version in (1,2):
            source=self.root/f"legacy-{version}.sqlite"
            with closing(sqlite3.connect(source)) as db:
                for statement in journal_module._SCHEMA:
                    db.execute(statement)
                if version==2:
                    db.execute(journal_module._ADD_RETRY_DEADLINE)
                db.execute(f"PRAGMA user_version={version}")
                db.execute("INSERT INTO runs (id,workflow_digest,workflow_json,status) VALUES ('old','digest','{','running')")
                db.execute("INSERT INTO tasks (run_id,task_id,position,status,attempts) VALUES ('old','task',0,'running',1)")
                db.execute("INSERT INTO events (run_id,kind,task_id,payload_json,created_at) VALUES ('old','task_started','task','{\"attempt\":1}','unchanged')")
                db.commit()
            before=source.read_bytes()
            reference=lineage_module.lineage_run(source,"old",verify_starts=True)
            for arm in benchmark._INDEX_ARMS:
                database,metadata=benchmark._index_copy(source,self.root/f"v{version}-{arm}",arm)
                self.assertEqual(metadata["data_identity"]["user_version"],version)
                self.assertEqual(lineage_module.lineage_run(database,"old",verify_starts=True),reference)
                with closing(sqlite3.connect(database)) as db:
                    self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],version)
                    self.assertEqual(db.execute("SELECT workflow_json FROM runs").fetchone()[0],"{")
            self.assertEqual(source.read_bytes(),before)

    def test_index_copy_refuses_existing_directory_without_touching_it_or_source(self):
        fixture=benchmark._fixture(self.root/"original",0,2,1,1,1)
        before=fixture["database"].read_bytes()
        directory=self.root/"occupied"
        directory.mkdir()
        marker=directory/"journal.sqlite"
        marker.write_bytes(b"unrelated keep")
        with self.assertRaises(FileExistsError):
            benchmark._index_copy(fixture["database"],directory,"kind_seq")
        self.assertEqual(marker.read_bytes(),b"unrelated keep")
        self.assertEqual(fixture["database"].read_bytes(),before)

    def test_index_report_difference_cannot_be_published_as_speedup(self):
        original=lineage_module.lineage_run
        def different(database,*args,**kwargs):
            report=original(database,*args,**kwargs)
            if Path(database).parent.name=="kind_seq":
                report["run_id"]="different"
            return report
        with mock.patch.object(lineage_module,"lineage_run",side_effect=different):
            with self.assertRaisesRegex(RuntimeError,"preserve exact report"):
                self.small(self.root/"mismatched-index",unrelated=(0,),compare_indexes=True)
        saved=json.loads((self.root/"mismatched-index/report.json").read_text("utf-8"))
        self.assertEqual(saved["status"],"failed")
        self.assertEqual(saved["failure"]["scope"]["index_arm"],"kind_seq")
        self.assertEqual([s["status"] for s in saved["samples"]],["passed","measured"])
        self.assertEqual(len(saved["summary"]),1)

    def test_index_build_interruption_retains_source_prior_copy_and_scope(self):
        original=benchmark._index_copy
        sentinel=KeyboardInterrupt("injected build stop")
        def stop(source,directory,arm):
            if arm=="kind_seq":
                raise sentinel
            return original(source,directory,arm)
        with mock.patch.object(benchmark,"_index_copy",side_effect=stop):
            with self.assertRaises(KeyboardInterrupt) as caught:
                self.small(self.root/"build-stop",unrelated=(0,),compare_indexes=True)
        self.assertIs(caught.exception,sentinel)
        saved=json.loads((self.root/"build-stop/report.json").read_text("utf-8"))
        self.assertEqual(saved["status"],"interrupted")
        self.assertEqual(saved["failure"]["scope"],{"kind":"index_build","unrelated":0,"index_arm":"kind_seq"})
        self.assertEqual(saved["samples"],[])
        self.assertEqual(len(saved["fixtures"][0]["index_copies"]),1)
        self.assertTrue((self.root/"build-stop/unrelated-0/journal.sqlite").is_file())
        self.assertTrue((self.root/"build-stop/unrelated-0/baseline/journal.sqlite").is_file())

    def test_index_instrumentation_failure_keeps_all_completed_arms_and_current_sample(self):
        original=benchmark._work
        sentinel=RuntimeError("injected third-arm instrumentation failure")
        def fail(database,*args):
            if Path(database).parent.name=="forks_only":
                raise sentinel
            return original(database,*args)
        with mock.patch.object(benchmark,"_work",side_effect=fail):
            with self.assertRaises(RuntimeError) as caught:
                self.small(self.root/"arm-stop",unrelated=(0,),compare_indexes=True)
        self.assertIs(caught.exception,sentinel)
        saved=json.loads((self.root/"arm-stop/report.json").read_text("utf-8"))
        self.assertEqual(saved["status"],"failed")
        self.assertEqual(saved["failure"]["scope"]["index_arm"],"forks_only")
        self.assertEqual([s["status"] for s in saved["samples"]],["passed","passed","measured"])
        self.assertEqual(len(saved["summary"]),2)

    def test_isolated_cli_explicit_index_comparison_and_sql_failure_are_structured(self):
        output=self.root/"index-cli"
        result=subprocess.run([sys.executable,"-I","-S","-O",str(REPOSITORY/"tools/benchmark_lineage.py"),
             "--output",str(output),"--unrelated","0","--depth","2","--tasks","1","--attempts","1",
             "--limits","1","--repeats","1","--compare-indexes"],cwd=self.root,capture_output=True,encoding="utf-8",timeout=30)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(result.stderr,"")
        report=json.loads(result.stdout)
        self.assertEqual(report["format_version"],2)
        self.assertEqual(len(report["samples"]),6)
        self.assertEqual(report,json.loads((output/"report.json").read_text("utf-8")))
        stdout,stderr=StringIO(),StringIO()
        with mock.patch.dict(benchmark._INDEX_ARMS,{"kind_seq":"CREATE INVALID INDEX"}),redirect_stdout(stdout),redirect_stderr(stderr):
            code=benchmark.main(["--output",str(self.root/"sql-stop"),"--unrelated","0","--depth","2",
                                 "--tasks","1","--attempts","1","--repeats","1","--compare-indexes"])
        self.assertEqual(code,2)
        self.assertEqual(stdout.getvalue(),"")
        self.assertEqual(json.loads(stderr.getvalue())["type"],"OperationalError")
        saved=json.loads((self.root/"sql-stop/report.json").read_text("utf-8"))
        self.assertEqual(saved["failure"]["scope"]["index_arm"],"kind_seq")
        self.assertTrue((self.root/"sql-stop/unrelated-0/kind_seq/journal.sqlite").is_file())
