"""Verify reproducible benchmark inputs and its real end-to-end acceptance."""

from contextlib import redirect_stderr, redirect_stdout
from hashlib import sha256
from io import StringIO
import json
import math
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from checkpointflow.model import WorkflowError, canonical_json, workflow_digest
from checkpointflow.exporting import export_run
from checkpointflow.integrity import check_run
from checkpointflow.planner import plan
from tools import benchmark
from tools.benchmark import make_workflow, run_benchmark


REPOSITORY = Path(__file__).resolve().parents[1]


class BenchmarkTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_fixed_inputs_have_repeatable_digest_and_explicit_fan_in(self):
        first = make_workflow(3, 7, 16)
        second = make_workflow(3, 7, 16)
        self.assertEqual(canonical_json(first), canonical_json(second))
        self.assertEqual(workflow_digest(first), workflow_digest(second))
        self.assertNotEqual(workflow_digest(first), workflow_digest(make_workflow(3, 8, 16)))
        ordered = plan(first)
        self.assertEqual(len(ordered), 7)
        writes = [task for task in ordered if task.op == "write_json"]
        reads = [task for task in ordered if task.op == "hash_file"]
        fan_in = [task for task in ordered if task.op == "collect"]
        self.assertEqual((len(writes), len(reads), len(fan_in)), (3, 3, 1))
        self.assertEqual(set(fan_in[0].needs), {task.id for task in reads})
        for task in reads:
            self.assertEqual(len(task.needs), 1)
            source = next(writer for writer in writes if writer.id == task.needs[0])
            self.assertEqual(task.params["path"], source.params["path"])

    def test_generated_workflow_rejects_bool_and_out_of_range_inputs(self):
        for position, invalid in (
            (0, [True, 0, 1001, 1.5]),
            (1, [False, -1, 2 ** 32, "7"]),
            (2, [True, -1, 65537, 1.5]),
        ):
            for value in invalid:
                arguments = [1, 7, 16]
                arguments[position] = value
                with self.subTest(position=position, value=value):
                    with self.assertRaises((WorkflowError, ValueError)):
                        make_workflow(*arguments)

    def test_invalid_benchmark_parameters_do_not_create_output(self):
        invalid = {
            "branches": [(), (True,), (0,), (1001,), (1, 1)],
            "jobs": [(), (False,), (0,), (33,), (1, 1)],
            "repeats": [True, 0, 11],
            "seed": [False, -1, 2 ** 32],
            "payload_bytes": [True, -1, 65537],
            "plan_sizes": [(), (True,), (0,), (100001,), (4, 4)],
        }
        output = self.root / "rejected"
        for name, values in invalid.items():
            for value in values:
                with self.subTest(parameter=name, value=value):
                    with self.assertRaises((WorkflowError, ValueError)):
                        run_benchmark(output, **{name: value})
                    self.assertFalse(output.exists())

    def test_occupied_output_is_preserved(self):
        output = self.root / "occupied"
        output.mkdir()
        marker = output / "keep.txt"
        marker.write_bytes(b"user evidence")
        with self.assertRaises((WorkflowError, ValueError, FileExistsError)):
            run_benchmark(output, branches=(1,), jobs=(1,), repeats=1, plan_sizes=(4,))
        self.assertEqual(marker.read_bytes(), b"user evidence")
        self.assertEqual(list(output.iterdir()), [marker])

    def test_cli_bad_arguments_fail_without_partial_stdout_or_state(self):
        output = self.root / "invalid-cli"
        process = subprocess.run(
            [sys.executable, str(REPOSITORY / "tools" / "benchmark.py"),
             "--output", str(output), "--branches", "0"],
            cwd=self.root, capture_output=True, text=True, encoding="utf-8", timeout=20,
        )
        self.assertEqual(process.returncode, 2, process.stdout or process.stderr)
        self.assertEqual(process.stdout, "")
        self.assertNotIn("Traceback", process.stderr)
        self.assertFalse(output.exists())

    def test_small_real_matrix_preserves_each_sample_and_checks_recovery(self):
        output = self.root / "actual"
        report = run_benchmark(
            output, branches=(1,), jobs=(1, 2), repeats=2,
            seed=7, payload_bytes=16, plan_sizes=(4,),
        )
        self.assertEqual(report["format_version"], 1)
        self.assertTrue(report["environment"]["python"])
        self.assertTrue(report["environment"]["platform"])
        identity = report["source_identity"]
        self.assertIn("tools/benchmark.py", identity["files_sha256"])
        self.assertIn("checkpointflow/runner.py", identity["files_sha256"])
        for relative, digest in identity["files_sha256"].items():
            self.assertEqual(sha256((REPOSITORY / relative).read_bytes()).hexdigest(), digest)
        canonical_identity = (json.dumps(identity["files_sha256"], ensure_ascii=False,
                                        allow_nan=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
        self.assertEqual(identity["sha256"], sha256(canonical_identity).hexdigest())
        # JSON itself is the portable result; no NaN/Infinity timing records.
        json.dumps(report, allow_nan=False)
        samples = report["samples"]
        self.assertEqual(len(samples), 4)
        self.assertEqual({sample["jobs"] for sample in samples}, {1, 2})
        self.assertEqual(len({sample["digest"] for sample in samples}), 1)
        self.assertEqual(len({(sample["jobs"], sample["repeat"]) for sample in samples}), 4)
        for sample in samples:
            with self.subTest(jobs=sample["jobs"], repeat=sample["repeat"]):
                self.assertEqual(sample["task_count"], 3)
                self.assertEqual(sample["artifact_count"], 2)
                self.assertGreater(sample["event_count"], 0)
                self.assertGreater(sample["page_count"], 0)
                self.assertTrue(sample["checks"])
                self.assertTrue(all(value is True for value in sample["checks"].values()))
                self.assertTrue(sample["timings_seconds"])
                for seconds in sample["timings_seconds"].values():
                    self.assertTrue(math.isfinite(seconds))
                    self.assertGreaterEqual(seconds, 0)
        self.assertEqual(len(report["planning_samples"]), 6)
        self.assertEqual({sample["shape"] for sample in report["planning_samples"]},
                         {"chain", "wide", "fan_in"})
        self.assertTrue(report["summary"])
        self.assertTrue(report["planning_summary"])
        self.assert_summaries_match_samples(report["samples"], report["summary"], ("branches", "jobs"))
        self.assert_summaries_match_samples(report["planning_samples"],
                                           report["planning_summary"], ("size", "shape"))
        self.assertTrue(report["recovery"]["checks"])
        self.assertTrue(all(value is True for value in report["recovery"]["checks"].values()))
        self.assertTrue(report["recovery"]["timings_seconds"])
        self.assertEqual(json.loads((output / "report.json").read_text(encoding="utf-8")), report)
        for sample in samples:
            directory = output / (f"branches-{sample['branches']}-jobs-{sample['jobs']}"
                                  f"-repeat-{sample['repeat']}")
            document = export_run(directory / "journal.sqlite", "benchmark")
            self.assertEqual(document, export_run(directory / "backup.sqlite", "benchmark"))
            self.assertEqual(document["run"]["status"], "succeeded")
            self.assertEqual(len(document["tasks"]), 3)
            self.assertTrue(all(task["attempts"] == 1 and task["status"] == "succeeded"
                                for task in document["tasks"].values()))
            self.assertTrue(check_run(directory / "journal.sqlite", "benchmark")["ok"])
        source = export_run(output / "recovery" / "source.sqlite", "recovery")
        recovered = export_run(output / "recovery" / "backup.sqlite", "recovery")
        self.assertEqual(source["run"]["status"], "failed")
        self.assertEqual(recovered["run"]["status"], "succeeded")
        self.assertEqual(source["tasks"]["prepare"], recovered["tasks"]["prepare"])
        self.assertEqual(recovered["tasks"]["prepare"]["attempts"], 1)
        self.assertEqual(source["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(recovered["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(recovered["events"][:len(source["events"])], source["events"])

    def assert_summaries_match_samples(self, samples, summary, keys):
        expected = {}
        for sample in samples:
            for phase, seconds in sample["timings_seconds"].items():
                group = (*[sample[key] for key in keys], phase)
                expected.setdefault(group, []).append(seconds)
        self.assertEqual(len(summary), len(expected))
        for row in summary:
            group = (*[row[key] for key in keys], row["phase"])
            values = expected.pop(group)
            self.assertEqual(row["count"], len(values))
            self.assertEqual(row["min_seconds"], min(values))
            self.assertEqual(row["median_seconds"], statistics.median(values))
            self.assertEqual(row["max_seconds"], max(values))
            self.assertEqual(row["mean_seconds"], statistics.mean(values))
        self.assertFalse(expected)

    def test_cli_runs_from_unrelated_directory_and_publishes_complete_json(self):
        output = self.root / "cli"
        process = subprocess.run(
            [sys.executable, "-O", str(REPOSITORY / "tools" / "benchmark.py"),
             "--output", str(output), "--branches", "1", "--jobs", "2", "--repeats", "1",
             "--plan-sizes", "3", "--payload-bytes", "0"],
            cwd=self.root, capture_output=True, text=True, encoding="utf-8", timeout=30,
        )
        self.assertEqual(process.returncode, 0, process.stdout or process.stderr)
        self.assertEqual(process.stderr, "")
        report = json.loads(process.stdout)
        self.assertEqual(report["status"], "passed")
        self.assertEqual(len(report["samples"]), 1)
        self.assertEqual(len(report["planning_samples"]), 3)
        self.assertEqual(report, json.loads((output / "report.json").read_text(encoding="utf-8")))

    def test_failure_keeps_completed_samples_and_identifies_failed_scope(self):
        output = self.root / "failed"
        real_sample = benchmark._sample
        calls = 0

        def fail_second(*arguments, **keywords):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError("injected second sample failure")
            return real_sample(*arguments, **keywords)

        with mock.patch.object(benchmark, "_sample", side_effect=fail_second):
            with self.assertRaisesRegex(RuntimeError, "injected second sample failure"):
                run_benchmark(output, branches=(1,), jobs=(1,), repeats=2, plan_sizes=(3,))
        document = json.loads((output / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(document["status"], "failed")
        self.assertNotIn("recovery", document)
        self.assertEqual(len(document["samples"]), 1)
        self.assertEqual(len(document["planning_samples"]), 6)
        self.assertEqual(document["failure"]["scope"], {
            "kind": "execution", "branches": 1, "jobs": 1, "repeat": 2,
            "directory": "branches-1-jobs-1-repeat-2",
        })
        self.assertEqual(document["failure"]["error"], {
            "type": "RuntimeError", "message": "injected second sample failure",
        })
        self.assertTrue(math.isfinite(document["failure"]["elapsed_seconds"]))
        self.assertGreaterEqual(document["failure"]["elapsed_seconds"], 0)
        self.assert_summaries_match_samples(document["samples"], document["summary"], ("branches", "jobs"))
        self.assert_summaries_match_samples(document["planning_samples"],
                                           document["planning_summary"], ("size", "shape"))
        first = output / "branches-1-jobs-1-repeat-1"
        self.assertEqual(export_run(first / "journal.sqlite", "benchmark")["run"]["status"], "succeeded")
        self.assertTrue(check_run(first / "journal.sqlite", "benchmark")["ok"])

    def test_keyboard_interrupt_keeps_interrupted_report_and_original_exception(self):
        output = self.root / "interrupted"
        failure = KeyboardInterrupt("controlled interruption")
        with mock.patch.object(benchmark, "_sample", side_effect=failure):
            with self.assertRaises(KeyboardInterrupt) as raised:
                run_benchmark(output, branches=(1,), jobs=(1,), repeats=1, plan_sizes=(3,))
        self.assertIs(raised.exception, failure)
        document = json.loads((output / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(document["status"], "interrupted")
        self.assertEqual(document["samples"], [])
        self.assertEqual(document["summary"], [])
        self.assertEqual(len(document["planning_samples"]), 3)
        self.assertEqual(document["failure"]["scope"]["kind"], "execution")
        self.assertEqual(document["failure"]["error"], {
            "type": "KeyboardInterrupt", "message": "controlled interruption",
        })
        self.assertNotIn("recovery", document)

    def test_main_interrupt_is_structured_130_without_partial_stdout(self):
        stdout, stderr = StringIO(), StringIO()
        with mock.patch.object(benchmark, "run_benchmark", side_effect=KeyboardInterrupt), \
                redirect_stdout(stdout), redirect_stderr(stderr):
            returncode = benchmark.main(["--output", str(self.root / "cli-interrupted")])
        self.assertEqual(returncode, 130)
        self.assertEqual(stdout.getvalue(), "")
        error = json.loads(stderr.getvalue())
        self.assertEqual(error["type"], "KeyboardInterrupt")
        self.assertIn("interrupted", error["error"])
