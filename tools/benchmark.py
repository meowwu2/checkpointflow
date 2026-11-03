"""Reproducible offline planning, execution and recovery measurements.

All samples are retained, including their databases and workflow definitions.
The destination must be new: this tool never cleans or reuses an experiment.
Run from any directory with ``python /path/to/tools/benchmark.py --help``.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import sqlite3
import statistics
import sys
from time import get_clock_info, perf_counter


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from checkpointflow import __version__
from checkpointflow.attempts import report_attempts
from checkpointflow.backup import backup_journal
from checkpointflow.diagnostics import diagnose_run
from checkpointflow.exporting import export_run
from checkpointflow.integrity import check_run
from checkpointflow.journal import Journal
from checkpointflow.model import Workflow, canonical_json, parse_workflow, workflow_digest
from checkpointflow.planner import plan
from checkpointflow.runner import resume_run, run_workflow, validate_workflow


def _integer(value: object, name: str, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} must be an integer from {low} to {high}")
    return value


def _integers(values: object, name: str, low: int, high: int) -> tuple[int, ...]:
    if not isinstance(values, (list, tuple)) or not 1 <= len(values) <= 8:
        raise ValueError(f"{name} must contain 1 to 8 unique integers")
    result = tuple(_integer(value, name, low, high) for value in values)
    if len(set(result)) != len(result):
        raise ValueError(f"{name} must not contain duplicate values")
    return result


def make_workflow(branches: int, seed: int, payload_bytes: int = 256) -> Workflow:
    """Generate 2*branches+1 tasks, independently of OS, time or random APIs."""
    _integer(branches, "branches", 1, 1000)
    _integer(seed, "seed", 0, 2**32 - 1)
    _integer(payload_bytes, "payload_bytes", 0, 65536)
    tasks = []
    hashes = []
    for index in range(branches):
        suffix = f"{index:05d}"
        write_id, hash_id = f"write_{suffix}", f"hash_{suffix}"
        path = f"data/{suffix}.json"
        unit = sha256(f"{seed}:{index}".encode("ascii")).hexdigest()
        payload = (unit * ((payload_bytes + 63) // 64))[:payload_bytes]
        tasks.extend([
            {"id": write_id, "op": "write_json", "params": {
                "path": path, "data": {"index": index, "seed": seed, "payload": payload},
            }},
            {"id": hash_id, "op": "hash_file", "needs": [write_id], "params": {"path": path}},
        ])
        hashes.append(hash_id)
    tasks.append({"id": "z_report", "op": "collect", "needs": hashes,
                  "params": {"path": "report.json"}})
    return parse_workflow({"version": 1, "name": f"benchmark-{branches}-{seed}", "tasks": tasks})


def _planning_data(size: int, shape: str) -> dict:
    tasks = []
    for index in range(size):
        needs = []
        if shape == "chain" and index:
            needs = [f"t{index - 1:06d}"]
        elif shape == "fan_in" and index == size - 1:
            needs = [f"t{dependency:06d}" for dependency in range(index)]
        tasks.append({"id": f"t{index:06d}", "op": "fail_once", "needs": needs})
    return {"version": 1, "name": f"planning-{shape}-{size}", "tasks": tasks}


def _timed(timings: dict, name: str, function, *args, **kwargs):
    started = perf_counter()
    result = function(*args, **kwargs)
    timings[name] = perf_counter() - started
    return result


def _require(condition: bool, message: str) -> None:
    # Do not use assert: python -O must still validate the experiment.
    if not condition:
        raise RuntimeError(f"benchmark validation failed: {message}")


def _json_bytes(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=False, allow_nan=False,
                       sort_keys=True, indent=2) + "\n").encode("utf-8")


def _write_json(path: Path, value: object) -> None:
    with path.open("xb") as stream:
        stream.write(_json_bytes(value))


def _source_identity() -> dict:
    root = Path(__file__).resolve().parents[1]
    paths = [*sorted((root / "checkpointflow").glob("*.py")), Path(__file__).resolve()]
    files = {path.relative_to(root).as_posix(): sha256(path.read_bytes()).hexdigest()
             for path in paths}
    return {"files_sha256": files, "sha256": sha256(_json_bytes(files)).hexdigest()}


def _files(root: Path) -> dict:
    return {path.relative_to(root).as_posix(): {
        "sha256": sha256(path.read_bytes()).hexdigest(),
        "bytes": path.stat().st_size, "mtime_ns": path.stat().st_mtime_ns,
    } for path in sorted(root.rglob("*")) if path.is_file()}


def _pages(database: Path, run_id: str, *, through: int | None = None) -> tuple[list, int]:
    rows, count, after = [], 0, 0
    with Journal(database, read_only=True) as journal:
        while True:
            page = journal.event_page(run_id, limit=17, after=after, through=through)
            count += 1
            rows.extend(page["events"])
            through = page["page"]["through"]
            if not page["page"]["has_more"]:
                return rows, count
            after = page["page"]["next_after"]


def _planning_samples(sizes: tuple[int, ...], repeats: int, samples: list,
                      begin_scope) -> None:
    for size in sizes:
        for shape in ("chain", "wide", "fan_in"):
            data = _planning_data(size, shape)
            identity = None
            for repeat in range(1, repeats + 1):
                begin_scope({"kind": "planning", "size": size, "shape": shape, "repeat": repeat})
                timings = {}
                workflow = _timed(timings, "parse", parse_workflow, data)
                ordered = _timed(timings, "plan_including_schema_validation", plan, workflow)
                digest = _timed(timings, "canonical_digest", workflow_digest, workflow)
                positions = {task.id: index for index, task in enumerate(ordered)}
                _require(len(positions) == size, "planned task count")
                _require(all(positions[dep] < positions[task.id]
                             for task in ordered for dep in task.needs), "topological order")
                _require(identity is None or identity == digest, "repeated planning digest")
                identity = digest
                samples.append({"size": size, "shape": shape, "repeat": repeat,
                                "edge_count": sum(len(task.needs) for task in workflow.tasks),
                                "digest": digest, "timings_seconds": timings,
                                "checks": {"task_count": True, "topological_order": True,
                                           "stable_digest": True}})


def _sample(directory: Path, workflow: Workflow, branches: int, jobs: int, repeat: int) -> dict:
    directory.mkdir()
    database, root, run_id = directory / "journal.sqlite", directory / "work", "benchmark"
    _write_json(directory / "workflow.json", json.loads(canonical_json(workflow)))
    timings = {}
    _timed(timings, "full_file_admission", validate_workflow, workflow, root, jobs=jobs)
    state = _timed(timings, "run", run_workflow, workflow, database, root, run_id, jobs=jobs)
    _require(state["status"] == "succeeded", "run status")
    _require(all(item["status"] == "succeeded" and item["attempts"] == 1
                 for item in state["tasks"].values()), "one successful attempt per task")
    for task in workflow.tasks:
        if task.op == "write_json":
            content = (root / task.params["path"]).read_bytes()
            _require(content == _json_bytes(task.params["data"]), "generated input bytes")
            metadata = {"path": task.params["path"], "bytes": len(content),
                        "sha256": sha256(content).hexdigest()}
            _require(state["tasks"][task.id]["result"] == metadata, "write metadata")
            hash_id = task.id.replace("write_", "hash_", 1)
            _require(state["tasks"][hash_id]["result"] == metadata, "hash reads writer bytes")
    report_task = next(task for task in workflow.tasks if task.id == "z_report")
    expected = {dep: state["tasks"][dep]["result"] for dep in report_task.needs}
    _require((root / "report.json").read_bytes() == _json_bytes(expected), "exact fan-in bytes")
    integrity = _timed(timings, "check", check_run, database, run_id)
    _require(integrity["ok"] and integrity["summary"]["checked"] == branches + 1,
             "all published artifacts")
    export = _timed(timings, "export", export_run, database, run_id)
    _require(export["tasks"] == state["tasks"], "export checkpoints")
    paged, page_count = _timed(timings, "event_pages", _pages, database, run_id)
    _require(paged == export["events"], "fixed-prefix event pages equal exported history")
    diagnosis = _timed(timings, "diagnose", diagnose_run, database, run_id)
    _require(all(item["reason"] == "completed" for item in diagnosis["tasks"].values()),
             "terminal diagnosis")
    for task_id in ("write_00000", "z_report"):
        history = _timed(timings, f"attempts_{task_id}", report_attempts, database, run_id, task_id)
        _require([(item["attempt"], item["status"]) for item in history["attempts"]]
                 == [(1, "succeeded")], "attempt report")
    before_files = _files(root)
    # Explicitly change resource selection to exercise terminal-resume compatibility.
    resumed = _timed(timings, "terminal_resume", resume_run, database, run_id,
                     jobs=1 if jobs != 1 else 2)
    _require(resumed == state, "terminal resume checkpoints")
    _require(_files(root) == before_files, "terminal resume bytes/mtime")
    _require(export_run(database, run_id) == export, "terminal resume journal unchanged")
    backup = directory / "backup.sqlite"
    _timed(timings, "backup", backup_journal, database, backup)
    _require(export_run(backup, run_id) == export, "backup export equals source")
    return {"branches": branches, "jobs": jobs, "repeat": repeat,
            "task_count": len(workflow.tasks), "edge_count": 2 * branches,
            "digest": workflow_digest(workflow),
            "event_count": len(paged), "page_count": page_count,
            "artifact_count": branches + 1,
            "result_fingerprint": sha256(_json_bytes(state["tasks"])).hexdigest(),
            "artifact_fingerprint": sha256(_json_bytes({key: {name: value[name]
                for name in ("sha256", "bytes")} for key, value in before_files.items()})).hexdigest(),
            "timings_seconds": timings,
            "checks": {"successful_once": True, "independent_expected_bytes": True,
                       "hash_matches_writer": True, "fanin_exact": True, "integrity": True,
                       "event_pages": True, "diagnosis": True, "attempts": True,
                       "terminal_resume_unchanged": True, "backup_export": True}}


def _recovery(directory: Path) -> dict:
    directory.mkdir()
    root, database, backup = directory / "work", directory / "source.sqlite", directory / "backup.sqlite"
    run_id = "recovery"
    workflow = parse_workflow({"name": "benchmark-failure-recovery", "tasks": [
        {"id": "prepare", "op": "write_json", "params": {"path": "input.json", "data": {"v": 1}}},
        {"id": "gate", "op": "fail_once", "needs": ["prepare"]},
        {"id": "hash", "op": "hash_file", "needs": ["gate"], "params": {"path": "input.json"}},
        {"id": "report", "op": "collect", "needs": ["hash"], "params": {"path": "report.json"}},
    ]})
    _write_json(directory / "workflow.json", json.loads(canonical_json(workflow)))
    timings = {}
    failed = _timed(timings, "failed_run", run_workflow, workflow, database, root, run_id, jobs=2)
    _require(failed["status"] == "failed" and failed["tasks"]["prepare"]["status"] == "succeeded",
             "failed run has successful prefix")
    old = export_run(database, run_id)
    prefix = report_attempts(database, run_id, "gate")
    through = prefix["page"]["through"]
    old_files = _files(root)
    _timed(timings, "failed_backup", backup_journal, database, backup)
    _require(export_run(backup, run_id) == old, "failed backup matches source")
    # Source is stopped. Only the copy is resumed against its saved workdir.
    resumed = _timed(timings, "backup_resume", resume_run, backup, run_id, jobs=2)
    _require(resumed["status"] == "succeeded", "backup recovery succeeds")
    _require(resumed["tasks"]["prepare"] == failed["tasks"]["prepare"], "successful prefix checkpoint")
    _require(_files(root)["input.json"] == old_files["input.json"], "successful prefix bytes/mtime")
    _require(export_run(database, run_id) == old, "backup recovery does not alter source checkpoints")
    _require(report_attempts(backup, run_id, "gate", through=through) == prefix,
             "fixed failure attempt prefix")
    full = report_attempts(backup, run_id, "gate")
    _require([(item["attempt"], item["status"]) for item in full["attempts"]]
             == [(1, "failed"), (2, "succeeded")], "failure and recovery attempts")
    _require(full["attempts"][0]["error"] == prefix["attempts"][0]["error"], "original failure error")
    restored = export_run(backup, run_id)
    _require(restored["events"][:len(old["events"])] == old["events"], "history prefix retained")
    _require(check_run(backup, run_id)["ok"], "recovered artifact integrity")
    rows, pages = _pages(backup, run_id, through=through)
    _require(rows == old["events"], "fixed failure event prefix after recovery")
    return {"task_count": 4, "jobs": 2, "digest": workflow_digest(workflow),
            "failed_through": through, "recovered_event_count": len(restored["events"]),
            "fixed_prefix_pages": pages, "gate_attempts": [1, 2],
            "timings_seconds": timings,
            "checks": {"failed_backup_snapshot": True, "source_unchanged": True,
                       "success_preserved": True, "original_error_preserved": True,
                       "fixed_attempt_prefix": True, "fixed_event_prefix": True,
                       "recovered_integrity": True}}


def _summaries(samples: list[dict], keys: tuple[str, ...]) -> list[dict]:
    groups = {}
    for sample in samples:
        key = tuple(sample[name] for name in keys)
        for phase, seconds in sample["timings_seconds"].items():
            groups.setdefault((key, phase), []).append(seconds)
    return [{**dict(zip(keys, key)), "phase": phase, "count": len(values),
             "min_seconds": min(values), "median_seconds": statistics.median(values),
             "max_seconds": max(values), "mean_seconds": statistics.mean(values)}
            for (key, phase), values in groups.items()]


def run_benchmark(output: Path | str, *, branches=(10, 100), jobs=(1, 4), repeats=3,
                  seed=20261103, payload_bytes=256, plan_sizes=(100, 1000, 10000)) -> dict:
    """Measure all configured samples and fail on any correctness discrepancy.

    No warm-up is discarded. Timings describe a fresh database/workdir with
    normal SQLite durability and the host's current cache/storage conditions.
    """
    branches = _integers(branches, "branches", 1, 1000)
    jobs = _integers(jobs, "jobs", 1, 32)
    plan_sizes = _integers(plan_sizes, "plan_sizes", 1, 100000)
    _integer(repeats, "repeats", 1, 10)
    _integer(seed, "seed", 0, 2**32 - 1)
    _integer(payload_bytes, "payload_bytes", 0, 65536)
    if sum(2 * value + 1 for value in branches) * len(jobs) * repeats > 100000:
        raise ValueError("execution matrix exceeds 100000 task attempts")
    if sum(plan_sizes) * 3 * repeats > 1000000:
        raise ValueError("planning matrix exceeds 1000000 tasks")
    output = Path(output).absolute()
    # mkdir without exist_ok also rejects symlinks, dangling links and files.
    # Parent creation is intentionally not implicit.
    output.mkdir()
    report = {
        "format": "checkpointflow.benchmark", "format_version": 1,
        "started_at": datetime.now(timezone.utc).isoformat(), "output": str(output),
        "environment": {"python": platform.python_version(), "python_full": sys.version,
                        "python_executable": sys.executable,
                        "implementation": platform.python_implementation(),
                        "platform": platform.platform(), "os_name": os.name,
                        "machine": platform.machine(), "cpu_count": os.cpu_count(),
                        "sqlite": sqlite3.sqlite_version, "checkpointflow": __version__,
                        "timer": "perf_counter", "timer_resolution_seconds": get_clock_info("perf_counter").resolution},
        "source_identity": _source_identity(),
        "parameters": {"branches": list(branches), "jobs": list(jobs), "repeats": repeats,
                       "seed": seed, "payload_bytes": payload_bytes, "plan_sizes": list(plan_sizes)},
        "methodology": {
            "planning": "chain/wide/fan_in; parse, plan (including schema revalidation), digest measured separately; no file admission or IO",
            "execution": "fresh per-sample database/workdir; full admission measured separately, run includes admission/SQLite commits/fsync/thread coordination",
            "query": "single-call timings include open/validation/decode; event_pages traverses all pages at limit17",
            "repetition": "all samples retained in loop order; no warm-up exclusion or fastest-sample selection; OS caches not flushed",
            "scope": "correctness and wall time only; not memory/CPU profiling, isolated disk latency, throughput guarantee or continuous worker utilization",
            "payload": "ASCII SHA256-derived deterministic string bytes, excluding JSON framing",
        },
        "workloads": [], "planning_samples": [], "samples": [],
    }
    scope, scope_started = {"kind": "initialization"}, perf_counter()

    def begin_scope(context: dict) -> None:
        nonlocal scope, scope_started
        scope, scope_started = context, perf_counter()

    def finish_report(status: str) -> None:
        report["summary"] = _summaries(report["samples"], ("branches", "jobs"))
        report["planning_summary"] = _summaries(report["planning_samples"], ("size", "shape"))
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["status"] = status
        _write_json(output / "report.json", report)

    try:
        _planning_samples(plan_sizes, repeats, report["planning_samples"], begin_scope)
        for size in branches:
            begin_scope({"kind": "workload_generation", "branches": size})
            workflow = make_workflow(size, seed, payload_bytes)
            report["workloads"].append({"branches": size, "task_count": len(workflow.tasks),
                                        "edge_count": 2 * size, "digest": workflow_digest(workflow)})
            reference = None
            for worker_count in jobs:
                for repeat in range(1, repeats + 1):
                    relative = f"branches-{size}-jobs-{worker_count}-repeat-{repeat}"
                    begin_scope({"kind": "execution", "branches": size, "jobs": worker_count,
                                 "repeat": repeat, "directory": relative})
                    sample = _sample(output / relative, workflow, size, worker_count, repeat)
                    fingerprints = (sample["result_fingerprint"], sample["artifact_fingerprint"])
                    equivalent = reference is None or fingerprints == reference
                    sample["checks"]["cross_sample_equivalence"] = equivalent
                    report["samples"].append(sample)
                    _require(equivalent, "serial/parallel and repeated results/artifacts equivalent")
                    reference = fingerprints
        begin_scope({"kind": "recovery", "directory": "recovery"})
        report["recovery"] = _recovery(output / "recovery")
    except BaseException as exc:
        report["failure"] = {"scope": scope, "elapsed_seconds": perf_counter() - scope_started,
                             "error": {"type": type(exc).__name__, "message": str(exc)}}
        try:
            finish_report("interrupted" if isinstance(exc, KeyboardInterrupt) else "failed")
        except Exception as save_error:
            exc.add_note(f"Could not save partial benchmark report: {save_error}")
        raise
    finish_report("passed")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new experiment directory; parent must exist")
    parser.add_argument("--branches", type=int, nargs="+", default=[10, 100])
    parser.add_argument("--jobs", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--seed", type=int, default=20261103)
    parser.add_argument("--payload-bytes", type=int, default=256)
    parser.add_argument("--plan-sizes", type=int, nargs="+", default=[100, 1000, 10000])
    options = parser.parse_args(argv)
    try:
        result = run_benchmark(options.output, branches=options.branches, jobs=options.jobs,
                               repeats=options.repeats, seed=options.seed,
                               payload_bytes=options.payload_bytes, plan_sizes=options.plan_sizes)
    except KeyboardInterrupt:
        print(json.dumps({"error": "interrupted; experiment files retained", "type": "KeyboardInterrupt"}),
              file=sys.stderr)
        return 130
    except (ValueError, OSError, RuntimeError) as exc:
        print(json.dumps({"error": str(exc), "type": type(exc).__name__}, ensure_ascii=True), file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=True, allow_nan=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
