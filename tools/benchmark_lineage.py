"""Reproducible lineage query wall times and separately instrumented work.

Generate new, stopped journals through real Journal transitions and deliberately
missing-file operations. No successful artifact or real-user history is invented.
Keep all samples; never overwrite an existing experiment directory.
"""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import sqlite3
import sys
from time import get_clock_info, perf_counter
from unittest.mock import patch

REPOSITORY = Path(__file__).resolve().parents[1]
if str(REPOSITORY) not in sys.path:
    sys.path.insert(0, str(REPOSITORY))

from checkpointflow import __version__, journal as journal_module, lineage as lineage_module
from checkpointflow.journal import Journal
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest
from checkpointflow.operations import execute_operation
from tools.benchmark import _integer, _integers, _json_bytes, _require, _summaries, _write_json


def _identity() -> dict:
    paths = [*sorted((REPOSITORY / "checkpointflow").glob("*.py")),
             Path(__file__).resolve(), REPOSITORY / "tools/benchmark.py"]
    files = {p.relative_to(REPOSITORY).as_posix(): sha256(p.read_bytes()).hexdigest() for p in paths}
    return {"files_sha256": files, "sha256": sha256(_json_bytes(files)).hexdigest()}


def _fixture(directory: Path, unrelated: int, depth: int, tasks: int, attempts: int, seed: int) -> dict:
    directory.mkdir()
    database, work = directory / "journal.sqlite", directory / "absent-work"
    workflow = parse_workflow({"name": f"lineage-cost-{seed}", "tasks": [
        {"id": f"task_{index:04d}", "op": "hash_file", "params": {"path": f"absent/{index:04d}.bin"}}
        for index in range(tasks)
    ]})
    digest = workflow_digest(workflow)
    definition = json.dumps({"workflow": json.loads(canonical_json(workflow)), "workdir": str(work)},
                            ensure_ascii=False, allow_nan=False)
    _write_json(directory / "workflow.json", json.loads(canonical_json(workflow)))
    started = perf_counter()
    with Journal(database) as journal:
        def chain(prefix, size):
            ids = [f"{prefix}-{index:03d}" for index in range(size)]
            journal.initialize_run(ids[0], digest, definition, tuple(t.id for t in workflow.tasks))
            for index, run_id in enumerate(ids):
                for task in workflow.tasks:
                    for _ in range(attempts):
                        number = journal.start_task(run_id, task.id)
                        try:
                            execute_operation(task, work, number, {})
                        except FileNotFoundError:
                            journal.fail_task(run_id, task.id, "FileNotFoundError: benchmark absent input fixture")
                        else:
                            raise RuntimeError("benchmark missing-file fixture unexpectedly succeeded")
                journal.finish_run(run_id, "failed")
                if index + 1 < size:
                    journal.request_cancel(run_id)
                    journal.fork_cancelled_run(run_id, ids[index + 1])
            return ids
        selected = chain("focus", depth)
        for index in range(unrelated):
            suffix = sha256(f"{seed}:{index}".encode("ascii")).hexdigest()[:8]
            chain(f"noise-{index:06d}-{suffix}", 2)
    creation_seconds = perf_counter() - started
    _require(not work.exists(), "queries need no created work directory")
    with Journal(database, read_only=True) as reader:
        connection = reader._db()
        counts = {name: connection.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
                  for name in ("runs", "tasks", "events")}
        counts["forks"] = connection.execute("SELECT COUNT(*) FROM events WHERE kind='run_forked'").fetchone()[0]
        counts["starts"] = connection.execute("SELECT COUNT(*) FROM events WHERE kind='task_started'").fetchone()[0]
        logical = sha256()
        for row in connection.execute("SELECT seq,run_id,kind,task_id,payload_json FROM events ORDER BY seq"):
            logical.update(_json_bytes(list(row)))  # Exclude wall-clock timestamps and absolute workdir.
        plans = {}
        queries = {
            "parents": "SELECT seq,task_id,payload_json FROM events WHERE run_id=? AND kind='run_forked' ORDER BY seq LIMIT 2",
            "children": "SELECT seq,run_id,task_id,payload_json FROM events WHERE kind='run_forked' ORDER BY seq",
            "starts": "SELECT seq,task_id,payload_json FROM events WHERE run_id=? AND kind='task_started' ORDER BY seq",
        }
        for name, query in queries.items():
            plans[name] = [list(row) for row in connection.execute("EXPLAIN QUERY PLAN " + query,
                           () if name == "children" else (selected[-1],))]
    _require(counts["runs"] == depth + 2 * unrelated, "fixture run count")
    _require(counts["forks"] == depth - 1 + unrelated, "fixture fork count")
    _require(counts["starts"] == counts["runs"] * tasks * attempts, "fixture start count")
    return {"database": database, "selected": selected, "digest": digest, "counts": counts,
            "logical_events_sha256": logical.hexdigest(), "creation_seconds": creation_seconds, "query_plans": plans}


# Experimental DDL only: never applied to the source fixture or a user journal.
_INDEX_ARMS = {
    "baseline": None,
    "kind_seq": "CREATE INDEX lineage_bench_kind_seq ON events(kind, seq)",
    "forks_only": "CREATE INDEX lineage_bench_forks_seq ON events(seq) WHERE kind='run_forked'",
}


def _data_identity(connection) -> dict:
    """Hash every fixture table value, including saved definitions and times."""
    digest = sha256()
    for table, order in (("runs", "id COLLATE BINARY"), ("tasks", "run_id COLLATE BINARY, task_id COLLATE BINARY"),
                         ("events", "seq"), ("sqlite_sequence", "name")):
        digest.update(_json_bytes(table))
        for row in connection.execute(f"SELECT * FROM {table} ORDER BY {order}"):
            digest.update(_json_bytes(list(row)))
    schema = [list(row) for row in connection.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE type != 'index' ORDER BY type,name")]
    return {"tables_sha256": digest.hexdigest(), "non_index_schema_sha256": sha256(_json_bytes(schema)).hexdigest(),
            "user_version": connection.execute("PRAGMA user_version").fetchone()[0]}


def _index_copy(source: Path, directory: Path, arm: str) -> tuple[Path, dict]:
    """SQLite backup to a new owned directory; retain it on any failure."""
    ddl = _INDEX_ARMS[arm]
    directory.mkdir()
    database = directory / "journal.sqlite"
    with database.open("xb"):
        pass
    with closing(sqlite3.connect(source.as_uri()+"?mode=ro", uri=True)) as reader, \
            closing(sqlite3.connect(database)) as writer:
        original = _data_identity(reader)
        started = perf_counter()
        reader.backup(writer)
        backup_seconds = perf_counter()-started
        _require(_data_identity(writer) == original, "backup preserves every table value, non-index schema and version")
        before_pages = writer.execute("PRAGMA page_count").fetchone()[0]
        build_seconds = 0.0
        if ddl is not None:
            started = perf_counter()
            writer.execute(ddl)
            writer.commit()
            build_seconds = perf_counter()-started
        _require(_data_identity(writer) == original, "index build preserves every table value, non-index schema and version")
        metadata = {"index_arm": arm, "ddl": ddl, "backup_seconds": backup_seconds, "index_build_seconds": build_seconds,
                    "page_size": writer.execute("PRAGMA page_size").fetchone()[0], "pages_before_index": before_pages,
                    "pages_after_index": writer.execute("PRAGMA page_count").fetchone()[0], "data_identity": original}
    # Plans use the exact production SQL, without hints or ANALYZE.
    with Journal(database, read_only=True) as reader:
        connection = reader._db()
        queries = {
            "parents": ("SELECT seq,task_id,payload_json FROM events WHERE run_id=? AND kind='run_forked' ORDER BY seq LIMIT 2", ("focus-000",)),
            "children": ("SELECT seq,run_id,task_id,payload_json FROM events WHERE kind='run_forked' ORDER BY seq", ()),
            "starts": ("SELECT seq,task_id,payload_json FROM events WHERE run_id=? AND kind='task_started' ORDER BY seq", ("focus-000",)),
            "start_counts": ("SELECT task_id,COUNT(*) AS started FROM events WHERE run_id=? AND kind='task_started' GROUP BY task_id", ("focus-000",)),
        }
        metadata["query_plans"] = {name: [list(row) for row in connection.execute("EXPLAIN QUERY PLAN "+sql, args)]
                                   for name, (sql, args) in queries.items()}
    metadata["database_bytes"] = database.stat().st_size
    metadata["database_sha256"] = sha256(database.read_bytes()).hexdigest()
    metadata["checks"] = {"backup_data_preserved": True, "index_data_preserved": True}
    return database, metadata


def _work(database: Path, run_id: str, limit: int, verify: bool, metrics: dict) -> dict:
    """Instrument a separate real query; never use this call's wall time."""
    original_fork = journal_module._decode_fork_provenance
    original_json = journal_module._decode_json
    def payload_size(value):
        return len(value.encode("utf-8")) if isinstance(value, str) else len(value)
    def decode_fork(value):
        metrics["fork_payload_decodes"] += 1
        metrics["fork_payload_utf8_bytes"] += payload_size(value)
        return original_fork(value)
    def decode_json(value, **kwargs):
        if kwargs.get("unique_keys", False):
            metrics["start_payload_decodes"] += 1
            metrics["start_payload_utf8_bytes"] += payload_size(value)
        return original_json(value, **kwargs)
    def progress():
        metrics["sqlite_progress_callbacks"] += 1
        return 0
    def trace(statement):
        metrics["sql_statements"] += 1
    class MeasuredJournal(Journal):
        def __init__(self, path, *, read_only=False):
            _require(read_only, "instrumented query must be read-only")
            super().__init__(path, read_only=read_only)
            self._db().set_progress_handler(progress, metrics["progress_interval"])
            self._db().set_trace_callback(trace)
    with patch.object(lineage_module, "Journal", MeasuredJournal), \
            patch.object(journal_module, "_decode_fork_provenance", decode_fork), \
            patch.object(journal_module, "_decode_json", decode_json):
        return lineage_module.lineage_run(database, run_id, limit=limit, task_id="task_0000", verify_starts=verify)


def _base(report: dict) -> dict:
    copied = json.loads(json.dumps(report))
    copied.pop("verify_starts", None)
    for run in copied["runs"]:
        run.pop("start_audit", None)
        run["task"].pop("start_audit", None)
    return copied


def _validate(report: dict, fixture: dict, limit: int, tasks: int, attempts: int, verify: bool) -> None:
    ids = fixture["selected"]
    selected = list(reversed(ids))[:limit]
    _require(report["ok"] and [r["run_id"] for r in report["runs"]] == selected, "returned ancestry")
    _require(report["ancestry"] == {"limit": limit, "complete": limit >= len(ids),
             "next_source_run_id": ids[-limit-1] if limit < len(ids) else None}, "ancestry boundary")
    for node, run_id in zip(report["runs"], selected):
        index = ids.index(run_id)
        _require(node["digest"] == fixture["digest"], "fixed definition identity")
        _require(node["status"] == ("failed" if index == len(ids)-1 else "cancelled"), "saved run state")
        _require(node["source_run_id"] == (ids[index-1] if index else None), "source identity")
        _require(node["child_run_id"] == (ids[index+1] if index+1 < len(ids) else None), "child identity")
        _require(node["budget"] == {"attempts": tasks*attempts*(index+1), "inherited_attempts": tasks*attempts*index,
                 "local_starts": tasks*attempts, "inconsistent_tasks": 0}, "inherited and local budget")
        expected_task = {"task_id": "task_0000", "status": "failed", "attempts": attempts*(index+1),
                         "inherited_attempts": attempts*index, "local_starts": attempts,
                         "reused": False, "consistent": True}
        if verify:
            expected_task["start_audit"] = {"checked": attempts, "invalid": 0, "first_issue": None}
        _require(node["task"] == expected_task and node["task_count"] == tasks, "selected task and task count")
        if verify:
            _require(node["start_audit"] == {"checked": tasks*attempts, "invalid": 0,
                     "inconsistent_tasks": 0, "first_issue": None}, "all task start labels")
            _require(node["task"]["start_audit"] == {"checked": attempts, "invalid": 0, "first_issue": None},
                     "selected task start labels")
        else:
            _require("start_audit" not in node and "verify_starts" not in report, "default output unchanged")


def run_benchmark(output: Path | str, *, unrelated=(0,100,1000), depth=4, tasks=3,
                  attempts=2, limits=(1,100), repeats=3, seed=20261115, compare_indexes=False) -> dict:
    if type(compare_indexes) is not bool:
        raise ValueError("compare_indexes must be a boolean")
    unrelated = _integers(unrelated, "unrelated", 0, 5000)
    limits = _integers(limits, "limits", 1, 100)
    _integer(depth, "depth", 1, 100)
    _integer(tasks, "tasks", 1, 100)
    _integer(attempts, "attempts", 1, 10)
    _integer(repeats, "repeats", 1, 10)
    _integer(seed, "seed", 0, 2**32-1)
    if sum(depth+2*n for n in unrelated)*tasks*attempts > 200000:
        raise ValueError("lineage fixture matrix exceeds 200000 local starts")
    output = Path(output).absolute()
    output.mkdir()  # Reject existing files/directories/links; do not create parents.
    report = {"format": "checkpointflow.lineage-benchmark", "format_version": 1, "status": "running",
              "started_at": datetime.now(timezone.utc).isoformat(), "output": str(output),
              "environment": {"python": platform.python_version(), "python_full": sys.version,
                "python_executable": sys.executable, "platform": platform.platform(), "os_name": os.name,
                "machine": platform.machine(), "cpu_count": os.cpu_count(), "sqlite": sqlite3.sqlite_version,
                "checkpointflow": __version__, "timer": "perf_counter", "timer_resolution_seconds": get_clock_info("perf_counter").resolution},
              "parameters": {"unrelated": list(unrelated), "depth": depth, "tasks": tasks, "attempts": attempts,
                "limits": list(limits), "repeats": repeats, "seed": seed},
              "method": {"fixture": "real Journal transitions and deliberately absent hash_file operations; no successful artifacts; stopped before queries",
                "wall_time": "unmodified public lineage_run including connection/schema/decode; no instrumentation; all samples retained",
                "work": "separate query with temporary Journal/decoder wrappers; progress interval100 on primary read connection after open, excludes temporary schema-reference connection; callbacks are not physical IO/row counts or exact opcode counts",
                "payload": "count decoder calls including repeated parent/global fork decoding; UTF8 bytes at decoder entry, not SQLite storage/page reads",
                "order": "limits in order, paired modes alternate each repetition; plain query then instrumented query; OS caches not flushed, no discarded warm-ups",
                "scope": "node limit is not SQL/payload bound; no memory/throughput guarantee; instrumentation does not time production speed; no source/index/schema change"},
              "fixtures": [], "samples": []}
    if compare_indexes:
        report["format_version"] = 2
        report["parameters"]["compare_indexes"] = True
        report["method"].update(
            copies="each arm uses a fresh SQLite backup of the same stopped fixture; only candidate DDL differs; source and query copies retain their bytes",
            indexes="baseline, events(kind,seq), partial events(seq) WHERE kind='run_forked'; build outside query timings; no hints or ANALYZE; table/non-index schema/version hashes compared",
            order="limits in order; modes alternate each repeat; index arm order rotates by repetition; plain then separate instrumented query per arm; all samples retained, no cache flushing or warm-up exclusion",
            equivalence="exact complete report hash across arms and repetitions for each mode/limit; normalized report across modes and scales; all unrelated fork payloads still decoded",
            scope="stopped read workload only; added pages and build time are not live write cost, memory, physical IO or throughput; candidate DDL is experimental, production schema/indexes unchanged")
    summary_keys = ("unrelated", "limit", "verify_starts") + (("index_arm",) if compare_indexes else ())
    scope, since = {"kind": "source_identity"}, perf_counter()
    def begin(context):
        nonlocal scope, since
        scope, since = context, perf_counter()
    def finish(status):
        report["status"] = status
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["summary"] = _summaries([s for s in report["samples"] if s["status"] == "passed"], summary_keys)
        _write_json(output / "report.json", report)
    try:
        report["source_identity"] = _identity()
        reference, exact_reference = {}, {}
        for size in unrelated:
            begin({"kind": "fixture", "unrelated": size})
            fixture = _fixture(output/f"unrelated-{size}", size, depth, tasks, attempts, seed)
            record = {k: v for k,v in fixture.items() if k != "database"}
            record["unrelated"] = size
            report["fixtures"].append(record)
            before = sha256(fixture["database"].read_bytes()).hexdigest()
            databases = {"source": fixture["database"]}
            if compare_indexes:
                databases = {}
                record["index_copies"] = []
                for arm in _INDEX_ARMS:
                    begin({"kind": "index_build", "unrelated": size, "index_arm": arm})
                    database, metadata = _index_copy(fixture["database"], fixture["database"].parent/arm, arm)
                    databases[arm] = database
                    record["index_copies"].append(metadata)
            for limit in limits:
                for repeat in range(1,repeats+1):
                    for verify in ((False,True) if repeat%2 else (True,False)):
                        arms = list(databases)
                        offset = (repeat-1) % len(arms)
                        for arm in arms[offset:]+arms[:offset]:
                            context = {"kind": "query", "unrelated": size, "limit": limit, "repeat": repeat, "verify_starts": verify}
                            if compare_indexes:
                                context["index_arm"] = arm
                            begin(context)
                            started = perf_counter()
                            result = lineage_module.lineage_run(databases[arm], fixture["selected"][-1], limit=limit,
                                                                task_id="task_0000", verify_starts=verify)
                            seconds = perf_counter()-started
                            sample = {"unrelated": size, "limit": limit, "repeat": repeat, "verify_starts": verify,
                                      "status": "measured", "timings_seconds": {"lineage": seconds}}
                            if compare_indexes:
                                sample["index_arm"] = arm
                            report["samples"].append(sample)
                            exact = sha256(_json_bytes(result)).hexdigest()
                            _require(exact_reference.get((limit,verify),exact) == exact, "index arms and repetitions preserve exact report")
                            exact_reference[limit,verify] = exact
                            _validate(result, fixture, limit, tasks, attempts, verify)
                            normalized = sha256(_json_bytes(_base(result))).hexdigest()
                            _require(reference.get(limit,normalized) == normalized, "both modes and repetitions agree")
                            reference[limit] = normalized
                            metrics = {"progress_interval": 100, "sqlite_progress_callbacks": 0, "sql_statements": 0,
                                       "fork_payload_decodes": 0, "fork_payload_utf8_bytes": 0,
                                       "start_payload_decodes": 0, "start_payload_utf8_bytes": 0}
                            sample["work"] = metrics
                            instrumented = _work(databases[arm], fixture["selected"][-1], limit, verify, metrics)
                            _require(instrumented == result, "instrumentation preserves exact report")
                            nodes = min(limit,depth)
                            _require(metrics["fork_payload_decodes"] >= fixture["counts"]["forks"], "all fork payloads including unrelated sources are decoded")
                            _require(metrics["start_payload_decodes"] == (nodes*tasks*attempts if verify else 0), "start decoding is opt-in and scoped")
                            sample.update(status="passed", result_sha256=exact,
                                          normalized_sha256=normalized, returned_nodes=nodes,
                                          checks={"expected_ancestry_budget": True, "cross_mode_equivalence": True, "instrumented_equivalence": True,
                                                  "full_fork_decode_lower_bound": True, "opt_in_start_decode_count": True})
                            if compare_indexes:
                                sample["checks"]["index_arm_equivalence"] = True
            _require(sha256(fixture["database"].read_bytes()).hexdigest() == before, "query preserves database bytes")
            record["read_only_bytes_preserved"] = True
            if compare_indexes:
                for metadata in record["index_copies"]:
                    database = databases[metadata["index_arm"]]
                    _require(sha256(database.read_bytes()).hexdigest() == metadata["database_sha256"], "queries preserve index copy bytes")
                    metadata["checks"]["query_bytes_preserved"] = True
    except BaseException as exc:
        report["failure"] = {"scope": scope, "elapsed_seconds": perf_counter()-since,
                             "error": {"type": type(exc).__name__, "message": str(exc)}}
        try:
            finish("interrupted" if isinstance(exc,KeyboardInterrupt) else "failed")
        except Exception as save_error:
            exc.add_note(f"Could not save partial lineage benchmark: {save_error}")
        raise
    finish("passed")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,required=True,help="new experiment directory; parent must exist")
    parser.add_argument("--unrelated",type=int,nargs="+",default=[0,100,1000],help="numbers of unrelated two-run families")
    parser.add_argument("--depth",type=int,default=4)
    parser.add_argument("--tasks",type=int,default=3)
    parser.add_argument("--attempts",type=int,default=2)
    parser.add_argument("--limits",type=int,nargs="+",default=[1,100])
    parser.add_argument("--repeats",type=int,default=3)
    parser.add_argument("--seed",type=int,default=20261115)
    parser.add_argument("--compare-indexes",action="store_true",help="compare baseline and experimental indexes on stopped copies; never index the source")
    args = parser.parse_args(argv)
    try:
        result = run_benchmark(args.output, unrelated=args.unrelated,depth=args.depth,tasks=args.tasks,
                               attempts=args.attempts,limits=args.limits,repeats=args.repeats,seed=args.seed,compare_indexes=args.compare_indexes)
    except KeyboardInterrupt:
        print(json.dumps({"error":"interrupted; experiment files retained","type":"KeyboardInterrupt"}),file=sys.stderr)
        return 130
    except (ValueError,OSError,RuntimeError,sqlite3.Error) as exc:
        print(json.dumps({"error":str(exc),"type":type(exc).__name__},ensure_ascii=True),file=sys.stderr)
        return 2
    print(json.dumps(result,ensure_ascii=True,allow_nan=False,sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
