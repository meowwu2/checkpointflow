"""Command line entry point."""

import argparse
import json
from pathlib import Path
import sys

from . import __version__
from .attempts import report_attempts
from .backup import backup_journal
from .baseline import capture_inputs
from .catalog import list_failures, list_runs
from .copying import FileCopyError, FileCopyInterrupted, copy_files
from .copycheck import check_copy, load_copy_report
from .diagnostics import diagnose_run
from .exporting import export_run
from .filecheck import verify_files
from .forking import ForkPreflightError, fork_cancelled_run, fork_mapped_run
from .integrity import check_run, preflight_mapped_run, preflight_run
from .journal import Journal, JournalError
from .lineage import lineage_run
from .manifest import build_manifest
from .locking import RunLockedError
from .model import WorkflowError, canonical_json, load_workflow, workflow_digest
from .runner import ResumePreflightError, cancel_run, inspect_run, resume_run, run_workflow, validate_workflow


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="checkpointflow")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command")
    planning = commands.add_parser("plan", help="validate a workflow without executing it")
    planning.add_argument("workflow", type=Path)
    planning.add_argument("--workdir", type=Path, default=Path(".checkpointflow/work"))
    planning.add_argument("--jobs", type=int, default=1, help="validate for 1-32 concurrent operations (default: 1)")
    baseline = commands.add_parser("baseline", help="capture selected inputs into a new workflow JSON")
    baseline.description = (
        "Read selected hash_file inputs and emit a runnable workflow only after all captures succeed. "
        "No tasks or journals are created. Existing expected values must match unless replacement "
        "is explicit. Per-file observations are not a cross-file snapshot or execution history."
    )
    baseline.add_argument("workflow", type=Path)
    baseline.add_argument("--workdir", type=Path, default=Path(".checkpointflow/work"))
    baseline.add_argument("--task", action="append", required=True, help="hash_file task to capture; repeat for each input")
    baseline.add_argument("--replace-expected", action="store_true", help="explicitly replace selected expected values in the new output")
    running = commands.add_parser("run", help="start a new durable run")
    running.add_argument("workflow", type=Path)
    running.add_argument("--workdir", type=Path, default=Path(".checkpointflow/work"))
    running.add_argument("--run-id")
    running.add_argument("--db", type=Path, default=Path(".checkpointflow/journal.sqlite"))
    running.add_argument("--jobs", type=int, default=1, help="run 1-32 operations in bounded waves (default: 1)")
    backup = commands.add_parser("backup", help="create a consistent standalone copy of the whole journal")
    backup.add_argument("--db", type=Path, default=Path(".checkpointflow/journal.sqlite"))
    backup.add_argument("--output", type=Path, required=True)
    catalog = commands.add_parser("runs", help="list stored run identities and statuses in bounded pages")
    catalog.description = (
        "Read run metadata in BINARY identity order, not chronology. Pages use independent snapshots; "
        "new identities and status changes prevent a fixed inventory guarantee. "
        "The limit bounds returned rows, not bytes or all SQL scans. "
        "Stored running status does not prove an active executor; cancellation intent is separate."
    )
    catalog.add_argument("--db", type=Path, default=Path(".checkpointflow/journal.sqlite"))
    catalog.add_argument("--limit", type=int, default=100, help="return 1-1000 runs (default: 100)")
    catalog.add_argument("--after", help="exclusive identity boundary; carry page.next_after with the same status")
    catalog.add_argument("--status", metavar="STATUS",
                         help="filter stored running, succeeded, failed or cancelled status")
    failures = commands.add_parser("failures", help="locate current failed task checkpoints across runs")
    failures.description = (
        "Read current failed checkpoints, not historical failures, in BINARY run/task order. "
        "Pages use independent snapshots; counters include inherited attempts. "
        "Error prefixes are limited characters; row limits do not bound all SQL scans or identity bytes."
    )
    failures.add_argument("--db", type=Path, default=Path(".checkpointflow/journal.sqlite"))
    failures.add_argument("--limit", type=int, default=100, help="return 1-1000 failed tasks (default: 100)")
    failures.add_argument("--after-run", help="exclusive run/task boundary; requires --after-task")
    failures.add_argument("--after-task", help="exclusive run/task boundary; requires --after-run")
    failures.add_argument("--run-status", help="filter saved running, succeeded, failed or cancelled run status")
    failures.add_argument("--error-limit", type=int, default=500, help="return up to 1-4096 error characters (default: 500)")
    forking = commands.add_parser("fork", help="create a new run from verified cancelled checkpoints")
    forking.add_argument("source_run_id")
    forking.add_argument("--run-id", required=True, help="new run identity; attempts are inherited")
    forking.add_argument("--db", type=Path, default=Path(".checkpointflow/journal.sqlite"))
    forking.add_argument("--workdir", type=Path,
                         help="explicitly map a new identity to this verified existing directory")
    copy_check = commands.add_parser("check-copy", help="read-only comparison of a saved copy report and an explicit directory")
    copy_check.description = (
        "Compare target/staging fingerprints declared by a saved v1 copy report; metadata is not ownership proof. "
        "Enumerate bounded entries without following links; do not resume, overwrite or remove anything."
    )
    copy_check.add_argument("report", type=Path, help="UTF-8 copy JSON or stderr envelope, at most 8 MiB")
    copy_check.add_argument("--workdir", type=Path, required=True, help="existing directory to inspect, chosen explicitly")
    copy_check.add_argument("--max-entries", type=int, default=1000, help="scan at most 1-10000 directory entries (default: 1000)")
    for name, help_text in (
        ("resume", "continue a stored run after failure or interruption"),
        ("cancel", "request durable cancellation at a safe execution boundary"),
        ("inspect", "show persisted task states"),
        ("diagnose", "explain persisted task blockers and retry budgets"),
        ("attempts", "show a bounded history of attempts for one task"),
        ("lineage", "audit inherited and local attempt budgets along a bounded ancestry"),
        ("events", "show the execution journal in sequence order"),
        ("check", "verify recorded output artifacts without changing the run"),
        ("preflight", "compare recorded input and output fingerprints without resuming the run"),
        ("manifest", "inventory recorded file fingerprints without accessing the work directory"),
        ("verify-files", "check explicit successful task file versions in an existing candidate directory"),
        ("copy-files", "copy explicit successful file versions to a new directory without overwriting"),
        ("export", "export one consistent run definition, checkpoints and history as JSON"),
    ):
        command = commands.add_parser(name, help=help_text)
        command.add_argument("run_id")
        command.add_argument("--db", type=Path, default=Path(".checkpointflow/journal.sqlite"))
        if name == "resume":
            command.add_argument("--jobs", type=int, default=1, help="resume with 1-32 concurrent operations (default: 1)")
            command.add_argument("--preflight", action="store_true",
                                 help="require recorded file fingerprints to match before resuming")
        if name == "events":
            command.add_argument("--limit", type=int, help="return a bounded page of 1-1000 events")
            command.add_argument("--after", type=int, help="read events after this global sequence (requires --limit)")
            command.add_argument("--through", type=int, help="keep the first page's sequence ceiling (requires --limit)")
        elif name == "lineage":
            command.description = (
                "Read a single read-only snapshot without run locks, task results, file access or migration. "
                "The limit bounds ancestor nodes, not whole-history SQL scans or payload bytes."
            )
            command.add_argument("--limit", type=int, default=20,
                                 help="return 1-100 ancestry nodes (default: 20)")
            command.add_argument("--task", help="include inherited and local budget details for one task")
            command.add_argument("--verify-starts", action="store_true",
                                 help="stream local start payloads and verify consecutive lifetime attempt labels")
        elif name == "preflight":
            command.add_argument("--workdir", type=Path,
                                 help="preview evidence in an existing target directory; does not change resume")
        elif name == "copy-files":
            command.add_argument("--task", action="append", required=True, help="choose successful file versions by task id")
            command.add_argument("--workdir", type=Path, required=True, help="existing source directory")
            command.add_argument("--output", type=Path, required=True, help="new output directory; parent must exist")
        elif name == "verify-files":
            command.add_argument("--task", action="append", required=True, help="choose successful checkpoint versions by task id")
            command.add_argument("--workdir", type=Path, required=True, help="existing candidate directory; no files are copied")
        elif name == "manifest":
            command.add_argument("--task", action="append", help="select a file task; repeat for up to 1000 tasks")
        elif name == "attempts":
            command.add_argument("--task", required=True, help="task identifier within the run")
            command.add_argument("--limit", type=int, default=100, help="return 1-1000 attempts (default: 100)")
            command.add_argument("--after", type=int, default=0, help="read attempts whose start sequence is after this value")
            command.add_argument("--through", type=int, help="keep the first page's event sequence ceiling")
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 0
    try:
        if args.command == "events" and args.limit is None and (
            args.after is not None or args.through is not None
        ):
            raise WorkflowError("events --after and --through require --limit")
        if args.command == "plan":
            workflow = load_workflow(args.workflow)
            result = {"name": workflow.name, "digest": workflow_digest(workflow),
                      "order": [task.id for task in validate_workflow(workflow, args.workdir, jobs=args.jobs)]}
            if args.jobs != 1:
                result["jobs"] = args.jobs
        elif args.command == "baseline":
            captured = capture_inputs(load_workflow(args.workflow), args.workdir, tuple(args.task),
                                      replace_expected=args.replace_expected)
            result = json.loads(canonical_json(captured))
        elif args.command == "run":
            result = run_workflow(load_workflow(args.workflow), args.db, args.workdir, args.run_id, jobs=args.jobs)
        elif args.command == "runs":
            result = list_runs(args.db, limit=args.limit, after=args.after, status=args.status)
        elif args.command == "failures":
            if (args.after_run is None) != (args.after_task is None):
                raise WorkflowError("failures --after-run and --after-task must be supplied together")
            after = None if args.after_run is None else (args.after_run, args.after_task)
            result = list_failures(args.db, limit=args.limit, after=after,
                                   run_status=args.run_status, error_limit=args.error_limit)
        elif args.command == "fork":
            result = (fork_cancelled_run(args.db, args.source_run_id, args.run_id) if args.workdir is None
                      else fork_mapped_run(args.db, args.source_run_id, args.run_id, args.workdir))
        elif args.command == "resume":
            result = resume_run(args.db, args.run_id, jobs=args.jobs, preflight=args.preflight)
        elif args.command == "cancel":
            result = cancel_run(args.db, args.run_id)
        elif args.command == "check":
            result = check_run(args.db, args.run_id)
        elif args.command == "preflight":
            result = (preflight_run(args.db, args.run_id) if args.workdir is None
                      else preflight_mapped_run(args.db, args.run_id, args.workdir))
        elif args.command == "diagnose":
            result = diagnose_run(args.db, args.run_id)
        elif args.command == "lineage":
            result = lineage_run(args.db, args.run_id, limit=args.limit, task_id=args.task,
                                 verify_starts=args.verify_starts)
        elif args.command == "attempts":
            result = report_attempts(args.db, args.run_id, args.task,
                                     limit=args.limit, after=args.after, through=args.through)
        elif args.command == "backup":
            result = backup_journal(args.db, args.output)
        elif args.command == "check-copy":
            result = check_copy(load_copy_report(args.report), args.workdir, max_entries=args.max_entries)
        elif args.command == "copy-files":
            result = copy_files(args.db, args.run_id, args.workdir, args.output, task_ids=tuple(args.task))
        elif args.command == "verify-files":
            result = verify_files(args.db, args.run_id, args.workdir, task_ids=tuple(args.task))
        elif args.command == "manifest":
            result = build_manifest(args.db, args.run_id, task_ids=None if args.task is None else tuple(args.task))
        elif args.command == "export":
            result = export_run(args.db, args.run_id)
        else:
            if not args.db.is_file():
                raise WorkflowError(f"journal does not exist: {args.db}")
            with Journal(args.db, read_only=True) as journal:
                if args.command == "inspect":
                    result = inspect_run(journal, args.run_id)
                elif args.limit is not None:
                    result = journal.event_page(
                        args.run_id, limit=args.limit,
                        after=0 if args.after is None else args.after, through=args.through,
                    )
                else:
                    result = {"run_id": args.run_id, "events": journal.events(args.run_id)}
        print(json.dumps(result, ensure_ascii=True, allow_nan=False, indent=2))
        if args.command in ("check", "preflight", "lineage", "verify-files", "check-copy"):
            return 0 if result["ok"] else 1
        if args.command in ("run", "resume") and result.get("status") == "cancelled":
            return 130
        return 1 if args.command in ("run", "resume") and result.get("status") == "failed" else 0
    except (FileCopyError, FileCopyInterrupted) as exc:
        print(json.dumps({"error": str(exc), "type": type(exc).__name__, "copy": exc.report},
                         ensure_ascii=True, allow_nan=False), file=sys.stderr)
        return 130 if isinstance(exc, FileCopyInterrupted) else 1
    except (ResumePreflightError, ForkPreflightError) as exc:
        print(json.dumps({"error": str(exc), "type": type(exc).__name__, "preflight": exc.report},
                         ensure_ascii=True, allow_nan=False), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print(json.dumps({"error": "interrupted", "type": "KeyboardInterrupt"}), file=sys.stderr)
        return 130
    except (WorkflowError, JournalError, RunLockedError, OSError, ValueError, TypeError, RecursionError) as exc:
        print(json.dumps({"error": str(exc), "type": type(exc).__name__}, ensure_ascii=True),
              file=sys.stderr)
        return 2
