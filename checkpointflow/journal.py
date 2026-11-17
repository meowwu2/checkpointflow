"""Transactional SQLite checkpoints and an append-only execution event log.

The runner owns the operating-system lock for a run. SQLite transactions also
guard each state transition, so even separate Journal connections cannot start
the same task twice or commit task state without its corresponding event.
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import datetime, timezone
import json
import math
import re
from pathlib import Path, PurePosixPath, PureWindowsPath
import sqlite3
import stat
import time
from typing import Iterator


class JournalError(RuntimeError):
    """A checkpoint could not be read or a journal transition was rejected."""


class RunCancellationRequested(JournalError):
    """A persisted cancellation prevents further execution of this run."""


_SCHEMA_VERSION = 3
_ADD_RETRY_DEADLINE = "ALTER TABLE tasks ADD COLUMN retry_not_before REAL"
_RUNS_V3 = """CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    workflow_digest TEXT NOT NULL,
    workflow_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'cancelled')),
    cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK (cancel_requested IN (0, 1))
)"""
_SCHEMA = (
    """CREATE TABLE runs (
        id TEXT PRIMARY KEY,
        workflow_digest TEXT NOT NULL,
        workflow_json TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed'))
    )""",
    """CREATE TABLE tasks (
        run_id TEXT NOT NULL REFERENCES runs(id),
        task_id TEXT NOT NULL,
        position INTEGER NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
        attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
        result_json TEXT,
        error TEXT,
        PRIMARY KEY (run_id, task_id),
        UNIQUE (run_id, position)
    )""",
    """CREATE TABLE events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT NOT NULL REFERENCES runs(id),
        kind TEXT NOT NULL,
        task_id TEXT,
        payload_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY (run_id, task_id) REFERENCES tasks(run_id, task_id)
    )""",
    "CREATE INDEX events_run_seq ON events(run_id, seq)",
)


def _encode_json(value: object) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise JournalError(f"Value is not JSON serializable: {exc}") from exc


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON object field")
        result[key] = value
    return result


def _decode_json(value: str, *, unique_keys: bool = False) -> object:
    try:
        return json.loads(value, parse_constant=_reject_json_constant,
                          object_pairs_hook=_unique_json_object if unique_keys else None)
    except (TypeError, ValueError, RecursionError) as exc:
        raise JournalError(f"Invalid JSON in journal: {exc}") from exc


def _validate_mapping_roots(value: object) -> dict:
    if not isinstance(value, dict) or set(value) != {"source_workdir", "target_workdir"}:
        raise JournalError("Invalid mapped fork provenance")
    for root in value.values():
        if (not isinstance(root, str) or not root or "\0" in root
                or not (PurePosixPath(root).is_absolute() or PureWindowsPath(root).is_absolute())):
            raise JournalError("Invalid mapped fork work directory")
    return value


def _decode_fork_provenance(value: str) -> dict:
    """Decode exact v1 same-root or v2 explicitly mapped fork provenance."""
    payload = _decode_json(value)
    required = {"format_version", "source_run_id", "attempt_policy",
                "reused_tasks", "inherited_attempts"}
    if isinstance(payload, dict) and type(payload.get("format_version")) is int and payload["format_version"] == 2:
        required = required | {"mapping"}
    if not isinstance(payload, dict) or set(payload) != required:
        raise JournalError("Invalid fork provenance in journal")
    reused = payload["reused_tasks"]
    inherited = payload["inherited_attempts"]
    if (type(payload["format_version"]) is not int or payload["format_version"] not in (1, 2)
            or not isinstance(payload["source_run_id"], str) or not payload["source_run_id"]
            or payload["attempt_policy"] != "inherit"
            or not isinstance(reused, list)
            or any(not isinstance(task_id, str) or not task_id for task_id in reused)
            or len(reused) != len(set(reused))
            or not isinstance(inherited, dict)
            or any(not isinstance(task_id, str) or not task_id
                   or type(attempts) is not int or attempts < 0
                   for task_id, attempts in inherited.items())
            or not set(reused) <= set(inherited)):
        raise JournalError("Invalid fork provenance in journal")
    if payload["format_version"] == 2:
        _validate_mapping_roots(payload["mapping"])
    return payload



def _read_lineage_starts(connection: sqlite3.Connection, run_id: str, tasks: dict,
                         fork: dict | None) -> tuple[dict, dict]:
    """Stream local start labels within the caller's existing snapshot.

    Keep a count and first issue per task, never a whole event history. Invalid
    payload/ordinal evidence is reported without echoing arbitrary payloads.
    """
    inherited = {} if fork is None else fork["payload"]["inherited_attempts"]
    reused = set() if fork is None else set(fork["payload"]["reused_tasks"])
    starts, audits = {}, {}
    for row in connection.execute(
        "SELECT seq, task_id, payload_json FROM events "
        "WHERE run_id = ? AND kind = 'task_started' ORDER BY seq", (run_id,),
    ):
        task_id = row["task_id"]
        if task_id not in tasks:
            raise JournalError("Local task starts do not match lineage checkpoints")
        starts[task_id] = starts.get(task_id, 0) + 1
        expected = inherited.get(task_id, 0) + starts[task_id]
        audit = audits.setdefault(task_id, {"checked": 0, "invalid": 0, "first_issue": None})
        audit["checked"] += 1
        number, reason = None, None
        try:
            payload = _decode_json(row["payload_json"], unique_keys=True)
        except JournalError:
            reason = "invalid_payload"
        else:
            if not isinstance(payload, dict):
                reason = "invalid_payload"
            elif type(payload.get("attempt")) is not int or payload["attempt"] < 1:
                reason = "invalid_attempt"
            else:
                number = payload["attempt"]
                if number != expected:
                    reason = "attempt_mismatch"
        if fork is not None and row["seq"] <= fork["seq"]:
            reason = "before_fork"
        elif task_id in reused:
            reason = "reused_task_started"
        if reason is not None:
            audit["invalid"] += 1
            if audit["first_issue"] is None:
                audit["first_issue"] = {"seq": row["seq"], "task_id": task_id, "reason": reason,
                                        "expected_attempt": expected, "observed_attempt": number}
    return starts, audits


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"Non-finite JSON number: {value}")


def _timestamp(value: object, label: str) -> float:
    try:
        if type(value) not in (int, float):
            raise ValueError("expected a number")
        converted = float(value)
        if not math.isfinite(converted) or converted < 0:
            raise ValueError("expected a finite nonnegative number")
        return converted
    except (ValueError, OverflowError) as exc:
        raise JournalError(f"{label} must be a finite nonnegative number") from exc


def _normalized_create(statement: str) -> tuple[str, ...]:
    """Normalize whitespace/identifier quoting while preserving SQL literals."""
    tokens = re.findall(
        r"--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|"
        r"`(?:``|[^`])*`|\[[^\]]*\]|[A-Za-z_][A-Za-z_0-9]*|\d+|[^\s]",
        statement, re.DOTALL,
    )
    normalized = []
    for token in tokens:
        if token.startswith(("--", "/*")) or token == ";":
            continue
        if token.startswith("'"):
            normalized.append(token)
        elif token.startswith(('"', '`')):
            normalized.append(token[1:-1].replace(token[0] * 2, token[0]).lower())
        elif token.startswith("["):
            normalized.append(token[1:-1].lower())
        else:
            normalized.append(token.lower())
    return tuple(normalized)


def _table_metadata(connection: sqlite3.Connection, name: str) -> tuple:
    """Read structural signatures without depending on constraint/index order."""
    table = connection.execute(
        "SELECT type FROM main.sqlite_master WHERE name = ?", (name,)
    ).fetchone()
    columns = tuple(tuple(row) for row in connection.execute(f"PRAGMA main.table_info('{name}')"))
    foreign_keys: dict[int, list[tuple]] = {}
    for row in connection.execute(f"PRAGMA main.foreign_key_list('{name}')"):
        foreign_keys.setdefault(row[0], []).append(tuple(row)[1:])
    constraints = tuple(sorted(tuple(sorted(rows)) for rows in foreign_keys.values()))
    indexes = {}
    for row in connection.execute(f"PRAGMA main.index_list('{name}')"):
        index_name = row[1]
        # Index names come from the database; parameterized pragma functions
        # avoid interpolating user-controlled SQL identifiers.
        fields = tuple(tuple(field)[1:] for field in connection.execute(
            "SELECT * FROM pragma_index_info(?) ORDER BY seqno", (index_name,)
        ))
        indexes[index_name] = (row[2], row[3], row[4], fields)
    return table[0] if table is not None else None, columns, constraints, indexes


class Journal:
    """Open or create a durable checkpoint journal at ``path``.

    Journal instances are intended to be used in a single thread. Separate
    connections coordinate through SQLite's write lock and a five-second busy
    timeout. A runner must hold its run lock across command execution as well.
    ``read_only=True`` opens an existing journal without creating or upgrading
    its schema, and rejects all state transitions.
    """

    def __init__(self, path: Path | str, *, read_only: bool = False):
        self.path = Path(path)
        self._read_only = read_only
        self._connection: sqlite3.Connection | None = None
        try:
            if read_only:
                self._connection = sqlite3.connect(
                    self.path.resolve().as_uri() + "?mode=ro",
                    uri=True, isolation_level=None, timeout=5,
                )
            else:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                self._connection = sqlite3.connect(str(self.path), isolation_level=None, timeout=5)
            self._connection.row_factory = sqlite3.Row
            if read_only:
                self._connection.execute("PRAGMA query_only = ON")
                version = self._connection.execute("PRAGMA user_version").fetchone()[0]
                if version not in (1, 2, _SCHEMA_VERSION):
                    raise JournalError(
                        f"Cannot open journal read-only: schema version {version}; "
                        "expected 1, 2 or 3"
                    )
                return
            self._connection.execute("PRAGMA foreign_keys = OFF")
            try:
                with self._transaction() as connection:
                    version = connection.execute("PRAGMA user_version").fetchone()[0]
                    if version > _SCHEMA_VERSION:
                        raise JournalError(
                            f"Journal schema version {version} is newer than supported version {_SCHEMA_VERSION}"
                        )
                    if version == 0:
                        for position, statement in enumerate(_SCHEMA):
                            connection.execute(_RUNS_V3 if position == 0 else statement)
                        connection.execute(_ADD_RETRY_DEADLINE)
                        connection.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")
                    elif version in (1, 2, _SCHEMA_VERSION):
                        self.validate_schema()
                        if version in (1, 2):
                            legacy_sql = connection.execute(
                                "SELECT sql FROM main.sqlite_master WHERE name = 'runs'"
                            ).fetchone()[0]
                            if _normalized_create(legacy_sql) != _normalized_create(_SCHEMA[0]):
                                raise JournalError("Cannot migrate journal with unsupported legacy runs definition")
                            incompatible = connection.execute(
                                "SELECT name FROM main.sqlite_master WHERE type IN ('trigger', 'view') "
                                "OR (type = 'index' AND tbl_name = 'runs' AND sql IS NOT NULL) LIMIT 1"
                            ).fetchone()
                            if incompatible:
                                raise JournalError(f"Cannot migrate journal with dependent schema object {incompatible[0]!r}")
                            if version == 1:
                                connection.execute(_ADD_RETRY_DEADLINE)
                            connection.execute(_RUNS_V3.replace("CREATE TABLE runs", "CREATE TABLE _checkpointflow_runs_v3", 1))
                            connection.execute(
                                "INSERT INTO _checkpointflow_runs_v3 (id,workflow_digest,workflow_json,status) "
                                "SELECT id,workflow_digest,workflow_json,status FROM runs"
                            )
                            connection.execute("DROP TABLE runs")
                            connection.execute("ALTER TABLE _checkpointflow_runs_v3 RENAME TO runs")
                            if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
                                raise JournalError("Foreign key violations prevent journal migration")
                            connection.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")
                    else:
                        raise JournalError(f"Unsupported journal schema version {version}")
            finally:
                self._connection.execute("PRAGMA foreign_keys = ON")
            # Physical connection configuration is separate from the atomic
            # migration. Invalid schemas or failed ALTER/version writes never
            # switch the source's journal mode.
            deadline = time.monotonic() + 5
            while True:
                try:
                    self._connection.execute("PRAGMA journal_mode = WAL")
                    break
                except sqlite3.OperationalError as exc:
                    if (getattr(exc, "sqlite_errorcode", None) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                            or time.monotonic() >= deadline):
                        raise
                    time.sleep(0.01)
            self._connection.execute("PRAGMA synchronous = FULL")
        except (OSError, sqlite3.Error, JournalError) as exc:
            self.close()
            if isinstance(exc, JournalError):
                raise
            raise JournalError(f"Cannot open journal {self.path}: {exc}") from exc
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> Journal:
        self._db()
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the database; calling this more than once is safe."""
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def _db(self) -> sqlite3.Connection:
        if self._connection is None:
            raise JournalError("Journal is closed")
        return self._connection

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        if self._read_only:
            raise JournalError("Journal is read-only")
        connection = self._db()
        try:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
                connection.commit()
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Journal transaction failed: {exc}") from exc

    @staticmethod
    def _run(connection: sqlite3.Connection, run_id: str) -> sqlite3.Row:
        row = connection.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if row is None:
            raise JournalError(f"Unknown run: {run_id}")
        return row

    @staticmethod
    def _cancel_requested(row: sqlite3.Row) -> bool:
        if "cancel_requested" not in row.keys():
            return False
        value = row["cancel_requested"]
        if type(value) is not int or value not in (0, 1):
            raise JournalError("Invalid cancellation flag in journal")
        return bool(value)

    @staticmethod
    def _guard_cancellation(row: sqlite3.Row) -> None:
        if row["status"] == "cancelled" or Journal._cancel_requested(row):
            raise RunCancellationRequested(f"Cancellation requested for run {row['id']!r}")

    @staticmethod
    def _task(connection: sqlite3.Connection, run_id: str, task_id: str) -> sqlite3.Row:
        Journal._run(connection, run_id)
        row = connection.execute(
            "SELECT * FROM tasks WHERE run_id = ? AND task_id = ?", (run_id, task_id)
        ).fetchone()
        if row is None:
            raise JournalError(f"Unknown task {task_id!r} in run {run_id!r}")
        return row

    @staticmethod
    def _event(
        connection: sqlite3.Connection,
        run_id: str,
        kind: str,
        task_id: str | None = None,
        payload: object = None,
    ) -> None:
        connection.execute(
            "INSERT INTO events (run_id, kind, task_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
            (run_id, kind, task_id, _encode_json(payload), datetime.now(timezone.utc).isoformat()),
        )

    def _acknowledge_cancel(self, connection: sqlite3.Connection, run_id: str) -> bool:
        run = self._run(connection, run_id)
        if run["status"] in ("succeeded", "cancelled") or not self._cancel_requested(run):
            return False
        if connection.execute(
            "SELECT 1 FROM tasks WHERE run_id = ? AND status = 'running' LIMIT 1", (run_id,)
        ).fetchone():
            raise JournalError("Cannot acknowledge cancellation while tasks are running")
        connection.execute("UPDATE runs SET status = 'cancelled', cancel_requested = 0 WHERE id = ?", (run_id,))
        connection.execute("UPDATE tasks SET retry_not_before = NULL WHERE run_id = ?", (run_id,))
        self._event(connection, run_id, "run_cancelled")
        return True

    def request_cancel(self, run_id: str) -> bool:
        """Persist a cancellation request once, acknowledging idle runs immediately."""
        with self._transaction() as connection:
            run = self._run(connection, run_id)
            if run["status"] in ("succeeded", "cancelled"):
                return False
            changed = not self._cancel_requested(run)
            if changed:
                connection.execute("UPDATE runs SET cancel_requested = 1 WHERE id = ?", (run_id,))
                self._event(connection, run_id, "run_cancel_requested")
            if not connection.execute(
                "SELECT 1 FROM tasks WHERE run_id = ? AND status = 'running' LIMIT 1", (run_id,)
            ).fetchone():
                return self._acknowledge_cancel(connection, run_id) or changed
            return changed

    def acknowledge_cancel(self, run_id: str) -> bool:
        """Finish a requested cancellation after all claimed tasks have settled."""
        with self._transaction() as connection:
            return self._acknowledge_cancel(connection, run_id)

    def raise_if_cancelled(self, run_id: str) -> None:
        """Raise the cancellation control exception for pending or final requests."""
        try:
            self._guard_cancellation(self._run(self._db(), run_id))
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read cancellation state for {run_id!r}: {exc}") from exc

    def initialize_run(
        self, run_id: str, workflow_digest: str, workflow_json: str, task_ids: tuple[str, ...]
    ) -> None:
        """Atomically create the run, pending tasks, and its creation event."""
        if not isinstance(run_id, str) or not run_id:
            raise JournalError("Run id must be a nonempty string")
        if not isinstance(workflow_digest, str) or not workflow_digest:
            raise JournalError("Workflow digest must be a nonempty string")
        _decode_json(workflow_json)
        if any(not isinstance(task_id, str) or not task_id for task_id in task_ids):
            raise JournalError("Task ids must be nonempty strings")
        if len(task_ids) != len(set(task_ids)):
            raise JournalError("Task ids must be unique within a run")
        with self._transaction() as connection:
            if connection.execute("SELECT 1 FROM runs WHERE id = ?", (run_id,)).fetchone():
                raise JournalError(f"Run already exists: {run_id}")
            connection.execute(
                "INSERT INTO runs (id, workflow_digest, workflow_json, status) VALUES (?, ?, ?, 'running')",
                (run_id, workflow_digest, workflow_json),
            )
            connection.executemany(
                "INSERT INTO tasks (run_id, task_id, position, status) VALUES (?, ?, ?, 'pending')",
                ((run_id, task_id, position) for position, task_id in enumerate(task_ids)),
            )
            self._event(connection, run_id, "run_created", payload={"digest": workflow_digest})

    def fork_cancelled_run(self, source_run_id: str, target_run_id: str) -> None:
        """Create a same-root v1 fork; the caller verifies locks and files."""
        self._fork_cancelled_run(source_run_id, target_run_id)

    def fork_mapped_run(self, source_run_id: str, target_run_id: str, workdir: str, *,
                        expected_source: dict, expected_states: dict) -> None:
        """Create a v2 mapped fork bound to the caller's verified snapshot."""
        if (not isinstance(workdir, str) or not workdir or "\0" in workdir
                or not Path(workdir).is_absolute()):
            raise JournalError("Mapped fork target workdir must be absolute")
        if not isinstance(expected_source, dict) or not isinstance(expected_states, dict):
            raise JournalError("Mapped fork requires a verified source snapshot")
        self._fork_cancelled_run(source_run_id, target_run_id, mapped_workdir=workdir,
                                 expected_source=expected_source, expected_states=expected_states)

    def _fork_cancelled_run(self, source_run_id: str, target_run_id: str, *,
                            mapped_workdir: str | None = None, expected_source: dict | None = None,
                            expected_states: dict | None = None) -> None:
        """Create one evidence-reusing child while inheriting lifetime attempts.

        The caller holds both run locks and has checked pinned identity and
        current file evidence. The transaction rechecks terminal source state
        and single-child lineage before copying checkpoints atomically.
        """
        if any(not isinstance(value, str) or not value
               for value in (source_run_id, target_run_id)):
            raise JournalError("Source and target run ids must be nonempty strings")
        if source_run_id == target_run_id:
            raise JournalError("Fork target must differ from its source")
        with self._transaction() as connection:
            source = self._run(connection, source_run_id)
            if source["status"] != "cancelled" or self._cancel_requested(source):
                raise JournalError("Fork source must be a confirmed cancelled run")
            if connection.execute("SELECT 1 FROM runs WHERE id = ?", (target_run_id,)).fetchone():
                raise JournalError(f"Run already exists: {target_run_id}")
            # Existing events provide lineage without changing the schema.
            # The write reservation serializes this scan with child creation.
            for event in connection.execute(
                "SELECT payload_json FROM events WHERE kind = 'run_forked' ORDER BY seq"
            ):
                payload = _decode_fork_provenance(event["payload_json"])
                if payload["source_run_id"] == source_run_id:
                    raise JournalError(f"Run already has a fork child: {source_run_id}")
            rows = connection.execute(
                "SELECT * FROM tasks WHERE run_id = ? ORDER BY position", (source_run_id,)
            ).fetchall()
            for position, row in enumerate(rows):
                if (row["position"] != position or row["status"] not in ("pending", "failed", "succeeded")
                        or type(row["attempts"]) is not int or row["attempts"] < 0
                        or row["retry_not_before"] is not None
                        or (row["status"] in ("failed", "succeeded") and row["attempts"] < 1)
                        or (row["status"] == "succeeded" and row["error"] is not None)):
                    raise JournalError("Invalid cancelled source checkpoints")
                if row["status"] == "succeeded":
                    _decode_json(row["result_json"])
            target_snapshot = source["workflow_json"]
            mapping = None
            if mapped_workdir is not None:
                actual_source = {"id": source["id"], "digest": source["workflow_digest"],
                                 "workflow_json": source["workflow_json"], "status": source["status"],
                                 "cancel_requested": self._cancel_requested(source)}
                actual_states = {row["task_id"]: {
                    "status": row["status"], "attempts": row["attempts"],
                    "result": _decode_json(row["result_json"]) if row["result_json"] is not None else None,
                    "error": row["error"],
                } for row in rows}
                if actual_source != expected_source or _encode_json(actual_states) != _encode_json(expected_states):
                    raise JournalError("Mapped fork source changed after file verification")
                snapshot = _decode_json(source["workflow_json"])
                if (not isinstance(snapshot, dict) or set(snapshot) != {"workflow", "workdir"}
                        or not isinstance(snapshot["workflow"], dict)):
                    raise JournalError("Invalid mapped fork source snapshot")
                mapping = _validate_mapping_roots({"source_workdir": snapshot["workdir"],
                                                   "target_workdir": mapped_workdir})
                target_snapshot = _encode_json({**snapshot, "workdir": mapped_workdir})
            connection.execute(
                "INSERT INTO runs (id, workflow_digest, workflow_json, status) VALUES (?, ?, ?, 'running')",
                (target_run_id, source["workflow_digest"], target_snapshot),
            )
            connection.executemany(
                "INSERT INTO tasks (run_id, task_id, position, status, attempts, result_json, error, "
                "retry_not_before) VALUES (?, ?, ?, ?, ?, ?, NULL, NULL)",
                ((target_run_id, row["task_id"], row["position"],
                  "succeeded" if row["status"] == "succeeded" else "pending", row["attempts"],
                  row["result_json"] if row["status"] == "succeeded" else None) for row in rows),
            )
            self._event(connection, target_run_id, "run_created",
                        payload={"digest": source["workflow_digest"]})
            provenance = {
                "format_version": 1 if mapping is None else 2, "source_run_id": source_run_id,
                "attempt_policy": "inherit",
                "reused_tasks": sorted(row["task_id"] for row in rows if row["status"] == "succeeded"),
                "inherited_attempts": {row["task_id"]: row["attempts"] for row in rows},
            }
            if mapping is not None:
                provenance["mapping"] = mapping
            self._event(connection, target_run_id, "run_forked", payload=provenance)

    def get_run(self, run_id: str) -> dict:
        """Return the immutable workflow identity and current run status."""
        try:
            row = self._run(self._db(), run_id)
            return {
                "id": row["id"],
                "digest": row["workflow_digest"],
                "workflow_json": row["workflow_json"],
                "status": row["status"],
                "cancel_requested": self._cancel_requested(row),
            }
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read run {run_id!r}: {exc}") from exc

    def list_runs(self) -> list[dict]:
        """Return stored run metadata in stable identifier order."""
        try:
            return [
                {"id": row["id"], "digest": row["workflow_digest"],
                 "workflow_json": row["workflow_json"], "status": row["status"],
                 "cancel_requested": self._cancel_requested(row)}
                for row in self._db().execute("SELECT * FROM runs ORDER BY id")
            ]
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot list journal runs: {exc}") from exc

    def read_run_page(
        self, *, limit: int = 100, after: str | None = None, status: str | None = None,
    ) -> dict:
        """Read bounded run metadata from one independent committed snapshot.

        Identifiers use SQLite BINARY ordering, with an exclusive optional
        boundary that need not name an existing run. Later calls use fresh
        snapshots: new identities at or below the cursor and changing status
        filters do not form a fixed universe or append-only history prefix.
        The limit bounds selected rows, not metadata bytes or scan work; sparse
        status filters can scan many identities. No definitions, checkpoints,
        events, artifacts or execution locks are read, and no schema is changed.
        """
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise JournalError("Run page limit must be an integer from 1 to 1000")
        if after is not None:
            if not isinstance(after, str) or not after:
                raise JournalError("Run page after must be a nonempty UTF-8 string")
            try:
                after.encode("utf-8")
            except UnicodeError as exc:
                raise JournalError("Run page after must be a nonempty UTF-8 string") from exc
        statuses = ("running", "succeeded", "failed", "cancelled")
        if status is not None and (not isinstance(status, str) or status not in statuses):
            raise JournalError("Run page status must be running, succeeded, failed or cancelled")
        connection = self._db()
        if connection.in_transaction:
            raise JournalError("Cannot read run page during an active transaction")
        try:
            connection.execute("BEGIN")
            try:
                self.validate_schema()
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                cancel_column = "cancel_requested" if version >= 3 else "0 AS cancel_requested"
                conditions, parameters = [], []
                if after is not None:
                    conditions.append("id COLLATE BINARY > ?")
                    parameters.append(after)
                if status is not None:
                    conditions.append("status = ?")
                    parameters.append(status)
                where = " WHERE " + " AND ".join(conditions) if conditions else ""
                rows = connection.execute(
                    "SELECT id, workflow_digest, status, " + cancel_column + " FROM runs"
                    + where + " ORDER BY id COLLATE BINARY ASC LIMIT ?",
                    (*parameters, limit + 1),
                ).fetchall()
                has_more = len(rows) > limit
                runs = []
                for row in rows[:limit]:
                    if not isinstance(row["id"], str) or not row["id"]:
                        raise JournalError("Invalid run identity in journal")
                    if not isinstance(row["workflow_digest"], str) or not row["workflow_digest"]:
                        raise JournalError("Invalid run digest in journal")
                    if row["status"] not in statuses:
                        raise JournalError("Invalid run status in journal")
                    runs.append({"run_id": row["id"], "digest": row["workflow_digest"],
                                 "status": row["status"],
                                 "cancel_requested": self._cancel_requested(row)})
                page = {"runs": runs, "page": {
                    "limit": limit, "after": after, "status": status,
                    "next_after": runs[-1]["run_id"] if has_more else None,
                    "has_more": has_more,
                }}
                connection.commit()
                return page
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read run page: {exc}") from exc

    def read_failure_page(
        self, *, limit: int = 100, after: tuple[str, str] | None = None,
        run_status: str | None = None, error_limit: int = 500,
    ) -> dict:
        """Locate current failed checkpoints in one independent read snapshot.

        The exclusive cursor is (run_id, task_id), both in BINARY order. Each
        call captures fresh state, not a fixed inventory or historical failure
        window. Attempts are saved cumulative counters, including inherited
        budgets. SQL bounds returned rows and error prefixes, not total scan
        work or identity bytes. No definitions, results or events are loaded.
        """
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise JournalError("Failure page limit must be an integer from 1 to 1000")
        if type(error_limit) is not int or not 1 <= error_limit <= 4096:
            raise JournalError("Failure error_limit must be an integer from 1 to 4096")
        if after is not None:
            if (not isinstance(after, tuple) or len(after) != 2
                    or any(not isinstance(value, str) or not value for value in after)):
                raise JournalError("Failure after must be a pair of nonempty UTF-8 identities")
            try:
                for value in after:
                    value.encode("utf-8")
            except UnicodeError as exc:
                raise JournalError("Failure after must be a pair of nonempty UTF-8 identities") from exc
        statuses = ("running", "succeeded", "failed", "cancelled")
        if run_status is not None and (not isinstance(run_status, str) or run_status not in statuses):
            raise JournalError("Failure run_status must be running, succeeded, failed or cancelled")
        connection = self._db()
        if connection.in_transaction:
            raise JournalError("Cannot read failure page during an active transaction")
        try:
            connection.execute("BEGIN")
            try:
                self.validate_schema()
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                cancel_column = "r.cancel_requested" if version >= 3 else "0 AS cancel_requested"
                conditions, parameters = ["t.status = 'failed'"], []
                if after is not None:
                    conditions.append(
                        "(t.run_id COLLATE BINARY > ? OR "
                        "(t.run_id COLLATE BINARY = ? AND t.task_id COLLATE BINARY > ?))"
                    )
                    parameters.extend((after[0], after[0], after[1]))
                if run_status is not None:
                    conditions.append("r.status = ?")
                    parameters.append(run_status)
                # Only bounded text prefixes cross into Python. SQLite text
                # substr/length stop at embedded NUL; mark that prefix as cut.
                rows = connection.execute(
                    "SELECT t.run_id, t.task_id, t.attempts, r.status AS run_status, "
                    + cancel_column + ", typeof(t.error) AS error_type, "
                    "CASE WHEN typeof(t.error) = 'text' THEN substr(t.error, 1, ?) END AS error, "
                    "CASE WHEN typeof(t.error) = 'text' THEN "
                    "(length(t.error) > ? OR instr(t.error, char(0)) > 0) ELSE 0 END AS error_truncated "
                    "FROM tasks AS t JOIN runs AS r ON r.id = t.run_id WHERE "
                    + " AND ".join(conditions)
                    + " ORDER BY t.run_id COLLATE BINARY ASC, t.task_id COLLATE BINARY ASC LIMIT ?",
                    (error_limit, error_limit, *parameters, limit + 1),
                ).fetchall()
                has_more, failures = len(rows) > limit, []
                for row in rows[:limit]:
                    if any(not isinstance(row[key], str) or not row[key] for key in ("run_id", "task_id")):
                        raise JournalError("Invalid failure checkpoint identity in journal")
                    if row["run_status"] not in statuses:
                        raise JournalError("Invalid failure run status in journal")
                    if type(row["attempts"]) is not int or row["attempts"] < 0:
                        raise JournalError("Invalid failure attempt count in journal")
                    if row["error_type"] not in ("text", "null"):
                        raise JournalError("Failure error must be text or null in journal")
                    failures.append({
                        "run_id": row["run_id"], "task_id": row["task_id"],
                        "run_status": row["run_status"], "cancel_requested": self._cancel_requested(row),
                        "attempts": row["attempts"], "error": row["error"],
                        "error_truncated": bool(row["error_truncated"]),
                    })
                result = {"failures": failures, "page": {
                    "limit": limit, "error_limit": error_limit, "run_status": run_status,
                    "after": None if after is None else {"run_id": after[0], "task_id": after[1]},
                    "next_after": {key: failures[-1][key] for key in ("run_id", "task_id")} if has_more else None,
                    "has_more": has_more,
                }}
                connection.commit()
                return result
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read failure page: {exc}") from exc

    def validate_schema(self) -> None:
        """Reject incomplete or incompatible supported journal structures.

        Required tables, columns, keys and indexes are compared with an
        in-memory instance of the supported schema. Extra unrelated objects
        are allowed; the source is never initialized or migrated here.
        """
        connection = self._db()
        try:
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            if version not in (1, 2, _SCHEMA_VERSION):
                raise JournalError(f"Unsupported journal schema version {version}; expected 1, 2 or 3")
            with closing(sqlite3.connect(":memory:")) as reference:
                for position, statement in enumerate(_SCHEMA):
                    reference.execute(_RUNS_V3 if version == 3 and position == 0 else statement)
                if version >= 2:
                    reference.execute(_ADD_RETRY_DEADLINE)
                for name in ("runs", "tasks", "events"):
                    expected = _table_metadata(reference, name)
                    actual = _table_metadata(connection, name)
                    if actual[:3] != expected[:3]:
                        raise JournalError(f"Journal schema mismatch for table {name!r}")
                    actual_indexes = actual[3]
                    for index_name, signature in expected[3].items():
                        present = (
                            signature in actual_indexes.values()
                            if index_name.startswith("sqlite_autoindex_")
                            else actual_indexes.get(index_name) == signature
                        )
                        if not present:
                            raise JournalError(f"Journal schema mismatch for required index {index_name!r}")
                if version == 3:
                    actual_sql = connection.execute("SELECT sql FROM main.sqlite_master WHERE name = 'runs'").fetchone()[0]
                    if _normalized_create(actual_sql) != _normalized_create(_RUNS_V3):
                        raise JournalError("Journal schema mismatch for runs cancellation constraints")
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot validate journal schema: {exc}") from exc

    def task_states(self, run_id: str) -> dict:
        """Return task checkpoints in workflow order, with decoded results."""
        try:
            connection = self._db()
            self._run(connection, run_id)
            rows = connection.execute(
                "SELECT * FROM tasks WHERE run_id = ? ORDER BY position", (run_id,)
            ).fetchall()
            return {
                row["task_id"]: {
                    "status": row["status"],
                    "attempts": row["attempts"],
                    "result": _decode_json(row["result_json"]) if row["result_json"] is not None else None,
                    "error": row["error"],
                }
                for row in rows
            }
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read task states for {run_id!r}: {exc}") from exc

    def read_lineage_snapshot(self, run_id: str, *, limit: int = 20,
                              verify_starts: bool = False) -> dict:
        """Read bounded ancestry and lifetime/local attempt evidence atomically.

        By default only identity, counters, start aggregates and fork payloads
        are selected. Opt-in verification streams task_started payloads and
        checks ordinal labels after inherited budgets. No saved workflow, task
        result or other ordinary payload is loaded. The node limit bounds
        returned ancestry, not task counts,
        bytes or SQL work: finding children streams every fork event and may
        scan the entire journal's event history. Later pages are independent
        snapshots, and cursors do not authenticate a different journal.
        """
        if not isinstance(run_id, str) or not run_id:
            raise JournalError("Lineage run id must be a nonempty string")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise JournalError("Lineage limit must be an integer from 1 to 100")
        if type(verify_starts) is not bool:
            raise JournalError("Lineage verify_starts must be a boolean")
        connection = self._db()
        if connection.in_transaction:
            raise JournalError("Cannot read lineage snapshot during an active transaction")
        try:
            connection.execute("BEGIN")
            try:
                self.validate_schema()
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                cancel_column = "cancel_requested" if version >= 3 else "0 AS cancel_requested"
                nodes = []
                visited = set()
                source_id = run_id
                while source_id is not None and len(nodes) < limit:
                    if source_id in visited:
                        raise JournalError("Cycle in fork lineage")
                    visited.add(source_id)
                    row = connection.execute(
                        "SELECT id, workflow_digest, status, " + cancel_column
                        + " FROM runs WHERE id = ?", (source_id,),
                    ).fetchone()
                    if row is None:
                        raise JournalError(f"Unknown run in fork lineage: {source_id}")
                    run = {"id": row["id"], "digest": row["workflow_digest"],
                           "status": row["status"], "cancel_requested": self._cancel_requested(row)}
                    tasks = {
                        task["task_id"]: {"status": task["status"], "attempts": task["attempts"]}
                        for task in connection.execute(
                            "SELECT task_id, status, attempts FROM tasks WHERE run_id = ? ORDER BY position",
                            (source_id,),
                        )
                    }
                    parents = connection.execute(
                        "SELECT seq, task_id, payload_json FROM events "
                        "WHERE run_id = ? AND kind = 'run_forked' ORDER BY seq LIMIT 2", (source_id,),
                    ).fetchall()
                    if len(parents) > 1:
                        raise JournalError(f"Multiple fork parents for run: {source_id}")
                    fork = None
                    if parents:
                        parent = parents[0]
                        if parent["task_id"] is not None:
                            raise JournalError("Fork provenance must be a run event")
                        payload = _decode_fork_provenance(parent["payload_json"])
                        fork = {"seq": parent["seq"], "payload": payload}
                        next_source_id = payload["source_run_id"]
                        if next_source_id in visited:
                            raise JournalError("Cycle in fork lineage")
                    else:
                        next_source_id = None
                    if verify_starts:
                        starts, audit = _read_lineage_starts(connection, source_id, tasks, fork)
                    else:
                        starts = {
                            start["task_id"]: start["started"]
                            for start in connection.execute(
                                "SELECT task_id, COUNT(*) AS started FROM events "
                                "WHERE run_id = ? AND kind = 'task_started' GROUP BY task_id", (source_id,),
                            )
                        }
                    node = {"run": run, "tasks": tasks, "starts": starts,
                            "fork": fork, "child_run_id": None}
                    if verify_starts:
                        node["start_audit"] = audit
                    nodes.append(node)
                    source_id = next_source_id

                selected = {node["run"]["id"]: node for node in nodes}
                # No source column/index exists in v1-v3. Stream the fork-only
                # projection rather than retaining all events or their payloads.
                for event in connection.execute(
                    "SELECT seq, run_id, task_id, payload_json FROM events "
                    "WHERE kind = 'run_forked' ORDER BY seq"
                ):
                    payload = _decode_fork_provenance(event["payload_json"])
                    source = payload["source_run_id"]
                    if source not in selected:
                        continue
                    if event["task_id"] is not None:
                        raise JournalError("Fork provenance must be a run event")
                    child = event["run_id"]
                    if child == source:
                        raise JournalError("Cycle in fork lineage")
                    if selected[source]["child_run_id"] is not None:
                        raise JournalError(f"Multiple fork children for run: {source}")
                    if connection.execute("SELECT 1 FROM runs WHERE id = ?", (child,)).fetchone() is None:
                        raise JournalError(f"Unknown fork child: {child}")
                    # A child may have another parent outside returned ancestry.
                    # Check the child's whole incoming edge set, still at most 2.
                    parents = connection.execute(
                        "SELECT seq FROM events WHERE run_id = ? AND kind = 'run_forked' "
                        "ORDER BY seq LIMIT 2", (child,),
                    ).fetchall()
                    if len(parents) != 1 or parents[0]["seq"] != event["seq"]:
                        raise JournalError(f"Multiple fork parents for run: {child}")
                    selected[source]["child_run_id"] = child
                snapshot = {"run_id": run_id, "nodes": nodes, "limit": limit,
                            "complete": source_id is None, "next_source_run_id": source_id}
                connection.commit()
                return snapshot
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read lineage snapshot for {run_id!r}: {exc}") from exc

    def read_diagnostic_snapshot(self, run_id: str) -> tuple[dict, dict]:
        """Read persisted execution conditions without loading results or history.

        A caller-owned transaction is left intact. The returned run and task
        conditions belong to one committed snapshot, including cancellation
        and retry deadlines; no task is recovered or claimed by this read.
        """
        connection = self._db()
        if connection.in_transaction:
            raise JournalError("Cannot read diagnostic snapshot during an active transaction")
        try:
            connection.execute("BEGIN")
            try:
                self.validate_schema()
                run = self.get_run(run_id)
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                deadline_column = "retry_not_before" if version >= 2 else "NULL AS retry_not_before"
                rows = connection.execute(
                    "SELECT task_id, status, attempts, error, " + deadline_column
                    + " FROM tasks WHERE run_id = ? ORDER BY position", (run_id,),
                ).fetchall()
                states = {
                    row["task_id"]: {
                        "status": row["status"], "attempts": row["attempts"], "error": row["error"],
                        "retry_not_before": (
                            _timestamp(row["retry_not_before"], "Stored retry deadline")
                            if row["retry_not_before"] is not None else None
                        ),
                    }
                    for row in rows
                }
                connection.commit()
                return run, states
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read diagnostic snapshot for {run_id!r}: {exc}") from exc

    def read_run_snapshot(self, run_id: str) -> tuple[dict, dict]:
        """Read a run and its task states from one committed database snapshot.

        A deferred read transaction keeps the two queries consistent while a
        WAL writer continues committing transitions. It neither claims a run
        nor obtains the write reservation used by state transitions.
        """
        connection = self._db()
        try:
            connection.execute("BEGIN")
            try:
                snapshot = self.get_run(run_id), self.task_states(run_id)
                connection.commit()
                return snapshot
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read run snapshot for {run_id!r}: {exc}") from exc

    def read_run_record(self, run_id: str) -> tuple[dict, dict, list[dict]]:
        """Read run metadata, task checkpoints and events at one committed revision.

        A deferred transaction observes committed WAL pages without reserving
        a writer or recovering interrupted tasks. A caller-owned transaction
        is rejected and left intact.
        """
        connection = self._db()
        if connection.in_transaction:
            raise JournalError("Cannot read run record during an active transaction")
        try:
            connection.execute("BEGIN")
            try:
                record = self.get_run(run_id), self.task_states(run_id), self.events(run_id)
                connection.commit()
                return record
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read run record for {run_id!r}: {exc}") from exc

    def backup_to(self, destination: Path | str) -> None:
        """Copy the entire committed database using SQLite's Online Backup API.

        The source may be read-only and may have committed data in its WAL.
        The destination must be a new path or an empty regular staging file
        in an existing directory. The caller owns atomic publication and
        cleanup of a destination left behind by a failed backup.
        """
        connection = self._db()
        if connection.in_transaction:
            raise JournalError("Cannot back up journal during an active source transaction")
        try:
            destination_path = Path(destination)
            resolved_destination = destination_path.resolve()
            # SQLite records the opened path absolutely, even when Journal was
            # constructed with a relative path before the working directory changed.
            source_filename = connection.execute("PRAGMA database_list").fetchone()[2]
            source_path = Path(source_filename).resolve()
            if resolved_destination == source_path:
                raise JournalError("Backup destination must differ from the source journal")
            try:
                destination_stat = destination_path.lstat()
            except FileNotFoundError:
                destination_stat = None
            if destination_stat is not None:
                if destination_path.samefile(source_path):
                    raise JournalError("Backup destination must differ from the source journal")
                if not stat.S_ISREG(destination_stat.st_mode):
                    raise JournalError("Backup destination must be a regular file, not a symlink or directory")
                if destination_stat.st_size:
                    raise JournalError("Backup destination must be empty")
            if not resolved_destination.parent.is_dir():
                raise JournalError("Backup destination parent directory must already exist")
            with closing(sqlite3.connect(str(resolved_destination), isolation_level=None, timeout=5)) as target:
                connection.backup(target)
                # Publishable backups must carry all committed pages in their
                # main file. This changes only the destination's journal mode.
                mode = target.execute("PRAGMA journal_mode = DELETE").fetchone()[0]
                if mode != "delete":
                    raise JournalError("Cannot make backup destination a standalone database")
        except JournalError:
            raise
        except (OSError, sqlite3.Error, RuntimeError) as exc:
            raise JournalError(f"Cannot back up journal to {destination}: {exc}") from exc

    def retry_deadline(self, run_id: str, task_id: str) -> float | None:
        """Read the persisted retry time; legacy v1 journals have none."""
        try:
            connection = self._db()
            row = self._task(connection, run_id, task_id)
            if "retry_not_before" not in row.keys():
                if connection.execute("PRAGMA user_version").fetchone()[0] == 1:
                    return None
                raise JournalError("Retry deadline column is missing from journal")
            value = row["retry_not_before"]
            return None if value is None else _timestamp(value, "Stored retry deadline")
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read retry deadline for {task_id!r}: {exc}") from exc

    def start_task(self, run_id: str, task_id: str, *, now: float | None = None) -> int:
        """Move a pending or failed task to running and increment attempts."""
        with self._transaction() as connection:
            run = self._run(connection, run_id)
            self._guard_cancellation(run)
            if run["status"] == "succeeded":
                raise JournalError(f"Run has already succeeded: {run_id}")
            row = self._task(connection, run_id, task_id)
            if row["status"] not in ("pending", "failed"):
                raise JournalError(f"Cannot start task {task_id!r} with status {row['status']!r}")
            deadline = row["retry_not_before"]
            if deadline is not None:
                deadline = _timestamp(deadline, "Stored retry deadline")
            if now is not None or deadline is not None:
                current_time = _timestamp(time.time() if now is None else now, "Current time")
                if deadline is not None and current_time < deadline:
                    raise JournalError(f"Task {task_id!r} cannot start before retry deadline {deadline}")
            attempts = row["attempts"] + 1
            connection.execute(
                "UPDATE tasks SET status = 'running', attempts = ?, result_json = NULL, error = NULL, "
                "retry_not_before = NULL "
                "WHERE run_id = ? AND task_id = ?",
                (attempts, run_id, task_id),
            )
            connection.execute("UPDATE runs SET status = 'running' WHERE id = ?", (run_id,))
            self._event(connection, run_id, "task_started", task_id, {"attempt": attempts})
            return attempts

    def succeed_task(self, run_id: str, task_id: str, result: object) -> None:
        """Commit a JSON result and its success event in one transaction."""
        result_json = _encode_json(result)
        with self._transaction() as connection:
            row = self._task(connection, run_id, task_id)
            if row["status"] != "running":
                raise JournalError(f"Cannot succeed task {task_id!r} with status {row['status']!r}")
            connection.execute(
                "UPDATE tasks SET status = 'succeeded', result_json = ?, error = NULL, retry_not_before = NULL "
                "WHERE run_id = ? AND task_id = ?",
                (result_json, run_id, task_id),
            )
            self._event(connection, run_id, "task_succeeded", task_id, {"result": result})

    def fail_task(self, run_id: str, task_id: str, error: str) -> None:
        """Commit a failure checkpoint and event, retaining its attempt count."""
        if not isinstance(error, str):
            raise JournalError("Task error must be a string")
        with self._transaction() as connection:
            row = self._task(connection, run_id, task_id)
            if row["status"] != "running":
                raise JournalError(f"Cannot fail task {task_id!r} with status {row['status']!r}")
            connection.execute(
                "UPDATE tasks SET status = 'failed', result_json = NULL, error = ? "
                "WHERE run_id = ? AND task_id = ?",
                (error, run_id, task_id),
            )
            self._event(connection, run_id, "task_failed", task_id, {"error": error})

    def schedule_retry(
        self, run_id: str, task_id: str, *, max_attempts: int,
        delay_seconds: float, error_type: str, not_before: float | None = None,
    ) -> None:
        """Record a retry decision without claiming or starting an attempt."""
        with self._transaction() as connection:
            if type(max_attempts) is not int or not 1 <= max_attempts <= 100:
                raise JournalError("Retry max_attempts must be an integer from 1 to 100")
            if type(delay_seconds) not in (int, float) or not 0 <= delay_seconds <= 60:
                raise JournalError("Retry delay_seconds must be a finite number from 0 to 60")
            if not isinstance(error_type, str) or not error_type.strip():
                raise JournalError("Retry error_type must be a nonempty string")
            deadline = None if not_before is None else _timestamp(not_before, "Retry not_before")
            run = self._run(connection, run_id)
            self._guard_cancellation(run)
            if run["status"] == "succeeded":
                raise JournalError(f"Run has already succeeded: {run_id}")
            row = self._task(connection, run_id, task_id)
            if row["status"] != "failed":
                raise JournalError(f"Cannot schedule retry for task {task_id!r} with status {row['status']!r}")
            if row["attempts"] >= max_attempts:
                raise JournalError(f"Task {task_id!r} has reached its retry attempt limit")
            payload = {
                "attempt": row["attempts"], "next_attempt": row["attempts"] + 1,
                "max_attempts": max_attempts, "delay_seconds": delay_seconds,
                "error_type": error_type,
            }
            if deadline is not None:
                connection.execute(
                    "UPDATE tasks SET retry_not_before = ? WHERE run_id = ? AND task_id = ?",
                    (deadline, run_id, task_id),
                )
                payload["not_before"] = deadline
            self._event(connection, run_id, "task_retry_scheduled", task_id, payload)

    def exhaust_task(self, run_id: str, task_id: str, *, max_attempts: int) -> None:
        """Record an exhausted lifetime attempt budget, once per attempt/cap."""
        with self._transaction() as connection:
            if type(max_attempts) is not int or not 1 <= max_attempts <= 100:
                raise JournalError("Retry max_attempts must be an integer from 1 to 100")
            run = self._run(connection, run_id)
            self._guard_cancellation(run)
            if run["status"] == "succeeded":
                raise JournalError(f"Run has already succeeded: {run_id}")
            row = self._task(connection, run_id, task_id)
            if row["status"] not in ("pending", "failed"):
                raise JournalError(f"Cannot exhaust task {task_id!r} with status {row['status']!r}")
            if row["attempts"] < max_attempts:
                raise JournalError(f"Task {task_id!r} has not reached its retry attempt limit")
            previous = connection.execute(
                "SELECT payload_json FROM events WHERE run_id = ? AND task_id = ? "
                "AND kind = 'task_retry_exhausted' ORDER BY seq DESC LIMIT 1",
                (run_id, task_id),
            ).fetchone()
            previous_payload = _decode_json(previous[0]) if previous is not None else None
            if previous_payload is not None and not isinstance(previous_payload, dict):
                raise JournalError("Invalid retry exhaustion event payload")
            same_attempt = previous_payload is not None and previous_payload.get("attempt") == row["attempts"]
            if same_attempt and previous_payload.get("max_attempts") == max_attempts:
                return
            last_error = row["error"]
            if same_attempt:
                # A changed cap must not nest the previous exhaustion summary.
                # Read the actual failure from this attempt's committed history.
                failure = connection.execute(
                    "SELECT payload_json FROM events WHERE run_id = ? AND task_id = ? "
                    "AND kind = 'task_failed' AND seq > (SELECT COALESCE(MAX(seq), 0) FROM events "
                    "WHERE run_id = ? AND task_id = ? AND kind = 'task_started') "
                    "ORDER BY seq DESC LIMIT 1",
                    (run_id, task_id, run_id, task_id),
                ).fetchone()
                failure_payload = _decode_json(failure[0]) if failure is not None else {}
                if not isinstance(failure_payload, dict):
                    raise JournalError("Invalid task failure event payload")
                last_error = failure_payload.get("error")
                if last_error is not None and not isinstance(last_error, str):
                    raise JournalError("Invalid task failure error in journal")
            error = f"retry limit exhausted after {row['attempts']} started attempts"
            if last_error:
                error += f"; last error: {last_error}"
            connection.execute(
                "UPDATE tasks SET status = 'failed', result_json = NULL, error = ?, retry_not_before = NULL "
                "WHERE run_id = ? AND task_id = ?", (error, run_id, task_id),
            )
            self._event(connection, run_id, "task_retry_exhausted", task_id,
                        {"attempt": row["attempts"], "max_attempts": max_attempts})

    def finish_run(self, run_id: str, status: str) -> None:
        """Finish a run; success requires every task to have succeeded."""
        if status not in ("succeeded", "failed"):
            raise JournalError(f"Invalid final run status: {status!r}")
        with self._transaction() as connection:
            row = self._run(connection, run_id)
            self._guard_cancellation(row)
            if row["status"] == "succeeded":
                if status == "succeeded":
                    return
                raise JournalError(f"Cannot change a succeeded run to failed: {run_id}")
            if status == "succeeded" and connection.execute(
                "SELECT 1 FROM tasks WHERE run_id = ? AND status != 'succeeded' LIMIT 1", (run_id,)
            ).fetchone():
                raise JournalError(f"Cannot succeed run with unfinished tasks: {run_id}")
            if connection.execute(
                "SELECT 1 FROM tasks WHERE run_id = ? AND status = 'running' LIMIT 1", (run_id,)
            ).fetchone():
                raise JournalError(f"Cannot finish run with running tasks: {run_id}")
            if row["status"] == status:
                return
            connection.execute("UPDATE runs SET status = ? WHERE id = ?", (status, run_id))
            self._event(connection, run_id, f"run_{status}")

    def recover_interrupted(self, run_id: str) -> int:
        """Reset interrupted attempts for retry, preserving completed results."""
        with self._transaction() as connection:
            run = self._run(connection, run_id)
            if run["status"] in ("succeeded", "cancelled"):
                return 0
            rows = connection.execute(
                "SELECT task_id, attempts FROM tasks WHERE run_id = ? AND status = 'running' ORDER BY position",
                (run_id,),
            ).fetchall()
            for row in rows:
                connection.execute(
                    "UPDATE tasks SET status = 'pending', result_json = NULL, error = NULL "
                    "WHERE run_id = ? AND task_id = ?",
                    (run_id, row["task_id"]),
                )
                self._event(
                    connection, run_id, "task_interrupted", row["task_id"], {"attempt": row["attempts"]}
                )
            if rows:
                connection.execute("UPDATE runs SET status = 'running' WHERE id = ?", (run_id,))
            if self._cancel_requested(run):
                self._acknowledge_cancel(connection, run_id)
            return len(rows)

    def read_attempt_page(
        self, run_id: str, task_id: str, *, limit: int,
        after: int = 0, through: int | None = None,
    ) -> dict:
        """Read a page of start/end event pairs at one committed prefix.

        Cursors are original start-event sequence numbers. Carry the returned
        ceiling into later calls to exclude completions and new attempts that
        are committed afterwards. Success result payloads are not loaded.
        """
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise JournalError("Attempt page limit must be an integer from 1 to 1000")
        for name, value in (("after", after), ("through", through)):
            if name == "through" and value is None:
                continue
            if type(value) is not int or not 0 <= value <= 2**63 - 1:
                raise JournalError(f"Attempt page {name} must be a nonnegative SQLite integer")
        connection = self._db()
        if connection.in_transaction:
            raise JournalError("Cannot read attempt page during an active transaction")
        try:
            connection.execute("BEGIN")
            try:
                self.validate_schema()
                if connection.execute("SELECT 1 FROM runs WHERE id = ?", (run_id,)).fetchone() is None:
                    raise JournalError(f"Unknown run: {run_id}")
                if connection.execute(
                    "SELECT 1 FROM tasks WHERE run_id = ? AND task_id = ?", (run_id, task_id),
                ).fetchone() is None:
                    raise JournalError(f"Unknown task {task_id!r} in run {run_id!r}")
                latest = connection.execute(
                    "SELECT COALESCE(MAX(seq), 0) FROM events WHERE run_id = ?", (run_id,),
                ).fetchone()[0]
                boundary = latest if through is None else through
                if boundary > latest:
                    raise JournalError("Attempt page through exceeds this run's latest committed sequence")
                if after > boundary:
                    raise JournalError("Attempt page after must not exceed through")
                starts = connection.execute(
                    "SELECT seq, kind, task_id, payload_json, created_at FROM events "
                    "WHERE run_id = ? AND task_id = ? AND kind = 'task_started' "
                    "AND seq > ? AND seq <= ? ORDER BY seq LIMIT ?",
                    (run_id, task_id, after, boundary, limit + 1),
                ).fetchall()

                def event(row: sqlite3.Row) -> dict:
                    return {
                        "seq": row["seq"], "kind": row["kind"], "task_id": row["task_id"],
                        "payload": (_decode_json(row["payload_json"])
                                    if row["payload_json"] is not None else None),
                        "created_at": row["created_at"],
                    }

                attempts = []
                for position, start in enumerate(starts[:limit]):
                    next_start = starts[position + 1]["seq"] if position + 1 < len(starts) else None
                    upper_clause = " AND seq < ?" if next_start is not None else ""
                    parameters = (run_id, task_id, start["seq"], boundary)
                    if next_start is not None:
                        parameters += (next_start,)
                    ends = connection.execute(
                        "SELECT seq, kind, task_id, CASE WHEN kind IN ('task_failed', 'task_interrupted') "
                        "THEN payload_json ELSE NULL END AS payload_json, created_at FROM events "
                        "WHERE run_id = ? AND task_id = ? AND seq > ? AND seq <= ? "
                        "AND kind IN ('task_succeeded', 'task_failed', 'task_interrupted')"
                        + upper_clause + " ORDER BY seq LIMIT 2", parameters,
                    ).fetchall()
                    if len(ends) > 1:
                        raise JournalError(f"Multiple completion events for task {task_id!r} start {start['seq']}")
                    if not ends and next_start is not None:
                        raise JournalError(f"Missing completion event before task {task_id!r} start {next_start}")
                    attempts.append({"start": event(start), "end": event(ends[0]) if ends else None})
                has_more = len(starts) > limit
                page = {
                    "run_id": run_id, "task_id": task_id, "attempts": attempts,
                    "page": {"limit": limit, "after": after, "through": boundary,
                             "next_after": attempts[-1]["start"]["seq"] if has_more else None,
                             "has_more": has_more},
                }
                connection.commit()
                return page
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read attempts for {run_id!r}/{task_id!r}: {exc}") from exc

    def event_page(
        self, run_id: str, *, limit: int, after: int = 0, through: int | None = None,
    ) -> dict:
        """Read a bounded event page from one committed snapshot.

        Carry both ``next_after`` and ``through`` into the next call to keep
        traversing the same append-only prefix while a writer adds events.
        Sequence numbers are global journal identities, not row offsets.
        Cursors belong to the same journal and run; they do not authenticate
        database identity or detect manual changes to previously stored rows.
        """
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise JournalError("Event page limit must be an integer from 1 to 1000")
        for name, value in (("after", after), ("through", through)):
            if name == "through" and value is None:
                continue
            if type(value) is not int or not 0 <= value <= 2**63 - 1:
                raise JournalError(f"Event page {name} must be a nonnegative SQLite integer")
        connection = self._db()
        if connection.in_transaction:
            raise JournalError("Cannot read event page during an active transaction")
        try:
            connection.execute("BEGIN")
            try:
                self.validate_schema()
                # Do not load the saved workflow or any task result just to
                # inspect a history page. Either can be large or malformed.
                if connection.execute("SELECT 1 FROM runs WHERE id = ?", (run_id,)).fetchone() is None:
                    raise JournalError(f"Unknown run: {run_id}")
                latest = connection.execute(
                    "SELECT COALESCE(MAX(seq), 0) FROM events WHERE run_id = ?", (run_id,),
                ).fetchone()[0]
                boundary = latest if through is None else through
                if boundary > latest:
                    raise JournalError("Event page through exceeds this run's latest committed sequence")
                if after > boundary:
                    raise JournalError("Event page after must not exceed through")
                rows = connection.execute(
                    "SELECT seq, kind, task_id, payload_json, created_at FROM events "
                    "WHERE run_id = ? AND seq > ? AND seq <= ? ORDER BY seq LIMIT ?",
                    (run_id, after, boundary, limit + 1),
                ).fetchall()
                has_more = len(rows) > limit
                events = [
                    {"seq": row["seq"], "kind": row["kind"], "task_id": row["task_id"],
                     "payload": _decode_json(row["payload_json"]), "created_at": row["created_at"]}
                    for row in rows[:limit]
                ]
                page = {
                    "run_id": run_id,
                    "events": events,
                    "page": {"limit": limit, "after": after, "through": boundary,
                             "next_after": events[-1]["seq"] if has_more else None,
                             "has_more": has_more},
                }
                connection.commit()
                return page
            except BaseException:
                connection.rollback()
                raise
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read event page for {run_id!r}: {exc}") from exc

    def events(self, run_id: str) -> list[dict]:
        """Return this run's committed events in increasing sequence order."""
        try:
            connection = self._db()
            self._run(connection, run_id)
            return [
                {
                    "seq": row["seq"],
                    "kind": row["kind"],
                    "task_id": row["task_id"],
                    "payload": _decode_json(row["payload_json"]),
                    "created_at": row["created_at"],
                }
                for row in connection.execute(
                    "SELECT * FROM events WHERE run_id = ? ORDER BY seq", (run_id,)
                )
            ]
        except sqlite3.Error as exc:
            raise JournalError(f"Cannot read events for {run_id!r}: {exc}") from exc
