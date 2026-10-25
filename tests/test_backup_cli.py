"""Exercise whole-journal backups through independent command line processes."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest


REPOSITORY = Path(__file__).resolve().parents[1]
RECOVERY_WORKFLOW = REPOSITORY / "examples" / "recovery.json"


class BackupCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.backups = self.root / "backups"
        self.backups.mkdir()
        self.destination = self.backups / "copy.sqlite"
        self.completed_workdir = self.root / "completed-work"
        self.failed_workdir = self.root / "failed-work"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)

    def cli(self, *arguments):
        return subprocess.run(
            [sys.executable, "-m", "checkpointflow", *(str(value) for value in arguments)],
            cwd=self.root, env=self.environment, capture_output=True, text=True,
            encoding="utf-8", timeout=20,
        )

    def assert_result(self, process, returncode=0):
        self.assertEqual(process.returncode, returncode, process.stderr or process.stdout)
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def assert_error(self, process):
        self.assertEqual(process.returncode, 2, process.stderr or process.stdout)
        self.assertEqual(process.stdout, "")
        self.assertNotIn("Traceback", process.stderr)
        error = json.loads(process.stderr)
        self.assertTrue(error["error"])
        self.assertTrue(error["type"])
        return error

    def prepare_journal(self):
        definition = self.root / "completed.json"
        definition.write_text(json.dumps({
            "name": "backup-success",
            "tasks": [
                {"id": "prepare", "op": "write_json",
                 "params": {"path": "input.json", "data": {"value": "preserved"}}},
                {"id": "report", "op": "collect", "needs": ["prepare"],
                 "params": {"path": "report.json"}},
            ],
        }), encoding="utf-8")
        completed = self.assert_result(self.cli(
            "run", definition, "--run-id", "completed", "--db", self.database,
            "--workdir", self.completed_workdir,
        ))
        failed = self.assert_result(self.cli(
            "run", RECOVERY_WORKFLOW, "--run-id", "failed", "--db", self.database,
            "--workdir", self.failed_workdir,
        ), 1)
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(failed["status"], "failed")
        return completed, failed

    def database_snapshot(self, database=None):
        database = self.database if database is None else database
        with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
            return {
                "schema": connection.execute(
                    "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name",
                ).fetchall(),
                "version": connection.execute("PRAGMA user_version").fetchone()[0],
                "runs": connection.execute("SELECT * FROM runs ORDER BY id").fetchall(),
                "tasks": connection.execute("SELECT * FROM tasks ORDER BY run_id, task_id").fetchall(),
                "events": connection.execute("SELECT * FROM events ORDER BY seq").fetchall(),
                "sequence": connection.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall(),
                "check": connection.execute("PRAGMA quick_check").fetchall(),
            }

    def backup(self, destination=None):
        destination = self.destination if destination is None else destination
        return self.assert_result(self.cli("backup", "--db", self.database, "--output", destination))

    def test_backup_copies_all_runs_states_events_and_schema_without_artifact_files(self):
        self.prepare_journal()
        before = self.database_snapshot()
        source_content = self.database.read_bytes()
        artifacts = {
            path: (path.read_bytes(), path.stat().st_mtime_ns)
            for workdir in (self.completed_workdir, self.failed_workdir)
            for path in workdir.rglob("*") if path.is_file()
        }

        result = self.backup()

        self.assertEqual(set(result), {"source", "destination", "bytes", "sha256"})
        self.assertEqual(result["source"], str(self.database.resolve()))
        self.assertEqual(result["destination"], str(self.destination.resolve()))
        self.assertEqual(list(self.backups.iterdir()), [self.destination])
        backup_content = self.destination.read_bytes()
        self.assertEqual(result["bytes"], len(backup_content))
        self.assertEqual(result["sha256"], sha256(backup_content).hexdigest())
        self.assertEqual(self.database_snapshot(self.destination), before)
        self.assertEqual(before["check"], [("ok",)])
        self.assertEqual(self.database_snapshot(), before)
        self.assertEqual(self.database.read_bytes(), source_content)
        for path, state in artifacts.items():
            with self.subTest(artifact=path):
                self.assertEqual((path.read_bytes(), path.stat().st_mtime_ns), state)
        for run_id in ("completed", "failed"):
            with self.subTest(run_id=run_id):
                source_check = self.assert_result(self.cli("check", run_id, "--db", self.database))
                copy_check = self.assert_result(self.cli("check", run_id, "--db", self.destination))
                self.assertEqual(copy_check, source_check)

    def test_backup_can_resume_failed_run_in_original_workdir_without_changing_source_journal(self):
        _, failed = self.prepare_journal()
        before = self.database_snapshot()
        original_work = self.failed_workdir / "data" / "source.json"
        original_state = (original_work.read_bytes(), original_work.stat().st_mtime_ns)
        self.backup()

        resumed = self.assert_result(self.cli("resume", "failed", "--db", self.destination))

        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual(resumed["digest"], failed["digest"])
        self.assertEqual(resumed["tasks"]["prepare"], failed["tasks"]["prepare"])
        self.assertEqual(resumed["tasks"]["gate"]["attempts"], 2)
        self.assertTrue((self.failed_workdir / "report.json").is_file())
        self.assertEqual((original_work.read_bytes(), original_work.stat().st_mtime_ns), original_state)
        self.assertEqual(self.database_snapshot(), before)
        still_failed = self.assert_result(self.cli("inspect", "failed", "--db", self.database))
        self.assertEqual(still_failed, failed)
        self.assertFalse((self.backups / "work").exists())
        checked = self.assert_result(self.cli("check", "failed", "--db", self.destination))
        self.assertTrue(checked["ok"])
        self.assertEqual(checked["status"], "succeeded")

    def test_backup_includes_latest_committed_wal_without_checkpointing_source(self):
        self.prepare_journal()
        with closing(sqlite3.connect(self.database, isolation_level=None)) as writer:
            self.assertEqual(writer.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            writer.execute("PRAGMA wal_autocheckpoint = 0")
            self.assert_result(self.cli(
                "run", RECOVERY_WORKFLOW, "--run-id", "latest", "--db", self.database,
                "--workdir", self.root / "latest-work",
            ), 1)
            wal = Path(str(self.database) + "-wal")
            self.assertTrue(wal.is_file())
            self.assertGreater(wal.stat().st_size, 0)
            main_content, wal_content = self.database.read_bytes(), wal.read_bytes()
            before = self.database_snapshot()

            self.backup()

            self.assertEqual(self.database.read_bytes(), main_content)
            self.assertEqual(wal.read_bytes(), wal_content)
            self.assertEqual(self.database_snapshot(self.destination), before)
            self.assertEqual(self.database_snapshot(), before)
            latest = self.assert_result(self.cli("inspect", "latest", "--db", self.destination))
            self.assertEqual(latest["status"], "failed")
            self.assertEqual(latest["tasks"]["prepare"]["status"], "succeeded")
            self.assertEqual(latest["tasks"]["gate"]["attempts"], 1)

    def test_existing_destination_is_never_overwritten(self):
        self.prepare_journal()
        content = b"a file owned by the operator\n"
        self.destination.write_bytes(content)
        modified_at = self.destination.stat().st_mtime_ns
        before = self.database_snapshot()

        self.assert_error(self.cli("backup", "--db", self.database, "--output", self.destination))

        self.assertEqual(self.destination.read_bytes(), content)
        self.assertEqual(self.destination.stat().st_mtime_ns, modified_at)
        self.assertEqual(list(self.backups.iterdir()), [self.destination])
        self.assertEqual(self.database_snapshot(), before)

    def test_missing_destination_parent_is_not_created(self):
        self.prepare_journal()
        destination = self.backups / "missing" / "copy.sqlite"
        before = self.database_snapshot()

        self.assert_error(self.cli("backup", "--db", self.database, "--output", destination))

        self.assertFalse(destination.parent.exists())
        self.assertEqual(list(self.backups.iterdir()), [])
        self.assertEqual(self.database_snapshot(), before)

    def test_missing_source_is_a_structured_error_without_creating_it(self):
        self.assert_error(self.cli("backup", "--db", self.database, "--output", self.destination))
        self.assertFalse(self.database.parent.exists())
        self.assertFalse(self.destination.exists())
        self.assertEqual(list(self.backups.iterdir()), [])

    def test_unsupported_schema_and_incomplete_source_leave_no_staging_files(self):
        for version in (0, 1, 999):
            with self.subTest(version=version):
                source = self.root / f"invalid-{version}.sqlite"
                with closing(sqlite3.connect(source)) as connection:
                    connection.execute("CREATE TABLE unrelated (value INTEGER)")
                    connection.execute(f"PRAGMA user_version = {version}")
                    connection.commit()
                source_content = source.read_bytes()
                self.assert_error(self.cli("backup", "--db", source, "--output", self.destination))
                self.assertEqual(source.read_bytes(), source_content)
                self.assertFalse(self.destination.exists())
                self.assertEqual(list(self.backups.iterdir()), [])

    def test_source_and_reserved_live_sidecar_destinations_are_rejected(self):
        self.prepare_journal()
        before = self.database_snapshot()
        source_content = self.database.read_bytes()
        source_files = {path.name for path in self.database.parent.iterdir()}
        for suffix in ("", "-wal", "-shm", "-journal"):
            with self.subTest(suffix=suffix):
                destination = Path(str(self.database) + suffix)
                self.assert_error(self.cli("backup", "--db", self.database, "--output", destination))
                self.assertEqual(self.database.read_bytes(), source_content)
                self.assertEqual({path.name for path in self.database.parent.iterdir()}, source_files)
                self.assertEqual(self.database_snapshot(), before)

    def test_destination_inside_any_recorded_workdir_is_rejected_even_when_workdir_is_missing(self):
        self.prepare_journal()
        before = self.database_snapshot()
        for path in self.completed_workdir.iterdir():
            path.unlink()
        self.completed_workdir.rmdir()
        destinations = [self.failed_workdir / "backup.sqlite", self.completed_workdir]
        for destination in destinations:
            with self.subTest(destination=destination):
                self.assert_error(self.cli("backup", "--db", self.database, "--output", destination))
                self.assertFalse(destination.exists())
                self.assertEqual(self.database_snapshot(), before)
        self.assertFalse(self.completed_workdir.exists())
        self.assertEqual(list(self.backups.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
