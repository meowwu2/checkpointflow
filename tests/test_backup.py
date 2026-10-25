from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.backup import backup_journal, _publish
from checkpointflow.journal import Journal, JournalError
from checkpointflow.model import WorkflowError, parse_workflow, canonical_json, workflow_digest
from checkpointflow.runner import run_workflow


class BackupPublicationTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.backups = self.root / "backups"
        self.backups.mkdir()
        self.destination = self.backups / "copy.sqlite"
        workflow = parse_workflow({"name": "backup", "tasks": [
            {"id": "output", "op": "write_json", "params": {"path": "out.json", "data": 7}}
        ]})
        run_workflow(workflow, self.database, self.workdir, "backup")
        self.source_bytes = self.database.read_bytes()

    def assert_no_staging(self):
        self.assertEqual(list(self.backups.glob(".checkpoint-backup-*")), [])
        self.assertEqual(self.database.read_bytes(), self.source_bytes)

    def test_destination_created_during_backup_is_never_overwritten(self):
        original = b"created by another process"

        def race(staged, destination):
            destination.write_bytes(original)
            _publish(staged, destination)

        with mock.patch("checkpointflow.backup._publish", side_effect=race):
            with self.assertRaises(FileExistsError):
                backup_journal(self.database, self.destination)
        self.assertEqual(self.destination.read_bytes(), original)
        self.assert_no_staging()

    def test_partial_copy_error_leaves_no_final_or_staging_file(self):
        def partial_copy(journal, destination):
            Path(destination).write_bytes(b"partial database")
            raise JournalError("injected copy failure")

        with mock.patch.object(Journal, "backup_to", partial_copy):
            with self.assertRaisesRegex(JournalError, "copy failure"):
                backup_journal(self.database, self.destination)
        self.assertFalse(self.destination.exists())
        self.assert_no_staging()

    def test_publish_error_does_not_fall_back_to_overwrite(self):
        with mock.patch("checkpointflow.backup._publish", side_effect=PermissionError("publish denied")):
            with self.assertRaisesRegex(PermissionError, "publish denied"):
                backup_journal(self.database, self.destination)
        self.assertFalse(self.destination.exists())
        self.assert_no_staging()

    def test_workdir_introduced_in_copied_snapshot_is_rechecked(self):
        original_backup = Journal.backup_to
        workflow = parse_workflow({"name": "late-run", "tasks": []})

        def copy_with_new_run(journal, destination):
            original_backup(journal, destination)
            with Journal(destination) as copied:
                copied.initialize_run("late-run", workflow_digest(workflow), json.dumps({
                    "workflow": json.loads(canonical_json(workflow)),
                    "workdir": str(self.backups),
                }), ())

        with mock.patch.object(Journal, "backup_to", copy_with_new_run):
            with self.assertRaisesRegex(WorkflowError, "workdir.*late-run"):
                backup_journal(self.database, self.destination)
        self.assertFalse(self.destination.exists())
        self.assert_no_staging()
        with Journal(self.database, read_only=True) as source:
            self.assertEqual([run["id"] for run in source.list_runs()], ["backup"])

    def test_invalid_source_definition_is_rejected_before_staging(self):
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("UPDATE runs SET workflow_digest = 'wrong'")
            connection.commit()
        with self.assertRaisesRegex(WorkflowError, "fingerprint"):
            backup_journal(self.database, self.destination)
        self.assertFalse(self.destination.exists())
        self.assertEqual(list(self.backups.iterdir()), [])

    def test_inconsistent_foreign_keys_in_copy_prevent_publication(self):
        original_backup = Journal.backup_to

        def copy_with_broken_reference(journal, destination):
            original_backup(journal, destination)
            with closing(sqlite3.connect(destination)) as connection:
                connection.execute("INSERT INTO tasks (run_id, task_id, position, status) "
                                   "VALUES ('missing-run', 'orphan', 0, 'pending')")
                connection.commit()

        with mock.patch.object(Journal, "backup_to", copy_with_broken_reference):
            with self.assertRaisesRegex(JournalError, "foreign key"):
                backup_journal(self.database, self.destination)
        self.assertFalse(self.destination.exists())
        self.assert_no_staging()

    def test_source_lock_filename_is_reserved_even_if_absent(self):
        destination = self.database.with_name(self.database.name + ".future.lock")
        with self.assertRaisesRegex(WorkflowError, "auxiliary"):
            backup_journal(self.database, destination)
        self.assertFalse(destination.exists())

    def test_post_publication_cleanup_error_reports_the_created_backup(self):
        original_unlink = Path.unlink

        def denied(path, *args, **kwargs):
            if path.name.startswith(".checkpoint-backup-"):
                raise PermissionError("injected staging cleanup denial")
            return original_unlink(path, *args, **kwargs)

        with mock.patch.object(Path, "unlink", denied):
            result = backup_journal(self.database, self.destination)
        self.assertEqual(result["destination"], str(self.destination))
        self.assertTrue(result["warnings"])
        with Journal(self.destination, read_only=True) as copied:
            self.assertEqual(copied.get_run("backup")["status"], "succeeded")
        self.assertEqual(self.database.read_bytes(), self.source_bytes)
        for path in self.backups.glob(".checkpoint-backup-*"):
            path.unlink()

    def test_pre_publication_cleanup_error_preserves_both_failure_reasons(self):
        original_unlink = Path.unlink

        def denied(path, *args, **kwargs):
            if path.name.startswith(".checkpoint-backup-"):
                raise PermissionError("injected cleanup denial")
            return original_unlink(path, *args, **kwargs)

        with mock.patch("checkpointflow.backup._publish", side_effect=OSError("publish unavailable")), \
                mock.patch.object(Path, "unlink", denied):
            with self.assertRaisesRegex(JournalError, "publish unavailable.*cleanup denial"):
                backup_journal(self.database, self.destination)
        self.assertFalse(self.destination.exists())
        for path in self.backups.glob(".checkpoint-backup-*"):
            path.unlink()
        self.assert_no_staging()

    @unittest.skipUnless(hasattr(os, "symlink"), "symlinks are unavailable")
    def test_dangling_destination_symlink_is_occupied_not_redirected(self):
        redirected = self.backups / "redirected.sqlite"
        try:
            self.destination.symlink_to(redirected)
        except OSError:
            self.skipTest("symlink creation is unavailable on this host")
        with self.assertRaisesRegex(WorkflowError, "already exists"):
            backup_journal(self.database, self.destination)
        self.assertTrue(self.destination.is_symlink())
        self.assertFalse(redirected.exists())
        self.assert_no_staging()

    def test_parent_traversal_preserves_native_symlink_path_semantics(self):
        real_parent = self.root / "real"
        target_directory = real_parent / "child"
        target_directory.mkdir(parents=True)
        link = self.backups / "link"
        try:
            link.symlink_to(target_directory, target_is_directory=True)
        except OSError:
            self.skipTest("symlink creation is unavailable on this host")
        requested = link / ".." / "native.sqlite"
        expected = requested.resolve()
        result = backup_journal(self.database, requested)
        self.assertEqual(Path(result["destination"]), expected)
        self.assertTrue(expected.is_file())
        if os.name != "nt":
            self.assertEqual(expected, real_parent / "native.sqlite")
            self.assertFalse((self.backups / "native.sqlite").exists())
        self.assertEqual(list(real_parent.glob(".checkpoint-backup-*")), [])
