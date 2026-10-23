"""Exercise process death after file publication but before success is committed."""

from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.journal import Journal
from checkpointflow.runner import resume_run


REPOSITORY = Path(__file__).resolve().parents[1]

_CRASH_AFTER_PUBLICATION = """
from pathlib import Path
import os
import sys
import checkpointflow.runner as runner
from checkpointflow.model import load_workflow

original = runner.execute_operation

def publish_then_exit(task, root, attempt, inputs):
    result = original(task, root, attempt, inputs)
    if task.id == 'publish':
        os._exit(92)
    return result

runner.execute_operation = publish_then_exit
runner.run_workflow(load_workflow(sys.argv[1]), Path(sys.argv[2]),
                    Path(sys.argv[3]), 'publication-crash')
"""


class PublicationRecoveryTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "publication-crash"

    def crash_after_publication(self):
        definition = self.root / "workflow.json"
        definition.write_text(json.dumps({
            "name": "publication-recovery",
            "tasks": [
                {"id": "prepare", "op": "write_json",
                 "params": {"path": "input.json", "data": {"value": "complete"}}},
                {"id": "publish", "op": "collect", "needs": ["prepare"],
                 "params": {"path": "report.json", "on_conflict": "error"}},
                {"id": "digest", "op": "hash_file", "needs": ["publish"],
                 "params": {"path": "report.json"}},
            ],
        }), encoding="utf-8")
        process = subprocess.run(
            [sys.executable, "-c", _CRASH_AFTER_PUBLICATION, str(definition),
             str(self.database), str(self.workdir)],
            cwd=REPOSITORY, capture_output=True, text=True, encoding="utf-8", timeout=20,
        )
        self.assertEqual(process.returncode, 92, process.stderr or process.stdout)
        with Journal(self.database) as journal:
            self.assertEqual(journal.get_run(self.run_id)["status"], "running")
            states = journal.task_states(self.run_id)
            self.assertEqual(states["prepare"]["status"], "succeeded")
            self.assertEqual(states["prepare"]["attempts"], 1)
            self.assertEqual(states["publish"], {
                "status": "running", "attempts": 1, "result": None, "error": None,
            })
            self.assertEqual(states["digest"]["status"], "pending")
            self.assertEqual(states["digest"]["attempts"], 0)
            self.assertEqual(
                [(event["kind"], event["task_id"]) for event in journal.events(self.run_id)],
                [("run_created", None), ("task_started", "prepare"),
                 ("task_succeeded", "prepare"), ("task_started", "publish")],
            )
        report = self.workdir / "report.json"
        content = report.read_bytes()
        self.assertEqual(json.loads(content), {"prepare": states["prepare"]["result"]})
        self.assertEqual(list(self.workdir.glob(".checkpoint-*")), [])
        return report, content, states["prepare"]

    def test_resume_reuses_publication_after_process_dies_before_success_checkpoint(self):
        report, content, prepare = self.crash_after_publication()
        modified_at = report.stat().st_mtime_ns

        completed = resume_run(self.database, self.run_id)

        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["prepare"], prepare)
        self.assertEqual(completed["tasks"]["publish"]["status"], "succeeded")
        self.assertEqual(completed["tasks"]["publish"]["attempts"], 2)
        self.assertEqual(completed["tasks"]["digest"]["attempts"], 1)
        self.assertEqual(report.read_bytes(), content)
        self.assertEqual(report.stat().st_mtime_ns, modified_at)
        expected_result = {"path": "report.json", "bytes": len(content),
                           "sha256": sha256(content).hexdigest()}
        self.assertEqual(completed["tasks"]["publish"]["result"], expected_result)
        self.assertEqual(completed["tasks"]["digest"]["result"], expected_result)
        with Journal(self.database) as journal:
            events = journal.events(self.run_id)
        self.assertEqual(
            [(event["kind"], event["task_id"]) for event in events[4:]],
            [("task_interrupted", "publish"), ("task_started", "publish"),
             ("task_succeeded", "publish"), ("task_started", "digest"),
             ("task_succeeded", "digest"), ("run_succeeded", None)],
        )
        self.assertEqual(events[4]["payload"], {"attempt": 1})
        self.assertEqual(events[5]["payload"], {"attempt": 2})
        self.assertNotIn("task_failed", [event["kind"] for event in events])

    def test_resume_preserves_changed_publication_until_conflict_is_resolved(self):
        report, expected_content, prepare = self.crash_after_publication()
        changed_content = b'{"changed": true}\n'
        report.write_bytes(changed_content)
        changed_at = report.stat().st_mtime_ns

        failed = resume_run(self.database, self.run_id)

        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["prepare"], prepare)
        self.assertEqual(failed["tasks"]["publish"]["status"], "failed")
        self.assertEqual(failed["tasks"]["publish"]["attempts"], 2)
        self.assertIn("report.json", failed["tasks"]["publish"]["error"])
        self.assertIn("conflict", failed["tasks"]["publish"]["error"].lower())
        self.assertEqual(failed["tasks"]["digest"]["status"], "pending")
        self.assertEqual(failed["tasks"]["digest"]["attempts"], 0)
        self.assertEqual(report.read_bytes(), changed_content)
        self.assertEqual(report.stat().st_mtime_ns, changed_at)
        with Journal(self.database) as journal:
            failed_events = journal.events(self.run_id)
        self.assertEqual(
            [(event["kind"], event["task_id"]) for event in failed_events[4:]],
            [("task_interrupted", "publish"), ("task_started", "publish"),
             ("task_failed", "publish"), ("run_failed", None)],
        )
        self.assertEqual(failed_events[4]["payload"], {"attempt": 1})
        self.assertEqual(failed_events[5]["payload"], {"attempt": 2})

        report.write_bytes(expected_content)
        restored_at = report.stat().st_mtime_ns
        completed = resume_run(self.database, self.run_id)

        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["prepare"], prepare)
        self.assertEqual(completed["tasks"]["publish"]["attempts"], 3)
        self.assertIsNone(completed["tasks"]["publish"]["error"])
        self.assertEqual(completed["tasks"]["digest"]["status"], "succeeded")
        self.assertEqual(completed["tasks"]["digest"]["attempts"], 1)
        self.assertEqual(report.read_bytes(), expected_content)
        self.assertEqual(report.stat().st_mtime_ns, restored_at)
        with Journal(self.database) as journal:
            events = journal.events(self.run_id)
        self.assertEqual(events[:len(failed_events)], failed_events)
        self.assertEqual(
            [(event["kind"], event["task_id"]) for event in events[len(failed_events):]],
            [("task_started", "publish"), ("task_succeeded", "publish"),
             ("task_started", "digest"), ("task_succeeded", "digest"),
             ("run_succeeded", None)],
        )
        self.assertEqual(events[len(failed_events)]["payload"], {"attempt": 3})


if __name__ == "__main__":
    unittest.main()
