"""Verify explicit checkpoint versions through isolated CLI processes."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.exporting import export_run


REPOSITORY=Path(__file__).resolve().parents[1]


class SelectedFileCliTests(unittest.TestCase):
    def setUp(self):
        base=REPOSITORY/'.local/test-temp'
        base.mkdir(parents=True,exist_ok=True)
        temporary=tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name).resolve()
        self.db=self.root/'journal.sqlite'
        self.work=self.root/'original'
        self.target=self.root/'candidate'
        self.work.mkdir()
        (self.work/'input.bin').write_bytes(b'before')
        self.definition=self.root/'workflow.json'
        shutil.copy2(REPOSITORY/'examples/supersession.json',self.definition)
        self.environment={**os.environ,'PYTHONPATH':str(REPOSITORY)}
        self.cli(1,'run',self.definition,'--run-id','source','--workdir',self.work)
        shutil.copytree(self.work,self.target)
        self.definition.unlink()

    def command(self,*args):
        return subprocess.run([sys.executable,'-m','checkpointflow',*map(str,args),'--db',str(self.db)],
            cwd=self.root,env=self.environment,capture_output=True,text=True,encoding='utf-8',timeout=25)

    def cli(self,expected,*args):
        result=self.command(*args)
        self.assertEqual(result.returncode,expected,result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout,'')
            self.assertNotIn('Traceback',result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def test_versions_have_distinct_results_and_matching_old_bytes_do_not_authorize_resume(self):
        before=export_run(self.db,'source')
        offline=self.root/'offline-original'
        self.assertTrue(self.work.resolve().is_relative_to(self.root))
        self.assertTrue(offline.absolute().is_relative_to(self.root))
        self.work.rename(offline)
        raw=self.db.read_bytes()
        writer=self.cli(0,'verify-files','source','--task','writer','--workdir',self.target)
        self.assertEqual(writer['format'],'checkpointflow.selected-file-check')
        self.assertFalse(writer['scope']['execution_admission'])
        reader=self.cli(1,'verify-files','source','--task','reader','--workdir',self.target)
        self.assertEqual(reader['files'][0]['status'],'modified')
        (self.target/'input.bin').write_bytes(b'before')
        old=self.cli(0,'verify-files','source','--task','reader','--workdir',self.target)
        self.assertTrue(old['ok'])
        self.assertFalse(self.cli(1,'preflight','source','--workdir',self.target)['ok'])
        self.assertEqual(self.db.read_bytes(),raw)
        self.assertEqual(export_run(self.db,'source'),before)
        self.assertFalse(self.work.exists())
        self.assertEqual(sorted(p.name for p in self.target.iterdir()),['input.bin'])

    def test_conflicting_unknown_and_unfinished_choices_are_structured_errors(self):
        for tasks in (('reader','writer'),('report',),('gate',),('unknown',),('writer','writer')):
            args=['verify-files','source','--workdir',str(self.target)]
            for task in tasks:
                args+=['--task',task]
            error=self.cli(2,*args)
            self.assertEqual(error['type'],'WorkflowError')
            self.assertNotIn('files',error)

    def test_missing_target_and_missing_database_do_not_create_paths(self):
        missing=self.root/'missing-work'
        self.assertEqual(self.cli(2,'verify-files','source','--task','writer','--workdir',missing)['type'],'WorkflowError')
        self.assertFalse(missing.exists())
        self.db=self.root/'missing-db/journal.sqlite'
        self.assertEqual(self.cli(2,'verify-files','source','--task','writer','--workdir',self.target)['type'],'WorkflowError')
        self.assertFalse(self.db.parent.exists())

    def test_both_task_choice_and_candidate_directory_are_mandatory(self):
        for args in (('verify-files','source','--task','writer'),
                     ('verify-files','source','--workdir',self.target)):
            result=self.command(*args)
            self.assertEqual(result.returncode,2)
            self.assertEqual(result.stdout,'')
            self.assertIn('required',result.stderr)
            self.assertNotIn('Traceback',result.stderr)
