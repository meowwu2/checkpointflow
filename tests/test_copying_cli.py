"""New-directory copies through real CLI processes, including injected interruption."""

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


class SelectedCopyCliTests(unittest.TestCase):
    def setUp(self):
        base=REPOSITORY/'.local/test-temp'
        base.mkdir(parents=True,exist_ok=True)
        temporary=tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name).resolve()
        self.db=self.root/'journal.sqlite'
        self.work=self.root/'source'
        self.output=self.root/'copy'
        self.work.mkdir()
        (self.work/'input.bin').write_bytes(b'before')
        definition=self.root/'workflow.json'
        shutil.copy2(REPOSITORY/'examples/supersession.json',definition)
        self.environment={**os.environ,'PYTHONPATH':str(REPOSITORY)}
        self.cli(1,'run',definition,'--db',self.db,'--workdir',self.work,'--run-id','source')
        definition.unlink()

    def args(self,*tasks):
        args=['copy-files','source','--db',str(self.db),'--workdir',str(self.work),'--output',str(self.output)]
        for task in tasks or ('writer',): args+=['--task',task]
        return args

    def cli(self,expected,*args):
        result=subprocess.run([sys.executable,'-m','checkpointflow',*map(str,args)],cwd=self.root,
            env=self.environment,capture_output=True,text=True,encoding='utf-8',timeout=25)
        self.assertEqual(result.returncode,expected,result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout,'')
            self.assertNotIn('Traceback',result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def test_copy_then_mapped_resume_preserves_success_and_budget(self):
        before=export_run(self.db,'source')
        data=(self.work/'input.bin').read_bytes()
        metadata=data,(self.work/'input.bin').stat().st_mtime_ns
        copied=self.cli(0,*self.args())
        self.assertEqual(copied['format'],'checkpointflow.selected-file-copy')
        self.assertTrue(copied['data_complete'])
        self.assertFalse(copied['scope']['atomic_batch'])
        self.assertEqual(copied['summary']['verified'],1)
        self.assertEqual([p.name for p in self.output.iterdir()],['input.bin'])
        self.assertEqual(export_run(self.db,'source'),before)
        self.assertEqual(((self.work/'input.bin').read_bytes(),(self.work/'input.bin').stat().st_mtime_ns),metadata)
        self.assertEqual(self.cli(2,*self.args())['type'],'WorkflowError')
        self.cli(0,'cancel','source','--db',self.db)
        cancelled=export_run(self.db,'source')
        self.cli(0,'fork','source','--db',self.db,'--run-id','child','--workdir',self.output)
        resumed=self.cli(0,'resume','child','--db',self.db,'--preflight','--jobs',2)
        self.assertEqual(resumed['tasks']['writer']['attempts'],1)
        self.assertEqual(resumed['tasks']['gate']['attempts'],2)
        self.assertEqual(export_run(self.db,'source'),cancelled)
        self.assertEqual((self.output/'input.bin').read_bytes(),data)

    def test_source_difference_has_copy_report_and_no_output_tree(self):
        (self.work/'input.bin').write_bytes(b'drift')
        raw=self.db.read_bytes()
        error=self.cli(1,*self.args())
        self.assertEqual(error['type'],'FileCopyError')
        self.assertEqual(error['copy']['phase'],'source_check')
        self.assertFalse(error['copy']['output_created'])
        self.assertFalse(error['copy']['source_check']['ok'])
        self.assertFalse(self.output.exists())
        self.assertEqual(self.db.read_bytes(),raw)

    def test_invalid_choices_and_missing_required_output_never_create_target(self):
        for tasks in (('reader','writer'),('report',),('gate',),('unknown',),('writer','writer')):
            self.assertEqual(self.cli(2,*self.args(*tasks))['type'],'WorkflowError')
            self.assertFalse(self.output.exists())
        args=self.args()
        position=args.index('--output')
        del args[position:position+2]
        result=subprocess.run([sys.executable,'-m','checkpointflow',*args],cwd=self.root,
            env=self.environment,capture_output=True,text=True,encoding='utf-8',timeout=25)
        self.assertEqual(result.returncode,2)
        self.assertEqual(result.stdout,'')
        self.assertIn('required',result.stderr)

    def test_injected_control_interrupt_returns_130_with_uncertain_publication(self):
        script="""import sys
sys.path.insert(0,sys.argv[1])
import checkpointflow.copying as copying
from checkpointflow.cli import main
publish=copying._publish
def interrupted(stage,target):
    publish(stage,target)
    raise KeyboardInterrupt
copying._publish=interrupted
raise SystemExit(main(sys.argv[2:]))
"""
        raw=self.db.read_bytes()
        result=subprocess.run([sys.executable,'-I','-S','-c',script,str(REPOSITORY),*self.args()],
            cwd=self.root,capture_output=True,text=True,encoding='utf-8',timeout=25)
        self.assertEqual(result.returncode,130,result.stderr)
        self.assertEqual(result.stdout,'')
        error=json.loads(result.stderr)
        self.assertEqual(error['type'],'FileCopyInterrupted')
        self.assertTrue(error['copy']['output_created'])
        self.assertIsNone(error['copy']['files'][0]['published'])
        self.assertFalse(error['copy']['data_complete'])
        self.assertEqual((self.output/'input.bin').read_bytes(),(self.work/'input.bin').read_bytes())
        self.assertEqual(self.db.read_bytes(),raw)
