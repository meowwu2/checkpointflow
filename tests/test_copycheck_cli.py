"""Real process contracts for saved-report copy reconciliation."""

import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

from checkpointflow.exporting import export_run
from tests import test_copying

REPOSITORY=Path(__file__).resolve().parents[1]


class CopyCheckCliTests(unittest.TestCase):
    def setUp(self):
        test_copying.SelectedCopyTests.setUp(self)
        self.environment={**os.environ,'PYTHONPATH':str(REPOSITORY)}
        self.report_file=self.root/'copy-report.json'

    def cli(self,code,*args):
        result=subprocess.run([sys.executable,'-m','checkpointflow',*map(str,args)],cwd=self.root,
                              env=self.environment,capture_output=True,encoding='utf-8',timeout=30)
        self.assertEqual(result.returncode,code,result.stderr or result.stdout)
        self.assertNotIn('Traceback',result.stderr)
        if code==2 or code==130:
            self.assertEqual(result.stdout,'')
            return json.loads(result.stderr)
        self.assertEqual(result.stderr,'')
        return json.loads(result.stdout)

    def copy_args(self):
        return ['copy-files','source','--db',str(self.db),'--workdir',str(self.work),
                '--output',str(self.output),'--task','first','--task','second']

    def save(self,report):
        self.report_file.write_text(json.dumps(report,ensure_ascii=True),encoding='utf-8-sig')

    def test_bom_report_is_checked_after_source_and_journal_are_unavailable(self):
        report=self.cli(0,*self.copy_args())
        self.save(report)
        raw=self.db.read_bytes()
        saved=self.report_file.read_bytes()
        snapshot={p.relative_to(self.output).as_posix():(p.read_bytes(),p.stat().st_mtime_ns)
                  for p in self.output.rglob('*') if p.is_file()}
        old_source=self.root/'unavailable-source'
        old_db=self.root/'unavailable.sqlite'
        for source,target in ((self.work,old_source),(self.db,old_db)):
            self.assertTrue(source.resolve().is_relative_to(self.root))
            self.assertTrue(target.absolute().is_relative_to(self.root))
            source.rename(target)
        checked=self.cli(0,'check-copy',self.report_file,'--workdir',self.output)
        self.assertTrue(checked['ok'])
        self.assertEqual(checked['format'],'checkpointflow.copy-check')
        self.assertFalse(checked['scope']['resumable'])
        self.assertEqual(old_db.read_bytes(),raw)
        self.assertEqual(self.report_file.read_bytes(),saved)
        self.assertEqual({p.relative_to(self.output).as_posix():(p.read_bytes(),p.stat().st_mtime_ns)
                          for p in self.output.rglob('*') if p.is_file()},snapshot)

    def test_real_failed_copy_envelope_explains_prefix_stage_and_unlisted_file(self):
        script="""import sys
sys.path.insert(0,sys.argv[1])
from pathlib import Path
from checkpointflow import copying
from checkpointflow.cli import main
original=copying._copy_stream
def fail(source,stream,expected):
    if source.name=='b.json':
        (Path(sys.argv[2])/'external.keep').write_bytes(b'external')
        stream.write(b'partial')
        raise OSError('injected second-file write failure')
    return original(source,stream,expected)
copying._copy_stream=fail
raise SystemExit(main(sys.argv[3:]))
"""
        before=export_run(self.db,'source')
        result=subprocess.run([sys.executable,'-I','-S','-c',script,str(REPOSITORY),str(self.output),*self.copy_args()],
                              cwd=self.root,capture_output=True,encoding='utf-8',timeout=30)
        self.assertEqual(result.returncode,1,result.stderr)
        self.assertEqual(result.stdout,'')
        envelope=json.loads(result.stderr)
        self.assertEqual(envelope['type'],'FileCopyError')
        self.save(envelope)
        checked=self.cli(1,'check-copy',self.report_file,'--workdir',self.output)
        self.assertEqual([f['target']['status'] for f in checked['files']],['ok','missing'])
        self.assertEqual(checked['files'][1]['staging']['status'],'modified')
        self.assertIn({'path':'external.keep','kind':'file'},checked['inventory']['unlisted'])
        self.assertEqual((self.output/'external.keep').read_bytes(),b'external')
        self.assertEqual(export_run(self.db,'source'),before)

    def test_drift_and_inventory_truncation_return_diagnostic_json_one(self):
        report=self.cli(0,*self.copy_args())
        self.save(report)
        original=(self.output/'a.json').read_bytes()
        (self.output/'a.json').write_bytes(b'9\n')
        checked=self.cli(1,'check-copy',self.report_file,'--workdir',self.output)
        self.assertEqual(checked['files'][0]['target']['status'],'modified')
        self.assertTrue(checked['files'][0]['reported']['verified'])
        (self.output/'a.json').write_bytes(original)
        checked=self.cli(1,'check-copy',self.report_file,'--workdir',self.output,'--max-entries',1)
        self.assertTrue(checked['selected_bytes_match'])
        self.assertFalse(checked['inventory']['complete'])
        self.assertEqual(checked['inventory']['scanned_entries'],1)
        self.assertTrue(self.cli(0,'check-copy',self.report_file,'--workdir',self.output,'--max-entries',100)['ok'])

    def test_malformed_json_labels_and_limits_are_structured_two_and_create_nothing(self):
        report=self.cli(0,*self.copy_args())
        for raw in ('{"x":1,"x":2}','{"x":NaN}','{'):
            self.report_file.write_text(raw,encoding='utf-8')
            self.cli(2,'check-copy',self.report_file,'--workdir',self.root/'missing')
        report['files'][0]['path']='../outside'
        self.save(report)
        self.assertEqual(self.cli(2,'check-copy',self.report_file,'--workdir',self.root/'missing')['type'],'WorkflowError')
        report['files'][0]['path']='a.json'
        self.save(report)
        self.assertEqual(self.cli(2,'check-copy',self.report_file,'--workdir',self.output,'--max-entries',0)['type'],'WorkflowError')
        self.assertEqual(self.cli(2,'check-copy',self.report_file,'--workdir',self.root/'missing')['type'],'WorkflowError')
        self.assertFalse((self.root/'missing').exists())

    def test_post_acceptance_interrupt_stays_unknown_even_when_current_bytes_match(self):
        script="""import sys
sys.path.insert(0,sys.argv[1])
from checkpointflow import copying
from checkpointflow.cli import main
publish=copying._publish
def stop(stage,target):
    publish(stage,target)
    raise KeyboardInterrupt
copying._publish=stop
raise SystemExit(main(sys.argv[2:]))
"""
        args=self.copy_args()[:-2]  # Only first selected file, so current target may be fully present.
        result=subprocess.run([sys.executable,'-I','-S','-c',script,str(REPOSITORY),*args],cwd=self.root,
                              capture_output=True,encoding='utf-8',timeout=30)
        self.assertEqual(result.returncode,130,result.stderr)
        envelope=json.loads(result.stderr)
        self.assertIsNone(envelope['copy']['files'][0]['published'])
        self.save(envelope)
        checked=self.cli(0,'check-copy',self.report_file,'--workdir',self.output)
        self.assertTrue(checked['selected_bytes_match'])
        self.assertIsNone(checked['files'][0]['reported']['published'])
        self.assertFalse(checked['files'][0]['reported']['verified'])
        self.assertFalse(checked['reported']['data_complete'])
        self.assertFalse(checked['scope']['ownership_authenticated'])
