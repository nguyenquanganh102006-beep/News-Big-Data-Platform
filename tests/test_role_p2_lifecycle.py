"""Lifecycle failure/cleanup tests with Docker mocked; no engine evidence."""
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
import p2_component_lifecycle as lifecycle


class P2Lifecycle(unittest.TestCase):
    def execute(self,root,fail=None,repetition=0):
        experiment=root/'experiment';experiment.mkdir()
        (experiment/'checkpoints.json').write_text(json.dumps({'core_sha256':'core'}))
        calls=[]
        node={'running':True,'starts':0}
        specifications={item['script']:item for item in lifecycle.jobs('W0')}

        def command(args,**kwargs):
            calls.append(args)
            if 'up' in args and fail=='up':return SimpleNamespace(returncode=1)
            if 'up' in args:
                node['running']=True;node['starts']+=1
            if 'stop' in args and fail!='stop_ineffective':node['running']=False
            if 'run' in args:
                script=next(item for item in args if item.startswith('benchmark/roles/') and item.endswith('.py'))
                filename=Path(script).name
                if fail==filename:return SimpleNamespace(returncode=1)
                spec=specifications[filename]
                output=experiment/spec['directory']/str(len(calls))/spec['report']
                output.parent.mkdir(parents=True)
                output.write_text(json.dumps({'status':'passed','core_sha256':'core','dataset':'W0','business_source_unchanged':True}))
            return SimpleNamespace(returncode=0)

        def inspect(args,**kwargs):
            if args[:2]==['docker','ps']:return ''
            service=args[2].removeprefix('news-role-benchmark-').removesuffix('-1')
            return json.dumps([{'Id':service+'-id','Image':'image',
                'State':{'Running':node['running'] if service=='datanode' else True,'StartedAt':str(node['starts'])},
                'Config':{'Labels':{
                'com.docker.compose.project':'news-role-benchmark','com.docker.compose.service':service}}}])

        patches=[patch.object(lifecycle,'ROOT',root),patch.object(lifecycle,'current',return_value=experiment),
                 patch.object(lifecycle,'core_fingerprint',return_value='core'),
                 patch.object(lifecycle,'digest',return_value='sha'),
                 patch.object(lifecycle,'freeze_harness',return_value={}),
                 patch.object(lifecycle,'check_build',return_value=(root/'build.json',{'image_id':'image'})),
                 patch.object(lifecycle,'image_id',return_value=lifecycle.EXPECTED_BASE),
                 patch.object(lifecycle.psutil,'Process',return_value=SimpleNamespace(parents=lambda:[])),
                 patch.object(lifecycle.shutil,'disk_usage',return_value=SimpleNamespace(free=20*1024**3)),
                 patch.object(lifecycle.subprocess,'run',side_effect=command),
                 patch.object(lifecycle.subprocess,'check_output',side_effect=inspect)]
        from contextlib import ExitStack
        with ExitStack() as stack:
            for item in patches:stack.enter_context(item)
            args=SimpleNamespace(experiment=str(experiment),dataset='W0',build_queue='build.json',repetition=repetition,seed=20261207)
            if fail:
                with self.assertRaises(AssertionError):lifecycle.run(args)
            else:lifecycle.run(args)
        report=json.loads(next((experiment/'p2_checks').glob('*/component_validation.json')).read_text())
        return calls,report

    def test_success_requires_seven_reports_and_observed_restart_then_stops_private_hdfs(self):
        with tempfile.TemporaryDirectory() as directory:
            calls,report=self.execute(Path(directory))
            self.assertEqual(report['status'],'passed')
            self.assertEqual(len(report['steps']),7)
            self.assertTrue(all(item['status']=='passed' for item in report['steps']))
            self.assertTrue(report['datanode_restart']['stopped_state_observed'])
            self.assertNotEqual(report['datanode_restart']['before_started_at'],report['datanode_restart']['after_started_at'])
            self.assertEqual(calls[-1][-5:],['stop','--timeout','20','datanode','namenode'])

    def test_probe_failure_is_recorded_and_cleanup_still_runs(self):
        with tempfile.TemporaryDirectory() as directory:
            calls,report=self.execute(Path(directory),fail='format_trial.py')
            self.assertEqual(report['status'],'failed')
            self.assertEqual(len(report['steps']),1)
            self.assertEqual(report['steps'][0]['exit_code'],1)
            self.assertEqual(report['steps'][0]['status'],'failed')
            self.assertIn('stop',calls[-1])

    def test_success_exit_code_without_observed_stop_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            calls,report=self.execute(Path(directory),fail='stop_ineffective')
            self.assertEqual(report['status'],'failed')
            self.assertEqual(len(report['steps']),5)
            self.assertNotIn('datanode_restart',report)
            self.assertIn('stop',calls[-1])

    def test_startup_failure_still_attempts_cleanup_without_probes(self):
        with tempfile.TemporaryDirectory() as directory:
            calls,report=self.execute(Path(directory),fail='up')
            self.assertEqual(report['status'],'failed')
            self.assertEqual(report['steps'],[])
            self.assertFalse(any('run' in item for item in calls))
            self.assertIn('stop',calls[-1])

    def test_repeated_profile_tags_trials_without_passing_unsupported_options(self):
        with tempfile.TemporaryDirectory() as directory:
            calls,report=self.execute(Path(directory),repetition=2)
            self.assertEqual(report['repetition'],2)
            self.assertEqual(report['status'],'passed')
            measured=[item for item in calls if any(value.endswith(('format_trial.py','layout_trial.py')) for value in item)]
            self.assertEqual(len(measured),5)
            for command in measured:self.assertEqual(command[command.index('--repetition')+1],'2')
            others=[item for item in calls if any(value.endswith(('delta_probe.py','hdfs_recovery_probe.py')) for value in item)]
            for command in others:self.assertNotIn('--repetition',command)
            self.assertLess(report['case_order'].index('layout_hdfs'),report['case_order'].index('hdfs_restart_read'))


if __name__=='__main__':unittest.main()
