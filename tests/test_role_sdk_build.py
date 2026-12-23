import argparse
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
import sdk_build


class SDKBuildGuardTests(unittest.TestCase):
    def test_dispatch_arrays_do_not_prevent_build_or_hide_live_owner(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(sdk_build, 'build') as build:
            directory = Path(tmp)
            args = argparse.Namespace(experiment=tmp, engine='storm')
            (directory / 'history_dispatch.json').write_text(json.dumps([{'pid': 1234}]))
            with patch.object(sdk_build, 'current', return_value=directory):
                sdk_build.run(args)
                build.assert_called_once_with(args)
                build.reset_mock()
                (directory / 'active.json').write_text(json.dumps({'pid': 1234, 'pid_creation': 12.0}))
                with patch.object(sdk_build.psutil, 'Process') as process, \
                     patch.object(sdk_build.psutil, 'pid_exists', return_value=True):
                    process.return_value.parents.return_value = []
                    process.return_value.create_time.return_value = 12.0
                    process.return_value.cmdline.return_value = ['python', 'benchmark/roles/gate_queue.py']
                    with self.assertRaisesRegex(RuntimeError, 'Measured queue remains live'):
                        sdk_build.run(args)
                    build.assert_not_called()
                    process.return_value.create_time.return_value = 13.0
                    sdk_build.run(args)
                    build.assert_called_once_with(args)
