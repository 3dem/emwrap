# **************************************************************************
# *
# * Authors:     J.M. de la Rosa Trevin (delarosatrevin@gmail.com)
# *
# * This program is free software; you can redistribute it and/or modify
# * it under the terms of the GNU General Public License as published by
# * the Free Software Foundation; either version 3 of the License, or
# * (at your option) any later version.
# *
# * This program is distributed in the hope that it will be useful,
# * but WITHOUT ANY WARRANTY; without even the implied warranty of
# * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# * GNU General Public License for more details.
# *
# **************************************************************************

""" Unit tests for the queue dry run (emwrap.base.queue_test), no cluster
needed:

    python -m unittest emwrap.tests.test_queue_test
"""

import json
import os
import shutil
import tempfile
import unittest
import unittest.mock

from emwrap.base import queue_test
from emwrap.base.config import ProcessingConfig

TEMPLATE = """#!/bin/bash
#BSUB -q {queue_name}
#BSUB -n {cpus}
#BSUB -R "rusage[mem={mem}]"
{gpu_line}
cd {working_dir}
{command}
"""


class TestQueueDryRun(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='emwrap_qtest_')
        self.template = os.path.join(self.tmp, 'lsf_template.txt')
        self._write(self.template, TEMPLATE)
        self.queue = {'name': 'cryo', 'template': self.template,
                      'submit': 'bsub {job_script}', 'cancel': 'bkill {job_id}',
                      'params': [{'name': 'mem', 'default': 5000}]}
        # The test project goes to the site folder (no 'queue_tests_dir')
        patch = unittest.mock.patch.object(ProcessingConfig, 'get_site_dir',
                                           return_value=self.tmp)
        patch.start()
        self.addCleanup(patch.stop)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    @staticmethod
    def _write(path, text):
        with open(path, 'w') as f:
            f.write(text)

    @staticmethod
    def _config(config):
        """ The merged config for the test (no built-in or site file). """
        return unittest.mock.patch.object(ProcessingConfig, '_get_config',
                                          lambda key='', default=None: config)

    def _run(self, **kwargs):
        with self._config({'queues': [self.queue]}):
            return queue_test.dry_run(self.queue, **kwargs)

    def _status(self, result):
        return {s['id']: s['status'] for s in result['steps']}

    def test_renders_script_and_submit(self):
        result = self._run(cpus=4, gpus=2, qparams={'mem': 8000})
        self.assertTrue(result['ok'])
        self.assertEqual(self._status(result)['render'], 'ok')
        self.assertEqual(self._status(result)['syntax'], 'ok')
        folder = os.path.join(self.tmp, '.queue-tests', 'cryo-dry-run', 'Test001')
        self.assertEqual(result['script_file'], os.path.join(folder, 'job.script'))
        self.assertEqual(result['submit_cmd'], f"bsub {result['script_file']}")
        script = result['script']
        self.assertIn('#BSUB -q cryo', script)
        self.assertIn('#BSUB -n 20', script)  # 2 GPUs x 10 cores per GPU
        self.assertIn('rusage[mem=8000]', script)
        self.assertIn('#BSUB -gpu "num=2/host:mode=shared"', script)
        self.assertIn('-i Test001/job.star -o Test001', script)
        # Nothing written: no test project
        self.assertFalse(os.path.exists(os.path.join(self.tmp, '.queue-tests')))

    def test_param_defaults(self):
        result = self._run(cpus=2)
        self.assertIn('rusage[mem=5000]', result['script'])
        self.assertIn('#BSUB -n 2', result['script'])

    def test_errors_stop_the_run(self):
        del self.queue['submit']
        result = self._run()
        self.assertFalse(result['ok'])
        self.assertEqual(self._status(result),
                         {'checks': 'error', 'render': 'skipped', 'syntax': 'skipped'})
        self.assertIsNone(result['script'])

    def test_render_error(self):
        self.queue['cpu_only'] = True
        result = self._run(gpus=1)
        self.assertFalse(result['ok'])
        self.assertEqual(self._status(result)['render'], 'error')
        self.assertIn('CPU-only', result['steps'][1]['message'])

    def test_bash_syntax_error(self):
        self._write(self.template, TEMPLATE + 'if [ -n "{cpus}" ]; then\n')
        result = self._run()
        self.assertFalse(result['ok'])
        if self._status(result)['syntax'] != 'warning':  # no bash
            self.assertEqual(self._status(result)['syntax'], 'error')
            self.assertIn('job.script', result['steps'][2]['output'])

    def test_none_queue(self):
        result = queue_test.dry_run({'name': 'None'})
        self.assertTrue(result['ok'])
        self.assertIsNone(result['script'])

    def test_queue_tests_dir_key(self):
        other = os.path.join(self.tmp, 'qtests')
        with self._config({'queues': [self.queue], 'queue_tests_dir': other}):
            self.assertEqual(queue_test.get_queue_tests_dir(), other)
            result = queue_test.dry_run(self.queue)
        self.assertTrue(result['script_file'].startswith(other + os.sep))

    def test_find_queue_in_text(self):
        text = json.dumps({'queues': [dict(self.queue, name='other')]})
        self.assertEqual(queue_test.find_queue('other', text)['submit'],
                         'bsub {job_script}')
        with self.assertRaises(Exception):
            queue_test.find_queue('missing', text)


if __name__ == '__main__':
    unittest.main()
