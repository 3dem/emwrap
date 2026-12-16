"""
Editing the site layer of the emwrap config (SiteConfigEditor): checked
saves of the whole file and of one entry, conflicts, backups and undo,
and the site forms, workflows and scripts.

    python -m unittest emwrap.tests.test_config_edit
"""

import json
import os
import tempfile
import unittest
import unittest.mock

from emwrap.base.config import ProcessingConfig
from emwrap.base.config_check import check_queue
from emwrap.base.config_edit import SiteConfigEditor as E, file_sig


class TestConfigEdit(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.site = self.tmp.name
        self.site_file = os.path.join(self.site, 'emwrap_config.json')
        patcher = unittest.mock.patch.dict(os.environ, {'EMWRAP_CONFIG': self.site_file})
        patcher.start()
        self.addCleanup(patcher.stop)
        self._reset()
        self.addCleanup(self._reset)
        self.write(self.site_file, {'programs': {'X': {'launcher': '/bin/ls'}}})

    def _reset(self):
        ProcessingConfig._config = None
        ProcessingConfig._config_loaded = None
        ProcessingConfig._config_sig = None
        ProcessingConfig._merged = None
        ProcessingConfig._merged_key = None

    def write(self, path, data):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w') as f:
            f.write(data if isinstance(data, str) else json.dumps(data, indent=4))

    def read(self, path):
        with open(path) as f:
            return f.read()

    def sig(self):
        return file_sig(self.site_file)

    def test_validate(self):
        r = E.validate_text('{\n  "programs": {\n    "X": \n}')
        self.assertFalse(r['ok'])
        self.assertIn('Invalid JSON', r['error'])
        self.assertEqual(r['error_line'], 4)
        for text, error in [('[]', 'JSON object'),
                            ('{"programs": {"X": {}}}', "needs a 'launcher'"),
                            ('{"programs": {"X": null}}', 'can not be removed'),
                            ('{"jobs": {"sj-new": {"label": "N"}}}', 'new job'),
                            ('{"queues": [{"name": "a"}, {"name": "a"}]}', 'more than once'),
                            ('{"queues": {"a": {}}}', 'must be a list')]:
            r = E.validate_text(text)
            self.assertFalse(r['ok'], text)
            self.assertIn(error, r['error'])
        unresolved = set(ProcessingConfig.get_unresolved_variables())
        r = E.validate_text(json.dumps({
            'programs': {'X': {'launcher': '/bin/ls'}, 'Y': {'launcher': '/no/such/prog'}},
            'jobs': {'emw-maskseg': {'visible': False}},
            'scratch': '$NOT_DEFINED_VAR_Z/x'}))
        self.assertTrue(r['ok'], r['error'])
        self.assertTrue(any('programs: Y' in w for w in r['warnings']))
        self.assertTrue(any('NOT_DEFINED_VAR_Z' in w for w in r['warnings']))
        self.assertEqual({(c['section'], c['name'], c['change']) for c in r['changes']},
                         {('programs', 'Y', 'added'), ('jobs', 'emw-maskseg', 'added'),
                          ('settings', 'scratch', 'added')})
        # Validating does not change the loaded config
        self.assertEqual(set(ProcessingConfig.get_unresolved_variables()), unresolved)
        self.assertEqual(ProcessingConfig.get_origin('jobs', 'emw-maskseg'), 'builtin')

    def test_save_text(self):
        sig = self.sig()
        with self.assertRaisesRegex(Exception, 'Not saved, Invalid JSON'):
            E.save_text('{"programs": ', sig)
        self.assertEqual(self.sig(), sig)  # never written
        text = json.dumps({'programs': {'X': {'launcher': '/bin/echo'}}})
        r = E.save_text(text, sig)
        self.assertEqual(r['sig'], self.sig())
        self.assertEqual(ProcessingConfig.get_programs()['X']['launcher'], '/bin/echo')
        # The old signature is now stale: a conflict
        with self.assertRaisesRegex(Exception, 'changed since it was loaded'):
            E.save_text(text, sig)
        # Backup and undo (an undo can be undone)
        self.assertTrue(E.has_backup(self.site_file))
        E.undo_last_save('config')
        self.assertEqual(json.loads(self.read(self.site_file))['programs']['X']['launcher'], '/bin/ls')
        E.undo_last_save('config')
        self.assertEqual(json.loads(self.read(self.site_file))['programs']['X']['launcher'], '/bin/echo')

    def test_update_entry(self):
        self.write(self.site_file, '{"programs": {"X": {"launcher": "${SITE_SCRIPTS}/x.sh"}}}')
        r = E.update_entry('programs', 'Y', {'launcher': '/bin/ls'}, self.sig())
        raw = json.loads(self.read(self.site_file))
        self.assertEqual(raw['programs']['X']['launcher'], '${SITE_SCRIPTS}/x.sh')  # as written
        self.assertEqual(raw['programs']['Y'], {'launcher': '/bin/ls'})
        self.assertEqual([c['name'] for c in r['changes']], ['Y'])
        E.update_entry('jobs', 'emw-mask-draw', None, self.sig())
        self.assertNotIn('emw-mask-draw', ProcessingConfig.get_jobs())
        E.update_entry('jobs', 'emw-mask-draw', None, self.sig(), delete=True)
        self.assertIn('emw-mask-draw', ProcessingConfig.get_jobs())
        self.assertNotIn('jobs', json.loads(self.read(self.site_file)))
        queue = {'template': '/no/such/t.txt', 'submit': '/bin/echo {job_script}',
                 'cancel': '/bin/echo {job_id}'}
        r = E.update_entry('queues', 'q1', dict(queue, label='Q'), self.sig())
        self.assertTrue(any('File not found' in w for w in r['warnings']))  # saved
        self.assertIn('q1', r['queues'])
        E.update_entry('queues', 'q1', dict(queue, label='Q2'), self.sig())
        self.assertEqual(json.loads(self.read(self.site_file))['queues'],
                         [dict(queue, label='Q2', name='q1')])
        # A queue that can not submit is refused
        with self.assertRaisesRegex(Exception, "must use \\{job_script\\}"):
            E.update_entry('queues', 'q1', dict(queue, submit='/bin/echo'), self.sig())
        with self.assertRaisesRegex(Exception, "'cancel' is required"):
            E.update_entry('queues', 'q2', {'template': 't', 'submit': 's {job_script}'},
                           self.sig())
        E.update_entry('settings', 'scratch', '/tmp', self.sig())
        self.assertEqual(json.loads(self.read(self.site_file))['scratch'], '/tmp')
        with self.assertRaisesRegex(Exception, "needs a 'launcher'"):
            E.update_entry('programs', 'Z', {}, self.sig())
        with self.assertRaisesRegex(Exception, 'is a section'):
            E.update_entry('settings', 'jobs', {}, self.sig())
        with self.assertRaisesRegex(Exception, 'not in the site config'):
            E.update_entry('programs', 'NOPE', None, self.sig(), delete=True)

    def test_check_queue(self):
        """ config_check.check_queue: issues by field, placeholders of the
        template, scheduler and site scripts. """
        template = os.path.join(self.site, 'scripts', 'lsf.txt')
        self.write(template, '#BSUB -q {queue_name}\n#BSUB -M {mem}\n{gpu_line}\n'
                             'echo ${HOME} {undefined}\n{command}\n')
        check = check_queue
        r = check({'name': 'q', 'template': template, 'submit': 'bsub < {job_script}',
                   'cancel': 'bkill {job_id}', 'gpu_line': '--gres={gpu_count}',
                   'cores_per_gpu': 0, 'extra': 1,
                   'params': [{'name': 'mem'}, {'name': 'queue_name', 'default': 'x'},
                              {'name': 'mem', 'default': 1},
                              {'name': 'gpu', 'default': 'v', 'choices': ['a']}]})
        self.assertEqual(r['scheduler'], 'lsf')
        self.assertEqual(r['scripts'], {'template': 'lsf.txt'})
        sources = {p['name']: p['source'] for p in r['placeholders']}
        self.assertEqual(sources, {'queue_name': 'builtin', 'mem': 'param', 'gpu_line': 'builtin',
                                   'HOME': 'unknown', 'undefined': 'unknown', 'command': 'builtin'})
        by = {}
        for i in r['issues']:
            by.setdefault(i['field'], []).append((i['status'], i['message']))
        self.assertIn('extra', by)
        self.assertEqual(by['gpu_line'][0][0], 'error')
        self.assertEqual(by['cores_per_gpu'][0][0], 'error')
        self.assertTrue(any('more than once' in m for _, m in by['params.mem']))
        self.assertTrue(any('no default' in m for _, m in by['params.mem']))
        self.assertEqual(by['params.queue_name'][0][0], 'warning')
        self.assertTrue(any('not one of the choices' in m for _, m in by['params.gpu']))
        messages = ' '.join(m for _, m in by['template.file'])
        self.assertIn('{undefined}', messages)
        self.assertIn('${{HOME}}', messages)
        self.assertEqual(check({'name': 'None'})['issues'], [])
        self.assertEqual(check({'name': 'None'})['scheduler'], 'local')
        r = check({'name': 'q', 'template': template, 'submit': 'sbatch {job_script}',
                   'cancel': 'scancel'})
        self.assertEqual(r['scheduler'], 'slurm')
        self.assertTrue(any(i['field'] == 'cancel' and i['status'] == 'warning'
                            for i in r['issues']))

    def test_files(self):
        script = os.path.join(self.site, 'scripts', 'run.sh')
        r = E.save_file('script', 'run.sh', 'echo ok', None)
        self.assertIsNone(r['warning'])
        self.assertEqual(self.read(script), 'echo ok\n')
        self.assertTrue(os.access(script, os.X_OK))
        with self.assertRaisesRegex(Exception, 'already exists'):
            E.save_file('script', 'run.sh', 'x', None)
        # Saved also with a syntax error, the bash -n problem as a warning
        r = E.save_file('script', 'run.sh', 'if then fi (', r['sig'])
        self.assertTrue(r['warning'])
        self.assertTrue(os.access(script, os.X_OK))  # mode kept
        E.undo_last_save('script', 'run.sh')
        self.assertEqual(self.read(script), 'echo ok\n')

        # Forms and workflows must be valid JSON
        with self.assertRaisesRegex(Exception, 'invalid JSON'):
            E.save_file('form', 'emw-maskseg.json', '{', None)
        with self.assertRaisesRegex(Exception, 'Invalid file name'):
            E.save_file('form', 'x.txt', '{}', None)
        for name in ('../emwrap_config.json', '.hidden', 'a/b.sh', ''):
            with self.assertRaises(Exception):
                E.save_file('script', name, 'x', None)

        # Copy to site: a template, a built-in form (a site copy)
        r = E.copy_to_site('script', 'aretomo2.sh.template')
        self.assertEqual(r['name'], 'aretomo2.sh')
        self.assertTrue(os.access(r['path'], os.X_OK))
        with self.assertRaisesRegex(Exception, 'already in the site'):
            E.copy_to_site('script', 'aretomo2.sh.template')
        r = E.copy_to_site('form', 'emw-maskseg.json')
        self.assertEqual(ProcessingConfig.get_job_form_file('emw-maskseg'), r['path'])
        E.delete_file('form', 'emw-maskseg.json', r['sig'])
        self.assertNotEqual(ProcessingConfig.get_job_form_file('emw-maskseg'), r['path'])
        E.undo_last_save('form', 'emw-maskseg.json')  # back from the history
        self.assertTrue(os.path.exists(r['path']))

    def test_no_site_file(self):
        with unittest.mock.patch.dict(os.environ, {'EMWRAP_CONFIG': '{}'}):
            self._reset()
            with self.assertRaisesRegex(Exception, 'no site config file'):
                E.save_text('{}', None)
            with self.assertRaisesRegex(Exception, 'No site folder'):
                E.save_file('script', 'x.sh', '', None)
            home = os.path.join(self.site, 'home')
            os.makedirs(home)
            with unittest.mock.patch.dict(os.environ, {'EMH_HOME': home}):
                r = E.create_site_config()
            self.assertEqual(json.loads(self.read(r['path'])), {})
            self.assertIn('EMWRAP_CONFIG=$ROOT/emwrap_config.json', r['line'])


if __name__ == '__main__':
    unittest.main()
