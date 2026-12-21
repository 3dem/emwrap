"""
Templates of the site configuration (emwrap/config): the site config
template references only shipped script templates, and 'emh --update'
copies them into the installation folder.

    python -m unittest emwrap.tests.test_config_templates
"""
import os
import re
import json
import tempfile
import unittest
import unittest.mock
import contextlib
import io

from emwrap.base.config import ProcessingConfig, CONFIG_FILE_NAME
from emwrap.base.config_check import check_queue
from emwrap.tomo.__main__ import EMhubTomo


class TestConfigTemplates(unittest.TestCase):

    def setUp(self):
        self.config_dir = ProcessingConfig.get_config_dir()
        self.scripts_dir = ProcessingConfig.get_scripts_templates_dir()
        self.addCleanup(self._reset)

    def _reset(self):
        ProcessingConfig._config = None
        ProcessingConfig._config_loaded = None
        ProcessingConfig._config_sig = None
        ProcessingConfig._merged = None
        ProcessingConfig._merged_key = None

    def _site_template(self):
        with open(os.path.join(self.config_dir, CONFIG_FILE_NAME + '.template')) as f:
            return f.read()

    def test_site_template_scripts(self):
        """ Every ${SCRIPTS}/NAME of the site template is a shipped
        script template (NAME.template). """
        text = self._site_template()
        json.loads(text)  # valid JSON
        names = set(re.findall(r'\$\{SCRIPTS\}/([\w.-]+)', text))
        self.assertTrue(names)
        shipped = {f[:-len('.template')] for f in os.listdir(self.scripts_dir)
                   if f.endswith('.template')}
        self.assertEqual(sorted(names - shipped), [])

    def test_bashrc_template(self):
        with open(os.path.join(self.config_dir, 'emwrap.bashrc.template')) as f:
            text = f.read()
        self.assertIn(f'export EMWRAP_CONFIG=$ROOT/{CONFIG_FILE_NAME}', text)
        self.assertNotIn('<<EOF', text)

    def _update_config(self, home, env):
        out = io.StringIO()
        with unittest.mock.patch.dict(os.environ, env), \
                contextlib.redirect_stdout(out):
            if 'EMWRAP_CONFIG' not in env:
                os.environ.pop('EMWRAP_CONFIG', None)
            self._reset()
            EMhubTomo._update_config()
        return out.getvalue()

    def test_update_config(self):
        with tempfile.TemporaryDirectory() as home:
            self._update_config(home, {'EMH_HOME': home})
            for name in ['emwrap.bashrc', CONFIG_FILE_NAME, 'forms', 'workflows',
                         'scripts/relion_launcher.sh', 'scripts/lsf_submit.sh']:
                self.assertTrue(os.path.exists(os.path.join(home, name)), name)
            self.assertTrue(os.access(os.path.join(home, 'scripts', 'lsf_submit.sh'),
                                      os.X_OK))

            # The copied site config loads, with its scripts in the site folder
            site_file = os.path.join(home, CONFIG_FILE_NAME)
            with unittest.mock.patch.dict(os.environ, {'EMWRAP_CONFIG': site_file}):
                self._reset()
                queue = ProcessingConfig.get_queue('lsf')
                self.assertEqual(queue['template'],
                                 os.path.join(home, 'scripts', 'lsf_template.txt'))
                self.assertFalse([i for q in ProcessingConfig.get_queues()
                                  for i in check_queue(q)['issues']
                                  if i['field'] == 'template.file'])
                # The LSF and SLURM examples render a valid job script
                from emwrap.base.queue_test import dry_run
                for q in ProcessingConfig.get_queues():
                    for gpus in (0, 2):
                        result = dry_run(q, cpus=4, gpus=gpus)
                        steps = {s['id']: s['status'] for s in result['steps']}
                        self.assertTrue(result['ok'], (q['name'], result['steps']))
                        if q['name'] != 'None':
                            self.assertEqual(steps['render'], 'ok', q['name'])
                            self.assertNotEqual(steps['syntax'], 'error', q['name'])

            # An existing site file is not overwritten: only the programs it
            # does not define (e.g. new in a release) and the queues when it
            # has none are added from the template
            with open(site_file, 'w') as f:
                json.dump({'programs': {'WARP': {'launcher': '/my/warp.sh'}},
                           'scratch': '/tmp'}, f)
            out = self._update_config(home, {'EMH_HOME': home})
            with open(site_file) as f:
                site = json.load(f)
            template = json.loads(self._site_template())
            self.assertEqual(site['programs']['WARP'], {'launcher': '/my/warp.sh'})
            self.assertEqual(set(site['programs']), set(template['programs']))
            self.assertEqual(site['queues'], template['queues'])
            self.assertEqual(site['scratch'], '/tmp')
            self.assertNotIn('jobs', site)
            self.assertIn('ADDED', out)

            # Its own queues are kept; nothing to add, the file is unchanged
            site['queues'] = [{'name': 'None'}]
            with open(site_file, 'w') as f:
                json.dump(site, f)
            with open(site_file) as f:
                before = f.read()
            out = self._update_config(home, {'EMH_HOME': home})
            with open(site_file) as f:
                self.assertEqual(f.read(), before)
            self.assertNotIn('ADDED', out)

            # A site file that does not parse is left alone
            with open(site_file, 'w') as f:
                f.write('{"programs": ')
            out = self._update_config(home, {'EMH_HOME': home})
            with open(site_file) as f:
                self.assertEqual(f.read(), '{"programs": ')
            self.assertIn('NOT CHECKED', out)

    def test_layers_defaults(self):
        """ Programs and queues are site config (the template), jobs and
        packages are built in (less likely to change). """
        template = json.loads(self._site_template())
        self.assertTrue(template['programs'])
        self.assertTrue(template['queues'])
        self.assertNotIn('jobs', template)
        self.assertNotIn('packages', template)
        builtin = ProcessingConfig.get_builtin_config()
        self.assertTrue(builtin['jobs'])
        self.assertTrue(builtin['packages'])
        self.assertNotIn('programs', builtin)
        self.assertNotIn('queues', builtin)

    def test_update_config_inline(self):
        """ With an inline EMWRAP_CONFIG the site template is not copied,
        the export command is printed instead. """
        with tempfile.TemporaryDirectory() as home:
            out = self._update_config(home, {'EMH_HOME': home,
                                             'EMWRAP_CONFIG': '{"programs": {}}'})
            self.assertFalse(os.path.exists(os.path.join(home, CONFIG_FILE_NAME)))
            self.assertIn(f'--config export:{os.path.join(home, CONFIG_FILE_NAME)}', out)
            self.assertTrue(os.path.isdir(os.path.join(home, 'scripts')))

    def test_home_dir_and_emh_link(self):
        """ EMH_HOME (or EMHUB_TOMO_HOME of older 'emh-tomo' scripts) is the
        installation folder; --update links 'emh' to an old 'emh-tomo'. """
        with tempfile.TemporaryDirectory() as home:
            for var in ('EMH_HOME', 'EMHUB_TOMO_HOME'):
                env = {var: home}
                with unittest.mock.patch.dict(os.environ, env):
                    other = 'EMHUB_TOMO_HOME' if var == 'EMH_HOME' else 'EMH_HOME'
                    os.environ.pop(other, None)
                    self.assertEqual(EMhubTomo._get_home_dir(), os.path.abspath(home))

            old = os.path.join(home, 'emh-tomo')
            with open(old, 'w') as f:
                f.write('#!/bin/bash\n')
            self._update_config(home, {'EMH_HOME': home})
            emh = os.path.join(home, 'emh')
            self.assertTrue(os.path.islink(emh))
            self.assertEqual(os.readlink(emh), 'emh-tomo')
            # Not changed on a second update
            self._update_config(home, {'EMH_HOME': home})
            self.assertEqual(os.readlink(emh), 'emh-tomo')

        with tempfile.TemporaryDirectory() as home:
            self._update_config(home, {'EMH_HOME': home})
            self.assertFalse(os.path.lexists(os.path.join(home, 'emh')))


if __name__ == '__main__':
    unittest.main()
