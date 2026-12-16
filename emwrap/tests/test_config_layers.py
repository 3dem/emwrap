"""
ProcessingConfig layers: the built-in emwrap_config.json (jobs, packages)
merged with the site file of EMWRAP_CONFIG (or an inline JSON), the site
forms/workflows lookup, reload on changes and the site-only writes.

    python -m unittest emwrap.tests.test_config_layers
"""
import os
import json
import tempfile
import unittest
import unittest.mock

import contextlib
import io

from emwrap.base.config import ProcessingConfig
from emwrap.base import config_cli
from emwrap.base.config_view import get_config_view, read_layer_file


class TestConfigLayers(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.site = self.tmp.name
        self.site_file = os.path.join(self.site, 'emwrap_config.json')
        self._setEnv(self.site_file)

    def _reset(self):
        ProcessingConfig._config = None
        ProcessingConfig._config_loaded = None
        ProcessingConfig._config_sig = None
        ProcessingConfig._merged = None
        ProcessingConfig._merged_key = None

    def _setEnv(self, value):
        patcher = unittest.mock.patch.dict(os.environ, {'EMWRAP_CONFIG': value})
        patcher.start()
        self.addCleanup(patcher.stop)
        self._reset()
        self.addCleanup(self._reset)

    def _write(self, path, data):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w') as f:
            f.write(data if isinstance(data, str) else json.dumps(data))
        # Make sure the signature changes even within the same tick
        st = os.stat(path)
        os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 1000))

    def test_builtin_only(self):
        self._write(self.site_file, {})
        jobs = ProcessingConfig.get_jobs()
        self.assertEqual(jobs['emw-import-ts']['launcher'], 'emwrap.base.import_ts')
        self.assertEqual(jobs['emw-preprocessing']['package'], 'spa')
        self.assertEqual(ProcessingConfig.get_origin('jobs', 'emw-import-ts'), 'builtin')
        names = [p['name'] for p in ProcessingConfig.get_packages()]
        self.assertEqual(names[0], 'emwrap')
        self.assertIn('spa', names)
        self.assertEqual(ProcessingConfig.get_site_dir(), self.site)

    def test_merge(self):
        self._write(self.site_file, {
            'queues': [{'name': 'cryo', 'template': '${SITE_SCRIPTS}/lsf.txt',
                        'submit': '${CONFIG_DIR}/submit.sh {job_script}'}],
            'programs': {'RELION': {'launcher': '$HOME/relion.sh'}},
            'jobs': {
                'sj-new': {'launcher': '${SITE_SCRIPTS}/new.sh', 'package': 'stjude'},
                'emw-maskseg': {'visible': False},
                'emw-mask-draw': None,
            },
            'packages': [{'name': 'stjude'}, {'name': 'warp', 'prefixes': ['sj-warp']}],
            'scratch': '/scratch/$NOT_A_DEFINED_VAR_X',
            'relion_dispatcher': 'run.sh $1 $@',
        })
        jobs = ProcessingConfig.get_jobs()
        scripts = os.path.join(self.site, 'scripts')
        self.assertEqual(jobs['sj-new']['launcher'], f'{scripts}/new.sh')
        self.assertEqual(ProcessingConfig.get_origin('jobs', 'sj-new'), 'site')
        # Site entries are merged into the built-in ones
        self.assertFalse(ProcessingConfig.is_job_visible('emw-maskseg'))
        self.assertEqual(jobs['emw-maskseg']['launcher'], 'emwrap.maskseg.maskseg')
        self.assertEqual(ProcessingConfig.get_origin('jobs', 'emw-maskseg'), 'builtin+site')
        self.assertNotIn('emw-mask-draw', jobs)

        queue = ProcessingConfig.get_queue('cryo')
        self.assertEqual(queue['template'], f'{scripts}/lsf.txt')
        # Queue placeholders are not variables
        self.assertEqual(queue['submit'], f'{self.site}/submit.sh {{job_script}}')
        self.assertEqual(ProcessingConfig.get_program('RELION')['launcher'],
                         os.environ['HOME'] + '/relion.sh')

        packages = {p['name']: p for p in ProcessingConfig.get_packages()}
        self.assertIn('stjude', packages)
        self.assertEqual(packages['warp']['prefixes'], ['emw-warp', 'sj-warp'])

        # Unknown variables are kept and reported
        self.assertEqual(ProcessingConfig.get_scratch_dir(),
                         '/scratch/$NOT_A_DEFINED_VAR_X')
        self.assertEqual(ProcessingConfig.get_unresolved_variables(),
                         ['NOT_A_DEFINED_VAR_X'])
        self.assertEqual(ProcessingConfig._get_config('relion_dispatcher'), 'run.sh $1 $@')

    def test_reload_and_errors(self):
        self._write(self.site_file, {'scratch': '/a'})
        self.assertEqual(ProcessingConfig.get_scratch_dir(), '/a')
        self._write(self.site_file, {'scratch': '/bb'})
        self.assertEqual(ProcessingConfig.get_scratch_dir(), '/bb')

        # A broken file stops, every time, without falling back
        self._write(self.site_file, '{"scratch": "/c",\n "queues": [}')
        for _ in range(2):
            with self.assertRaisesRegex(Exception, 'Invalid JSON in .*line 2'):
                ProcessingConfig.get_scratch_dir()

        self._write(self.site_file, {'scratch': '/d'})
        self.assertEqual(ProcessingConfig.get_scratch_dir(), '/d')

        os.remove(self.site_file)
        with self.assertRaisesRegex(Exception, 'EMWRAP_CONFIG file not found'):
            ProcessingConfig.get_jobs()

    def test_inline(self):
        self._setEnv('{"scratch": "/inline", "jobs": {"x-job": {"launcher": "x"}}}')
        self.assertTrue(ProcessingConfig.is_inline_config())
        self.assertIsNone(ProcessingConfig.get_site_dir())
        self.assertEqual(ProcessingConfig.get_scratch_dir(), '/inline')
        self.assertIn('x-job', ProcessingConfig.get_jobs())
        self.assertIn('emw-import-ts', ProcessingConfig.get_jobs())
        with self.assertRaisesRegex(Exception, 'no site config folder'):
            ProcessingConfig.save_workflow('apof-warp-tutorial-part1', {})

    def test_patched_config(self):
        """ Tests can patch _config with the site layer. """
        with unittest.mock.patch.object(ProcessingConfig, '_config',
                                        {'queues': [{'name': 'q1'}]}):
            self.assertEqual(ProcessingConfig.get_queue('q1'), {'name': 'q1'})
            self.assertIn('emw-import-ts', ProcessingConfig.get_jobs())

    def test_forms_and_workflows(self):
        self._write(self.site_file, {'jobs': {'sj-new': {'launcher': 'x'}}})
        builtin_form = ProcessingConfig.get_job_form_file('emw-import-ts')
        self.assertTrue(builtin_form.startswith(ProcessingConfig.get_forms_dir()))

        site_form = os.path.join(self.site, 'forms', 'emw-import-ts.json')
        self._write(site_form, {'sections': []})
        self.assertEqual(ProcessingConfig.get_job_form_file('emw-import-ts'), site_form)
        self.assertEqual(ProcessingConfig.get_job_form('emw-import-ts'), {'sections': []})
        self._write(site_form, '{"sections": [')
        with self.assertRaisesRegex(Exception, 'Invalid JSON'):
            ProcessingConfig.get_job_form('emw-import-ts')

        wid = 'apof-warp-tutorial-part1'
        builtin_wf = ProcessingConfig.get_workflow_file(wid)
        self.assertTrue(builtin_wf.startswith(ProcessingConfig.get_workflows_dir()))
        builtin_mtime = os.stat(builtin_wf).st_mtime_ns

        # Saving a built-in workflow writes a site copy that overrides it
        site_wf = ProcessingConfig.save_workflow(wid, {'name': 'Site copy', 'jobs': []})
        self.assertEqual(site_wf, os.path.join(self.site, 'workflows', f'{wid}.json'))
        self.assertEqual(ProcessingConfig.get_workflow_file(wid), site_wf)
        self.assertEqual(ProcessingConfig.get_workflow(wid)['name'], 'Site copy')
        self.assertEqual(os.stat(builtin_wf).st_mtime_ns, builtin_mtime)
        # The built-in one is still there for who asks for it
        self.assertEqual(ProcessingConfig.get_workflow_file(wid, site=False), builtin_wf)
        self.assertNotEqual(ProcessingConfig.get_workflow(wid, site=False)['name'],
                            'Site copy')
        with self.assertRaisesRegex(Exception, 'already exists'):
            ProcessingConfig.save_workflow(wid, {'jobs': []}, overwrite=False)

        workflows = {wf['id']: wf for wf in ProcessingConfig.get_workflows()}
        self.assertEqual(workflows[wid]['category'], 'site')
        self.assertTrue(workflows[wid]['overrides'])
        self.assertEqual(workflows['apof-warp-tutorial-part2']['category'], 'builtin')
        self.assertNotIn('spa-otf', workflows)

        self._write(os.path.join(self.site, 'workflows', 'broken.json'), '{')
        workflows = {wf['id']: wf for wf in ProcessingConfig.get_workflows()}
        self.assertIn('parseError', workflows['broken'])

        with self.assertRaisesRegex(Exception, 'Internal workflow'):
            ProcessingConfig.save_workflow('spa-otf', {})
        with self.assertRaisesRegex(Exception, 'does not exist'):
            ProcessingConfig.save_workflow('no-such-workflow', {})

    def test_check_writable(self):
        self._write(self.site_file, {})
        ok = os.path.join(self.site, 'workflows', 'a.json')
        self.assertEqual(ProcessingConfig.check_writable(ok), ok)
        for path in [ProcessingConfig.get_job_form_file('emw-import-ts'),
                     os.path.join(self.site, '..', 'x.json')]:
            with self.assertRaisesRegex(Exception, 'outside the site config folder'):
                ProcessingConfig.check_writable(path)
        # A symlink pointing out of the site folder is outside too
        link = os.path.join(self.site, 'link')
        os.symlink(ProcessingConfig.get_forms_dir(), link)
        with self.assertRaisesRegex(Exception, 'outside the site config folder'):
            ProcessingConfig.check_writable(os.path.join(link, 'emw-import-ts.json'))

    def test_export_inline(self):
        scripts = os.path.join(self.site, 'scripts')
        inline = {'queues': [{'name': 'q', 'template': f'{scripts}/lsf.txt',
                              'submit': f'{self.site}/submit.sh {{job_script}}'}],
                  'programs': {'X': {'launcher': '/other/x.sh'}}}
        self._setEnv(json.dumps(inline))
        path = ProcessingConfig.export_inline_config(self.site_file)
        with open(path) as f:
            exported = json.load(f)
        self.assertEqual(exported['queues'][0]['template'], '${SITE_SCRIPTS}/lsf.txt')
        self.assertEqual(exported['queues'][0]['submit'], '${CONFIG_DIR}/submit.sh {job_script}')
        self.assertEqual(exported['programs']['X']['launcher'], '/other/x.sh')
        with self.assertRaisesRegex(Exception, 'already exists'):
            ProcessingConfig.export_inline_config(self.site_file)

        # The exported file gives the same config as the inline JSON
        self._setEnv(self.site_file)
        self.assertEqual(ProcessingConfig.get_site_config(), inline)
        with self.assertRaisesRegex(Exception, 'does not contain an inline JSON'):
            ProcessingConfig.export_inline_config(self.site_file + '.2')

    def test_check_config(self):
        self._write(self.site_file, {'programs': {'X': {'launcher': '/bin/ls'}},
                                     'jobs': {'emw-maskseg': {'visible': False}}})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            config_cli.check_config()  # valid
        out = out.getvalue()
        for title in ('CONFIG LAYERS', 'SITE ENTRIES', 'FILES', 'JOBS', 'PROGRAMS', 'QUEUES'):
            self.assertIn(title, out)
        self.assertRegex(out, r'emw-maskseg\s+overrides built-in')
        self.assertEqual(ProcessingConfig.get_origin('jobs', 'emw-maskseg'), 'builtin+site')

        self._write(os.path.join(self.site, 'forms', 'emw-import-ts.json'), '{')
        self._write(os.path.join(self.site, 'forms', 'no-such-job.json'), '{}')
        with unittest.mock.patch('sys.stdout'):
            with self.assertRaisesRegex(Exception, '2 error') as cm:
                config_cli.check_config()
        self.assertIn('Invalid JSON', str(cm.exception))
        self.assertIn('no job with id no-such-job', str(cm.exception))

        # The check prints the view of the EMhub configuration page
        effective, builtin, site = get_config_view()['layers']
        self.assertEqual(site['file'], self.site_file)
        rows = {(s, r['name']): r for s, rs in site['sections'].items() for r in rs}
        self.assertEqual(rows[('jobs', 'emw-maskseg')]['origin'], 'builtin+site')
        self.assertEqual(rows[('programs', 'X')]['origin'], 'site')
        self.assertEqual(rows[('files', 'emw-import-ts.json')]['status'], 'error')
        self.assertIn('no job', rows[('files', 'no-such-job.json')]['details'])

        # A queue that can not submit is an error too (a save refuses it),
        # a missing program only a warning (it depends on the machine)
        os.remove(os.path.join(self.site, 'forms', 'emw-import-ts.json'))
        os.remove(os.path.join(self.site, 'forms', 'no-such-job.json'))
        self._write(self.site_file, {'programs': {'X': {'launcher': '/no/such/x.sh'}},
                                     'queues': [{'name': 'None'}, {
                                         'name': 'q', 'template': '/no/such/t.txt',
                                         'submit': 'bsub', 'cancel': 'bkill {job_id}'}]})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            with self.assertRaisesRegex(Exception, '1 error') as cm:
                config_cli.check_config()
        self.assertIn("queues: q: 'submit' must use {job_script}", str(cm.exception))
        self.assertIn('File not found: /no/such/t.txt', out.getvalue())
        self.assertIn('Missing executable', out.getvalue())


    def test_config_view(self):
        self._write(self.site_file, {
            'programs': {'X': {'launcher': '/bin/ls'}},
            'jobs': {'emw-maskseg': {'visible': False}, 'emw-mask-draw': None,
                     'sj-new': {'launcher': '/bin/ls', 'label': 'New'}},
            'scratch': '/scratch/$NOT_A_DEFINED_VAR_Y'})
        view = get_config_view()
        effective, builtin, site = view['layers']
        self.assertEqual([l['id'] for l in view['layers']], ['effective', 'builtin', 'site'])
        self.assertIsNone(effective['error'])
        self.assertEqual(site['file'], self.site_file)
        self.assertIsNone(json.loads(site['text'])['jobs']['emw-mask-draw'])

        def rows(layer, section):
            return {r['name']: r for r in layer['sections'][section]}

        jobs = rows(effective, 'jobs')
        self.assertEqual(jobs['emw-maskseg']['origin'], 'builtin+site')
        self.assertIn('hidden', jobs['emw-maskseg']['flags'])
        self.assertEqual(jobs['emw-maskseg']['value'], 'emwrap.maskseg.maskseg')
        self.assertEqual(jobs['sj-new']['origin'], 'site')
        self.assertEqual(jobs['emw-import-ts']['origin'], 'builtin')
        self.assertNotIn('emw-mask-draw', jobs)
        site_jobs = rows(site, 'jobs')
        self.assertEqual(site_jobs['emw-mask-draw']['origin'], 'removed')
        self.assertEqual(site_jobs['emw-maskseg']['details'], 'visible: false')
        self.assertIn('emw-mask-draw', rows(builtin, 'jobs'))
        self.assertEqual(rows(effective, 'programs')['X']['status'], 'ok')
        scratch = rows(effective, 'settings')['scratch']
        self.assertEqual((scratch['origin'], scratch['status']), ('site', 'warning'))
        self.assertIn('job_aliases', rows(builtin, 'settings'))
        self.assertEqual(site['unresolved'], ['NOT_A_DEFINED_VAR_Y'])
        self.assertEqual(json.loads(effective['text'])['jobs']['sj-new']['label'], 'New')

        # A broken site file: its error (with the line), no merged layer
        self._write(self.site_file, '{\n  "jobs": {\n    "x": \n}')
        effective, builtin, site = get_config_view()['layers']
        self.assertIn('Invalid JSON', site['error'])
        self.assertEqual(site['error_line'], 4)
        self.assertIn('"jobs"', site['text'])
        self.assertIsNotNone(effective['error'])
        self.assertEqual(effective['sections']['jobs'], [])
        self.assertTrue(builtin['sections']['jobs'])

        # The legacy inline JSON
        self._setEnv(json.dumps({'programs': {'X': {'launcher': '/bin/ls'}}}))
        view = get_config_view()
        site = view['layers'][2]
        self.assertTrue(site['inline'])
        self.assertIsNone(site['file'])
        self.assertEqual(json.loads(site['text'])['programs']['X']['launcher'], '/bin/ls')
        self.assertEqual(view['environment'][0]['status_label'], 'Legacy')


    def test_config_view_scripts(self):
        """ The scripts of each layer in the 'files' section: the built-in
        templates, the site scripts (from a template or changed, used by
        which entries, executable) and only the site ones for effective. """
        scripts = os.path.join(self.site, 'scripts')
        templates = os.path.join(ProcessingConfig.get_config_dir(), 'scripts')
        launcher = os.path.join(scripts, 'aretomo2.sh')
        self._write(launcher, open(os.path.join(templates, 'aretomo2.sh.template')).read())
        os.chmod(launcher, 0o755)
        self._write(os.path.join(scripts, 'ctffind5.sh'), '#!/bin/bash\necho changed\n')
        self._write(os.path.join(scripts, 'helper.txt'), 'x')
        self._write(self.site_file, {
            'programs': {'ARETOMO2': {'launcher': '${SITE_SCRIPTS}/aretomo2.sh'}}})

        def scripts_of(layer):
            return {r['name']: r for r in layer['sections']['files'] if r['kind'] == 'script'}

        effective, builtin, site = get_config_view()['layers']
        used = scripts_of(effective)
        self.assertEqual(set(used), {'aretomo2.sh', 'ctffind5.sh', 'helper.txt'})
        self.assertEqual(scripts_of(site).keys(), used.keys())
        are = used['aretomo2.sh']
        self.assertEqual((are['category'], are['origin'], are['status']), ('site', 'site', 'ok'))
        self.assertIn('template', are['flags'])
        self.assertEqual(are['details'], 'Used by programs: ARETOMO2')
        ctf = used['ctffind5.sh']
        self.assertIn('changed', ctf['flags'])
        self.assertEqual((ctf['status'], ctf['status_label']), ('warning', 'Not executable'))
        self.assertEqual(used['helper.txt']['details'], 'Not referenced in the config')

        tpl = scripts_of(builtin)
        self.assertEqual(tpl['aretomo2.sh.template']['status'], 'ok')
        self.assertIn('copied to the site scripts', tpl['aretomo2.sh.template']['details'])
        self.assertEqual(tpl['aretomo3.sh.template']['status_label'], 'Not copied')

        # Reading them: only from those folders
        read = read_layer_file
        self.assertIn('changed', read('script', 'site', 'ctffind5.sh')['text'])
        self.assertTrue(read('script', 'builtin', 'aretomo2.sh.template')['text'])
        for name in ('../emwrap_config.json', '.hidden', ''):
            with self.assertRaises(Exception):
                read('script', 'site', name)
        with self.assertRaisesRegex(Exception, 'Invalid file name'):
            read('form', 'site', 'ctffind5.sh')

if __name__ == '__main__':
    unittest.main()
