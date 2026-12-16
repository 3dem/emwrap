# **************************************************************************
# *
# * Authors:      Daniel Marchan Torres (danielmarchan3@gmail.com)
# *
# * This program is free software; you can redistribute it and/or modify
# * it under the terms of the GNU General Public License as published by
# * the Free Software Foundation; either version 3 of the License, or
# * (at your option) any later version.
# *
# **************************************************************************

""" Job types merged into another one ('job_aliases' of emwrap_config.json): the
jobs saved with the old type keep it and are handled as jobs of the new type,
and new jobs are only created with the new type (no datasets, GPUs or cluster
needed):

    python -m unittest emwrap.tests.test_job_aliases
"""

import os
import shutil
import tempfile
import unittest
import unittest.mock

from emtools.metadata import StarFile

from emwrap.base.config import ProcessingConfig
from emwrap.base.job_form import JobForm
from emwrap.base.project_data import ProjectData
from emwrap.base.project_manager import ProjectManager

OLD, NEW = 'emw-warp-ctfrec', 'emw-warp-reconstruct'

# A Warp CTF and Reconstruction job, as saved before it was merged into
# Warp Reconstruction (it has no 'ctf_origin')
OLD_PARAMS = {
    'input_tiltseries': 'WarpTsAlign/job003/aligned_tilt_series.star',
    'ts_reconstruct.angpix': '10',
    'ts_reconstruct.halfmap_frames': 'No',
    'ts_ctf.window': '512',
    'ts_ctf.range_low': '30',
    'ts_ctf.range_high': '5',
    'ts_ctf.defocus_min': '0.5',
    'ts_ctf.defocus_max': '8',
    'gpus': '2',
    'ts_ctf.perdevice': '1',
}


def _job_type(jobStar):
    with StarFile(jobStar) as sf:
        return sf.getTable('job')[0].rlnJobTypeLabel


class TestJobAliases(unittest.TestCase):

    def test_aliases_point_to_jobs(self):
        """ An old type is not a job any more, the type it points to is. """
        jobs = ProcessingConfig.get_jobs()
        forms = ProcessingConfig.get_forms_dir()
        for old, new in ProcessingConfig.get_job_aliases().items():
            self.assertNotIn(old, jobs)
            self.assertIn(new, jobs)
            self.assertFalse(os.path.exists(os.path.join(forms, f'{old}.json')))
            self.assertTrue(os.path.exists(os.path.join(forms, f'{new}.json')))

    def test_job_type(self):
        self.assertEqual(ProcessingConfig.get_job_type(OLD), NEW)
        self.assertEqual(ProcessingConfig.get_job_type(NEW), NEW)
        self.assertEqual(ProcessingConfig.get_job_type('unknown'), 'unknown')

    def test_old_type_is_handled_as_the_new_one(self):
        conf = ProcessingConfig.get_job_conf(OLD)
        self.assertEqual(conf, ProcessingConfig.get_job_conf(NEW))
        self.assertEqual(conf['output'], 'WarpReconstruct')
        self.assertEqual(ProcessingConfig.get_job_form(OLD),
                         ProcessingConfig.get_job_form(NEW))
        self.assertEqual(ProcessingConfig.get_job_form(OLD)['name'], NEW)
        self.assertEqual(ProcessingConfig.get_job_form_file(OLD),
                         ProcessingConfig.get_job_form_file(NEW))
        self.assertIsNone(ProcessingConfig.get_job_conf('unknown'))
        self.assertIsNone(ProcessingConfig.get_job_form('unknown'))
        with unittest.mock.patch.object(
                ProcessingConfig, 'resolve_launcher', lambda launcher: launcher):
            self.assertEqual(ProcessingConfig.get_job_launcher(OLD),
                             'emwrap.warp.warp_reconstruct')

    def test_print_form_of_old_type(self):
        """ 'emh-tomo --config form:JOB_TYPE' prints the form that handles
        the old type, and still refuses an unknown one. """
        import contextlib
        import io
        import json
        from emwrap.tomo.__main__ import EMhubTomo
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            EMhubTomo._run_config(f'form:{OLD}')
        self.assertEqual(json.loads(out.getvalue())['name'], NEW)
        with self.assertRaises(Exception):
            EMhubTomo._run_config('form:unknown')

    def test_old_ctfrec_params_in_the_form(self):
        """ All that an old job saved is shown by the form of the new type,
        and what it did (estimate the CTF) is the default of the form. """
        form = ProcessingConfig.get_job_form(OLD)
        names = [p['name'] for p in JobForm.iter_params(form)]
        self.assertEqual([n for n in OLD_PARAMS if n not in names], [])
        self.assertEqual(str(JobForm.get_values(form)['ctf_origin']), '0')

        from emwrap.warp.warp_reconstruct import WarpReconstruct
        job = WarpReconstruct.__new__(WarpReconstruct)
        job._args = dict(OLD_PARAMS)
        self.assertTrue(job._estimateCtf())


class TestJobAliasesInProject(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='emwrap_aliases_')
        patcher = unittest.mock.patch.object(
            ProcessingConfig, 'validate_paths', lambda: False)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.pm = ProjectManager(self.tmp, create=True, verbose=0)

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def _old_job(self, jobId='WarpCtfRec/job001'):
        """ A job in the project as it was saved with the old type. """
        pm = self.pm
        with pm._project_write('old job'):
            pm.mkdir(jobId)
            pm._wf.registerJob(jobId, status=ProjectData.STATUS_SAVED,
                               alias='None', jobtype=OLD)
            pm._writeJobStarFile(OLD, OLD_PARAMS, pm.join(jobId, 'job.star'))
            pm._persist_workflow()
        return jobId

    def test_old_job_keeps_type_and_folder(self):
        jobId = self._old_job()
        job = self.pm.saveJob(jobId, {'ts_reconstruct.angpix': '8'})
        self.assertEqual((job.id, job['jobtype']), (jobId, OLD))
        self.assertEqual(_job_type(self.pm.join(jobId, 'job.star')), OLD)
        params = self.pm._readJobParams(job)
        self.assertEqual(params['ts_reconstruct.angpix'], '8')
        self.assertEqual(params['input_tiltseries'],
                         OLD_PARAMS['input_tiltseries'])

    def test_new_job_gets_the_new_type(self):
        """ Also when asked with the old type (workflow templates, scripts
        and copies of old jobs). """
        self._old_job()
        job = self.pm.saveJob(OLD, OLD_PARAMS)
        self.assertEqual((job.id, job['jobtype']),
                         ('WarpReconstruct/job002', NEW))
        self.assertEqual(_job_type(self.pm.join(job.id, 'job.star')), NEW)


if __name__ == '__main__':
    unittest.main()
