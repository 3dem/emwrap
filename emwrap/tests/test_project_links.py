# **************************************************************************
# *
# * Authors:     J.M. de la Rosa Trevin (delarosatrevin@gmail.com)
# *
# * This program is free software; you can redistribute it and/or modify
# * it under the terms of the GNU General Public License as published by
# * the Free Software Foundation; either version 3 of the License, or
# * (at your option) any later version.
# *
# **************************************************************************

""" Unit tests for new projects created from some jobs of another one, with
links to the job folders (ProjectManager.exportJobs, see project_records),
in temporary projects (no datasets, GPUs or cluster needed):

    python -m unittest emwrap.tests.test_project_links
"""

import os
import shutil
import tempfile
import unittest
import unittest.mock

from emwrap.base.config import ProcessingConfig
from emwrap.base.project_data import ProjectData
from emwrap.base.project_records import ProjectLinks
from emwrap.base.project_manager import ProjectManager

FORM = {'sections': [{'label': 'Input', 'params': [
    {'name': 'input', 'paramClass': 'PathParam'},
    {'name': 'value'},
]}]}

# Import (1) <- Align (2) <- Reconstruct (3); Other (4) is independent
JOBS = [
    ('External/job001', {'input': 'data/*.mrc', 'value': '1'}),
    ('External/job002', {'input': 'External/job001/out.star', 'value': '2'}),
    ('External/job003', {'input': 'External/job002/out.star', 'value': '3'}),
    ('External/job004', {'input': 'data/other.mrc', 'value': '4'}),
]


def _read(path):
    with open(path) as f:
        return f.read()


class TestProjectLinks(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='emwrap_links_')
        for name, value in [('get_job_form', FORM),
                            ('get_job_conf', {'output': 'External'})]:
            patcher = unittest.mock.patch.object(
                ProcessingConfig, name, lambda jobType, v=value: v)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = unittest.mock.patch.object(
            ProcessingConfig, 'validate_paths', lambda: False)
        patcher.start()
        self.addCleanup(patcher.stop)

        # The raw data of the source, linked as 'data'
        self.raw = self._path('raw')
        os.makedirs(self.raw)
        self.source = self._project('source', data=self.raw)
        for jobId, params in JOBS:
            job = self.source.saveJob('test', params)
            self.assertEqual(job.id, jobId)
            self._succeed(self.source, jobId)
        self.source.update()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def _path(self, *p):
        return os.path.join(self.tmp, *p)

    def _project(self, name, data=None):
        path = self._path(name)
        os.makedirs(path)
        if data:
            os.symlink(data, os.path.join(path, 'data'))
        return ProjectManager(path, create=True, verbose=0)

    @staticmethod
    def _succeed(pm, jobId):
        """ As if the job was launched and it finished successfully. """
        with pm._project_write('test launch'):
            pm._data.setJobStatus(jobId, ProjectData.STATUS_LAUNCHED)
            pm._persist_workflow()
        with open(pm.join(jobId, 'out.star'), 'w') as f:
            f.write('data_\n')
        open(pm.join(jobId, 'RELION_JOB_EXIT_SUCCESS'), 'w').close()

    def _export(self, jobIds=('External/job001', 'External/job002'),
                name='target', source=None):
        source = source or self.source
        return source.exportJobs(list(jobIds), self._path(name), user='tester')

    # ------------------------------------------------------------------
    def test_missing_dependencies(self):
        pm = self.source
        self.assertEqual(pm.getMissingDependencies(['External/job003']),
                         ['External/job001', 'External/job002'])
        self.assertEqual(pm.getMissingDependencies(['External/job002',
                                                    'External/job001']), [])
        with self.assertRaisesRegex(Exception, 'also need: External/job001'):
            self._export(['External/job002'])
        self.assertFalse(os.path.exists(self._path('target')))

    def test_only_succeeded(self):
        os.remove(self.source.join('External/job004', 'RELION_JOB_EXIT_SUCCESS'))
        open(self.source.join('External/job004', 'RELION_JOB_EXIT_FAILURE'), 'w').close()
        with self.assertRaisesRegex(Exception, 'Only succeeded'):
            self._export(['External/job004'])
        self.assertFalse(os.path.exists(self._path('target')))
        self.assertEqual(ProjectLinks(self.source.path).getExports(), [])

    def test_target_must_be_new(self):
        os.makedirs(self._path('target'))
        with self.assertRaisesRegex(Exception, 'already exists'):
            self._export()
        with self.assertRaisesRegex(Exception, 'inside this project'):
            self.source.exportJobs(['External/job004'],
                                   self.source.join('sub'))

    def test_export_creates_linked_project(self):
        self.source.saveJobAnnotation('External/job002', 'Align', 'good one')
        label = self.source.saveLabel({'name': 'best', 'color': 'red'})
        self.source.setJobLabels('External/job002', [label['id']])

        target = self._export()
        # Links to the job folders and to the data, same ids
        for jobId in ['External/job001', 'External/job002']:
            path = target.join(jobId)
            self.assertTrue(os.path.islink(path))
            self.assertEqual(os.path.realpath(path),
                             os.path.realpath(self.source.join(jobId)))
            self.assertTrue(target.isImportedJob(jobId))
        self.assertEqual(os.path.realpath(target.join('data')),
                         os.path.realpath(self.raw))

        wf = target.get_workflow()
        self.assertEqual([j.id for j in wf.jobs()],
                         ['External/job001', 'External/job002'])
        self.assertTrue(all(j['status'] == 'Succeeded' for j in wf.jobs()))
        parents = {i.parent.id for i in wf.getJob('External/job002').inputs}
        self.assertEqual(parents, {'External/job001'})

        # Annotations and labels are copied
        self.assertEqual(target.getJobAnnotation('External/job002'),
                         {'runName': 'Align', 'comment': 'good one'})
        self.assertEqual(target.getJobLabels('External/job002'), [label['id']])

        # Records with the same id in both projects
        exports = self.source.getExports()
        imports = ProjectLinks(target.path).getImports()
        self.assertEqual(len(exports), 1)
        self.assertEqual(exports[0]['id'], imports[0]['id'])
        self.assertEqual(exports[0]['user'], 'tester')
        links = target.getJobLinks()
        self.assertTrue(links['imported']['External/job001']['locked'])
        self.assertIn('External/job002', self.source.getJobLinks()['exported'])

        # New jobs after the source ids, using the imported outputs
        job = target.saveJob('test', {'input': 'External/job002/out.star'})
        self.assertEqual(job.id, 'External/job005')
        target.update()
        self.assertFalse(os.path.exists(self.source.join('External/job005')))

    def test_imported_jobs_are_read_only(self):
        target = self._export()
        jobId = 'External/job002'
        jobStar = self.source.join(jobId, 'job.star')
        before = _read(jobStar)

        for func in [lambda: target.saveJob(jobId, {'value': 'X'}),
                     lambda: target.runJob(jobId, clean=True),
                     lambda: target.scheduleJob(jobId),
                     lambda: target.stopJob(jobId)]:
            with self.assertRaisesRegex(Exception, 'read-only'):
                func()
        self.assertEqual(_read(jobStar), before)
        self.assertTrue(os.path.exists(self.source.join(jobId, 'out.star')))

        # Duplicating gives an editable job, with the same input
        id_map = target.duplicateJobs([jobId])
        newId = id_map[jobId]
        self.assertFalse(target.isImportedJob(newId))
        target.saveJob(newId, {'value': 'X'})

    def test_imported_status_is_frozen(self):
        target = self._export()
        jobId = 'External/job002'
        # Changes in the source folder (not possible while locked, but e.g.
        # done by hand) do not change the job here
        os.remove(self.source.join(jobId, 'RELION_JOB_EXIT_SUCCESS'))
        open(self.source.join(jobId, 'RELION_JOB_RUNNING'), 'w').close()
        target.update()
        target = ProjectManager(target.path, verbose=0)
        self.assertEqual(target.get_workflow().getJob(jobId)['status'],
                         'Succeeded')

    def test_dangling_link_keeps_job(self):
        target = self._export()
        os.rename(self.source.path, self._path('moved'))
        target = ProjectManager(target.path, verbose=0)
        target.update()
        self.assertTrue(target.get_workflow().hasJob('External/job002'))

    def test_exported_jobs_are_locked(self):
        self._export()
        pm = self.source
        jobId = 'External/job002'
        for func, action in [(lambda: pm.saveJob(jobId, {'value': 'X'}), 'saved'),
                             (lambda: pm.runJob(jobId, clean=True), 'run again'),
                             (lambda: pm.scheduleJob(jobId), 'scheduled'),
                             (lambda: pm.deleteJobs([jobId]), 'delete'),
                             (lambda: pm.clean(), 'clean')]:
            with self.assertRaisesRegex(Exception, 'other projects use'):
                func()
        self.assertTrue(os.path.exists(pm.join(jobId, 'out.star')))
        # Jobs not exported can still be changed
        pm.saveJob('External/job004', {'value': 'X'})
        pm.deleteJobs(['External/job003'])

    def test_unlock_when_target_deleted(self):
        target = self._export()
        shutil.rmtree(target.path)  # outside EMhub, links only
        self.assertTrue(os.path.exists(self.source.join('External/job002',
                                                        'out.star')))
        self.source.deleteJobs(['External/job003', 'External/job002'])
        self.assertEqual(self.source.getExports(), [])
        self.assertEqual(ProjectLinks(self.source.path).getExports(), [])

    def test_unlock_when_imported_job_deleted(self):
        target = self._export()
        jobId = 'External/job002'
        child = target.saveJob('test', {'input': f'{jobId}/out.star'})
        with self.assertRaisesRegex(Exception, 'is used by External/job005'):
            target.deleteJobs([jobId])
        target.deleteJobs([child.id, jobId])
        # Only the link was removed
        self.assertFalse(os.path.lexists(target.join(jobId)))
        self.assertTrue(os.path.exists(self.source.join(jobId, 'out.star')))
        self.assertEqual(list(target.getJobLinks()['imported']),
                         ['External/job001'])
        # job002 unlocked in the source, job001 still locked
        self.source.deleteJobs(['External/job003', jobId])
        with self.assertRaisesRegex(Exception, 'other projects use'):
            self.source.deleteJobs(['External/job001'])

    def test_release_export(self):
        target = self._export()
        exportId = self.source.getExports()[0]['id']
        self.source.releaseExport(exportId)
        self.assertFalse(target.getJobLinks()['imported']['External/job001']['locked'])
        self.source.saveJob('External/job002', {'value': 'X'})
        with self.assertRaisesRegex(Exception, 'no export'):
            self.source.releaseExport(exportId)
        # Still read-only in the target
        with self.assertRaisesRegex(Exception, 'read-only'):
            target.saveJob('External/job002', {'value': 'Y'})

    def test_clean_target_keeps_source(self):
        target = self._export()
        target.clean()
        self.assertEqual(list(target.get_workflow().jobs()), [])
        self.assertTrue(os.path.exists(self.source.join('External/job002',
                                                        'out.star')))
        self.assertEqual(ProjectLinks(target.path).getImports(), [])
        # The source is unlocked
        self.source.deleteJobs(['External/job003', 'External/job002'])

    def test_export_from_linked_project(self):
        """ Jobs imported in a project are linked to the project with the
        folders when exported again (no chains of links), and locked there. """
        middle = self._export(name='middle')
        own = middle.saveJob('test', {'input': 'External/job002/out.star'})
        self._succeed(middle, own.id)
        middle.update()

        final = self._export(['External/job001', 'External/job002', own.id],
                             name='final', source=middle)
        self.assertEqual(os.readlink(final.join('External/job001')),
                         self.source.join('External/job001'))
        self.assertEqual(os.readlink(final.join(own.id)), middle.join(own.id))
        self.assertEqual(sorted(r['target'] for r in self.source.getExports()),
                         sorted([middle.path, final.path]))
        self.assertEqual([r['target'] for r in middle.getExports()],
                         [final.path])
        with self.assertRaisesRegex(Exception, 'other projects use'):
            middle.deleteJobs([own.id])


if __name__ == '__main__':
    unittest.main()
