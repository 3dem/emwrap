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

""" Status of a job that does not match what happened: setting it by hand
(ProjectManager.setJobStatus), checking if the job process is alive and a
job launched again before its previous run ended (no datasets, GPUs nor
queueing system needed):

    python -m unittest emwrap.tests.test_job_status
"""

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest
import unittest.mock

from emtools.hpc import ClusterJob
from emtools.metadata import RelionStar
from emtools.utils import FolderManager

from emwrap.base.processing_pipeline import ProcessingPipeline
from emwrap.base.project_manager import ProjectManager

JOB = 'External/job001'


class JobStatusTestCase(unittest.TestCase):
    """ Project with one job, registered with a status. """

    def setUp(self):
        self.path = tempfile.mkdtemp(prefix='emwrap_project_')
        self.pm = ProjectManager(self.path, create=True, verbose=0)
        self._procs = []

    def tearDown(self):
        for p in self._procs:
            p.kill()
            p.wait()
        shutil.rmtree(self.path, ignore_errors=True)

    def _job(self, status, marker=None):
        wf = self.pm.get_workflow()
        wf.registerJob(JOB, jobtype='emw-test', status=status, alias='None')
        RelionStar.workflow_to_pipeline(wf, self.pm.pipeline_star)
        os.makedirs(self.pm.join(JOB))
        RelionStar.write_jobstar('emw-test', {'param': 'x'},
                                 self.pm.join(JOB, 'job.star'))
        if marker:
            self._write(f'RELION_JOB_{marker}', '')
        self.pm.update()

    def _write(self, fn, content):
        with open(self.pm.join(JOB, fn), 'w') as f:
            f.write(content)

    def _markers(self):
        return sorted(fn.replace('RELION_JOB_', '')
                      for fn in os.listdir(self.pm.join(JOB))
                      if fn.startswith('RELION_JOB_'))

    def _status(self):
        """ Status after an update, as a new ProjectManager (as EMhub). """
        pm = ProjectManager(self.path, verbose=0)
        pm.update()
        return pm._getJob(JOB)['status']

    def _launch(self, alive=True):
        """ Write process.id for a process launched as a local job (its
        command line has the job folder), alive or already ended. """
        p = subprocess.Popen([sys.executable, '-c',
                              'import time; time.sleep(120)', '-o', JOB])
        self._procs.append(p)
        if not alive:
            p.kill()
            p.wait()
        self._write('process.id', f"{p.pid}\n{socket.gethostname()}\n")
        return p


class TestSetJobStatus(JobStatusTestCase):

    def test_running_job_whose_process_died(self):
        self._job('Running', marker='RUNNING')
        self._launch(alive=False)
        self.assertEqual(self._status(), 'Running')
        for status, marker in [('failed', 'EXIT_FAILURE'), ('Aborted', 'EXIT_ABORTED'),
                               ('finished', 'EXIT_SUCCESS')]:
            self.pm.setJobStatus(JOB, status, user='tester')
            self.assertEqual(self._markers(), [marker])
        self.assertEqual(self._status(), 'Succeeded')
        with open(self.pm.join(JOB, 'job.log')) as f:
            log = f.read()
        self.assertIn(f"Status of {JOB} set by hand: Running -> Failed, by tester", log)
        self.assertIn("Failed -> Aborted", log)
        # Not as Running, nothing is running
        with self.assertRaisesRegex(Exception, 'no process alive'):
            self.pm.setJobStatus(JOB, 'Running')
        self.assertEqual(self._status(), 'Succeeded')

    def test_aborted_job_that_is_running(self):
        """ As a job stopped and run again whose first run wrote its abort
        status later: Aborted in project.json with a running process. """
        self._job('Aborted', marker='EXIT_ABORTED')
        self._launch()
        self._write('RELION_JOB_RUNNING', '')
        os.remove(self.pm.join(JOB, 'RELION_JOB_EXIT_ABORTED'))
        self.assertEqual(self._status(), 'Aborted')

        self.assertIs(self.pm.isJobProcessActive(JOB), True)
        with self.assertRaisesRegex(Exception, 'still running .process'):
            self.pm.setJobStatus(JOB, 'Failed')
        self.assertEqual(self._status(), 'Aborted')

        self.pm.setJobStatus(JOB, 'running')
        self.assertEqual(self._markers(), ['RUNNING'])
        self.assertEqual(self._status(), 'Running')

        # Forced: only the status changes, the process is not stopped
        self.pm.setJobStatus(JOB, 'Failed', force=True)
        self.assertEqual(self._status(), 'Failed')
        self.assertIsNone(self._procs[0].poll())
        with open(self.pm.join(JOB, 'job.log')) as f:
            self.assertIn("Running -> Failed (forced)", f.read())

    def test_saved(self):
        self._job('Failed', marker='EXIT_FAILURE')
        self.pm.setJobStatus(JOB, 'Saved')
        self.assertEqual(self._markers(), [])
        self.assertEqual(self._status(), 'Saved')
        # Never launched: as Running only if forced
        with self.assertRaisesRegex(Exception, 'no process alive'):
            self.pm.setJobStatus(JOB, 'Running')
        self.pm.setJobStatus(JOB, 'Running', force=True)
        self.assertEqual(self._status(), 'Running')

    def test_invalid(self):
        self._job('Failed', marker='EXIT_FAILURE')
        for status in ['Scheduled', 'Launched', 'done', '', None]:
            with self.assertRaisesRegex(Exception, 'Invalid job status'):
                self.pm.setJobStatus(JOB, status)
        with self.assertRaises(Exception):
            self.pm.setJobStatus('External/job009', 'Failed')
        # A scheduled job is stopped first
        self._write('schedule.id', '1\n')
        with self.assertRaisesRegex(Exception, 'is scheduled'):
            self.pm.setJobStatus(JOB, 'Aborted')
        self.assertEqual(self._markers(), ['EXIT_FAILURE'])


class TestJobProcessActive(JobStatusTestCase):

    def test_local_process(self):
        self._job('Running', marker='RUNNING')
        self.assertIs(self.pm.isJobProcessActive(JOB), False)  # never launched
        p = self._launch()
        self.assertIs(self.pm.isJobProcessActive(JOB), True)
        self.assertEqual(self.pm._jobProcessLabel(JOB),
                         f"process {p.pid} in {socket.gethostname()}")
        # In another machine: not known
        self._write('process.id', f"{p.pid}\nother-host\n")
        self.assertIsNone(self.pm.isJobProcessActive(JOB))
        # Another process with that pid, not a launch of this job
        self._write('process.id', f"{os.getpid()}\n")
        self.assertIs(self.pm.isJobProcessActive(JOB), False)
        self._launch(alive=False)
        self.assertIs(self.pm.isJobProcessActive(JOB), False)

    def test_cluster_job(self):
        self._job('Aborted', marker='EXIT_ABORTED')
        self._write('job.id', '1234\n')
        self._write('info.json', '{"runs": [{"computing": {"cluster": '
                                 '{"system": "Slurm", "job_id": "1200"}}}]}')
        self.pm.update()  # the runs are read from the cached job info
        for active in [True, False, None]:
            with unittest.mock.patch.object(ClusterJob, 'is_active',
                                            return_value=active) as m:
                self.assertIs(self.pm.isJobProcessActive(JOB), active)
                m.assert_called_once_with('1234', 'Slurm')
        self.assertEqual(self.pm._jobProcessLabel(JOB), 'cluster job 1234')

        # Stopped, but its cluster job has not ended: not run again yet
        with unittest.mock.patch.object(ClusterJob, 'is_active', return_value=True):
            with self.assertRaisesRegex(Exception, 'has not ended yet .cluster job 1234'):
                self.pm.runJob(JOB)
            with self.assertRaisesRegex(Exception, 'still running .cluster job 1234'):
                self.pm.setJobStatus(JOB, 'Failed')
        self.assertEqual(self._markers(), ['EXIT_ABORTED'])
        # The queueing system can not be asked: the status can be set
        with unittest.mock.patch.object(ClusterJob, 'is_active', return_value=None):
            self.pm.setJobStatus(JOB, 'Failed')
        self.assertEqual(self._status(), 'Failed')


class TestSupersededRun(JobStatusTestCase):
    """ A run that is aborted after the job was launched again does not
    write its status in the job folder, that belongs to the new launch. """

    def setUp(self):
        super().setUp()
        self._job('Running', marker='RUNNING')
        self.run_ = ProcessingPipeline.__new__(ProcessingPipeline)
        FolderManager.__init__(self.run_, self.pm.join(JOB))
        self.run_._currentRun = None

    def _abort(self):
        with self.assertRaises(SystemExit):
            self.run_._ProcessingPipeline__abort(None, None)
        return self._markers()

    def test_local(self):
        # Not launched by a project, or its process.id is this process
        self.assertEqual(self._abort(), ['EXIT_ABORTED'])
        self._write('RELION_JOB_RUNNING', '')
        os.remove(self.pm.join(JOB, 'RELION_JOB_EXIT_ABORTED'))
        self._write('process.id', f"{os.getppid()}\n{socket.gethostname()}\n")
        self.assertEqual(self._abort(), ['EXIT_ABORTED'])

        # Launched again: the new process is alive
        self._write('RELION_JOB_RUNNING', '')
        os.remove(self.pm.join(JOB, 'RELION_JOB_EXIT_ABORTED'))
        self._launch()
        self.assertEqual(self._abort(), ['RUNNING'])
        # The process of an old launch, that ended
        self._launch(alive=False)
        self.assertEqual(self._abort(), ['EXIT_ABORTED'])

    def test_cluster(self):
        current = {'system': 'LSF', 'job_id': '100'}
        self._write('job.id', '100\n')
        with unittest.mock.patch.object(ClusterJob, 'current', return_value=current):
            with unittest.mock.patch.object(ClusterJob, 'is_active',
                                            return_value=True) as m:
                self.assertEqual(self._abort(), ['EXIT_ABORTED'])  # this job
                m.assert_not_called()
                # Launched again as cluster job 101, pending or running
                self._write('RELION_JOB_RUNNING', '')
                os.remove(self.pm.join(JOB, 'RELION_JOB_EXIT_ABORTED'))
                self._write('job.id', '101\n')
                self.assertEqual(self._abort(), ['RUNNING'])
                m.assert_called_once_with('101', 'LSF', timeout=5)
            # An old job.id (e.g. run by hand in the job folder)
            for active in [False, None]:
                with unittest.mock.patch.object(ClusterJob, 'is_active',
                                                return_value=active):
                    self.assertEqual(self._abort(), ['EXIT_ABORTED'])


if __name__ == '__main__':
    unittest.main()
