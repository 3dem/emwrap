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

import os
import re
import sys
import shlex
import json
import string
import subprocess
import argparse
import shutil
import socket
import time
from contextlib import contextmanager
from datetime import datetime

import psutil

from emtools.utils import (FolderManager, Process, Color, Path, Timer, Pretty,
                           ResourceMonitor)
from emtools.jobs import BatchManager, Workflow
from emtools.hpc import ClusterJob
from emtools.metadata import Table, StarFile, RelionStar

from .config import ProcessingConfig
from .job_form import JobForm, JobValidationError
from .job_star import read_job_params, clear_job_star_backup
from . import workflow_refs
from .processing_pipeline import ProcessingPipeline
from .job_resources import get_job_gpu_list, count_job_cpus
from .project_data import ProjectData, PROJECT_JSON, LABELS_JSON, EMHUB_DIR
from .project_lock import ProjectLock
from .project_records import ProjectLabels, ProjectLinks


class ProjectManager(FolderManager):
    """ Class to manipulate information about a Relion project. """

    JOB_CLUSTER_ID_FILE = 'job.id'
    JOB_PROCESS_ID_FILE = 'process.id'
    JOB_SCHEDULE_ID_FILE = 'schedule.id'

    # Statuses that can be set by hand (see setJobStatus), with the Relion
    # status file written for each one (none for a saved job)
    MANUAL_STATUSES = {
        ProjectData.STATUS_RUNNING: 'RUNNING',
        ProjectData.STATUS_SUCCEEDED: 'EXIT_SUCCESS',
        ProjectData.STATUS_FAILED: 'EXIT_FAILURE',
        ProjectData.STATUS_ABORTED: 'EXIT_ABORTED',
        ProjectData.STATUS_SAVED: None,
    }
    # Other names accepted for them (lower case)
    MANUAL_STATUS_ALIASES = {'finished': ProjectData.STATUS_SUCCEEDED,
                             'success': ProjectData.STATUS_SUCCEEDED,
                             'failure': ProjectData.STATUS_FAILED}

    # Seconds after loading the project files before checking if they changed
    RELOAD_CHECK_DELAY = 1

    def __init__(self, path, create=False, verbose=1, force=False):
        """ Create a ProjectManager in that path.

        Args:
            path: Path to the project directory.
            create: Create a new project if it does not exist.
            verbose: Verbosity level.
            force: Recompute cached metadata instead of using .emhub/project.json cache.
        """
        path = os.path.abspath(os.path.expanduser(path))
        FolderManager.__init__(self, path)
        self._verbose = verbose
        self._force = force

        if not self.exists():
            raise Exception(f"Project path '{path}' does not exist")

        # Signature of the project files when loaded, to reload only on changes
        self._loadedSignature = None
        self._loadedTime = 0
        if self.exists(self.pipeline_star):
            self.log(f"ProjectManager::: Loading project from: {path}")
            self._loadedSignature = self._diskSignature()
            self._loadedTime = time.time()
            self._wf = self._readPipeline()
            
        elif create:
            # Create a new project
            self._wf = Workflow()
            self._create()
        else:
            raise Exception(f"'{self.pipeline_star} does not exist")

        self._data = ProjectData(self)  

    def _print(self, message, level=1):
        if self._verbose >= level:
            print(f"{Pretty.now()}: {message}", flush=True)

    def get_workflow(self):
        return self._wf

    @property
    def force(self):
        return self._force

    def recomputeAllInfos(self):
        """Recompute all cached job and output metadata and persist project.json."""
        with self._project_write('recompute infos'):
            self._data.recomputeAllInfos()

    def _readPipeline(self):
        """ Read default_pipeline.star without locking. Relion rewrites it
        in place, so retry if it changes (or is incomplete) while reading. """
        return Path.readConsistent(self.pipeline_star, RelionStar.pipeline_to_workflow)

    def _diskSignature(self):
        """ Signature of the files that define the project state. """
        return (Path.signature(self.pipeline_star),
                Path.signature(self.join(PROJECT_JSON)))

    def reload_from_disk(self):
        """Reload pipeline and project.json from disk into memory."""
        self._loadedSignature = self._diskSignature()
        self._loadedTime = time.time()
        if self.exists(self.pipeline_star):
            self._wf = self._readPipeline()
        self._data.reload()

    @contextmanager
    def _project_write(self, message):
        """Exclusive project transaction: lock, reload fresh state, then mutate."""
        with ProjectLock(self.path, message=message):
            self.reload_from_disk()
            yield

    @property
    def pipeline_star(self):
        return self.join('default_pipeline.star')

    def create(self):
        """ Create a new project. Existing files will be cleaned. """
        self.clean()

    def _collect_clean_paths(self):
        """Return job folders and category dirs to remove when cleaning."""
        job_ids = []
        category_dirs = set()

        if self.exists(self.pipeline_star):
            wf = self._readPipeline()
            for job in wf.jobs():
                job_ids.append(job.id)
                if '/' in job.id:
                    category_dirs.add(job.id.split('/', 1)[0])

        # .relion_lock is not included: it is held while cleaning
        static_paths = ['.gui_projectdir', '.TMP_runfiles',
                        '.Trash', 'default_pipeline.star', PROJECT_JSON,
                        ProjectLinks.IMPORTS_JSON, ProjectLinks.EXPORTS_JSON,
                        'Import', 'External']
        return job_ids, category_dirs, static_paths

    def clean(self):
        """Remove all project files and recreate an empty project.

        While holding the lock, files are only moved into a trash folder
        (fast renames); the slow deletion is done after releasing the lock.
        """
        ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        trash = self.join(f'.emwrap_clean_{ts}')

        with ProjectLock(self.path, message='clean project'):
            if exported := ProjectLinks(self.path).exportedJobs(prune=True):
                raise Exception(
                    f"Can not clean the project, other projects use some of "
                    f"its jobs: {self._exportsSummary(exported)}. "
                    f"Release these exports first.")
            job_ids, category_dirs, static_paths = self._collect_clean_paths()
            # Job annotations are stored under .emhub/<category>/<job>
            annotation_dirs = [os.path.join(EMHUB_DIR, name)
                               for name in sorted(category_dirs)]
            names = ([j for j in job_ids if '/' not in j] + sorted(category_dirs)
                     + static_paths + annotation_dirs)

            for name in dict.fromkeys(names):  # unique, keep order
                if self.exists(name):
                    self.log(f"Removing {name}")
                    dst = os.path.join(trash, name)
                    os.makedirs(os.path.dirname(dst), exist_ok=True)
                    os.rename(self.join(name), dst)

            # Keep label definitions, but job ids will be reused
            ProjectLabels(self.join(LABELS_JSON)).clearJobs()

            self._wf = Workflow()
            self._data = ProjectData(self)
            self._create()

        if os.path.exists(trash):
            Process.system(f"rm -rf '{trash}'", print=self.log)

    def run(self, cmd, jobType, wait=False):
        job = self._createJob(jobType)
        job['status'] = 'Launched'
        cmd += f" --output {jobId}"
        self._runCmd(cmd, jobId, wait=wait)

    def listJobDetails(self, job, update=True, tail_lines=10):
        return self._data.listJobDetails(job, update=update, tail_lines=tail_lines)

    def listOutputDetails(self, output, update=True):
        return self._data.listOutputDetails(output, update=update)

    def listJobs(self, update=True):
        return self._data.listJobs(update=update)

    def listOutputs(self):
        return self._data.listOutputs()

    def listInputs(self):
        return self._data.listInputs()

    def getJobAnnotation(self, jobId):
        return self._data.getJobAnnotation(jobId)

    def getJobRuns(self, job):
        """ Return the runs (start, end, elapsed) of a job, from info.json. """
        return self._data.getJobRuns(getattr(job, 'id', job))

    def getJobTiming(self, job):
        """ Return the runs and the pending launch time of a job, from info.json. """
        return self._data.getJobTiming(getattr(job, 'id', job))

    def saveJobAnnotation(self, jobId, runName='', comment=''):
        return self._data.saveJobAnnotation(jobId, runName, comment)

    # ---------------------------- Labels -----------------------------------
    def hasLabels(self):
        """ Return True if the labels file exists in the project. """
        return self._data.labels.exists()

    def getLabels(self):
        """ Return the list of label definitions. """
        return self._data.labels.getLabels()

    def getJobLabels(self, jobId=None):
        """ Return label ids of a job, or the job -> label ids map. """
        return self._data.labels.getJobLabels(jobId)

    def saveLabel(self, label):
        """ Create or update a label definition. """
        with ProjectLock(self.path, message='save label'):
            return self._data.labels.saveLabel(label)

    def deleteLabel(self, labelId):
        """ Delete a label definition and unassign it from all jobs. """
        with ProjectLock(self.path, message='delete label'):
            return self._data.labels.deleteLabel(labelId)

    def setJobLabels(self, jobId, labelIds):
        """ Set the labels assigned to a job. """
        jobId = Path.rmslash(str(jobId))
        with ProjectLock(self.path, message='set job labels'):
            if not self._jobExistsOnDisk(jobId):
                raise Exception(f"There is not job with id: '{jobId}'")
            return self._data.labels.setJobLabels(jobId, labelIds)

    def importLabels(self, labels, jobs):
        """ Create the labels file from existing data if it does not exist. """
        with ProjectLock(self.path, message='import labels'):
            validJobIds = {job.id for job in self._readPipelineWorkflow().jobs()}
            return self._data.labels.importLabels(labels, jobs, validJobIds)

    def _readPipelineWorkflow(self):
        """ Read the workflow from default_pipeline.star (fresh from disk). """
        if self.exists(self.pipeline_star):
            return self._readPipeline()
        return self._wf

    def _jobExistsOnDisk(self, jobId):
        return self._readPipelineWorkflow().hasJob(jobId)

    def update(self):
        """ Update status of the running jobs.

        The status check is done without locking, so frequent refreshes (e.g.
        from the web) do not compete with writers. The lock is only taken when
        there are changes to save. If the project files were modified by
        someone else meanwhile, the state is reloaded and checked again.
        """
        self.log("ProjectManager::: Updating project.")
        t = Timer()
        # Reload only if the project files changed since they were loaded,
        # not checked if just loaded (e.g. a new ProjectManager to update)
        signature = self._loadedSignature
        if (time.time() - self._loadedTime > self.RELOAD_CHECK_DELAY
                and self._diskSignature() != signature):
            self.reload_from_disk()
            signature = self._loadedSignature
        if self._data.updateWorkflow():
            with ProjectLock(self.path, message='update project'):
                if self._diskSignature() == signature:
                    self._persist_workflow()
                else:
                    self.reload_from_disk()
                    if self._data.updateWorkflow():
                        self._persist_workflow()
        self.log(t.getToc(f"{Color.cyan('Update took')}"))

    def _validateJobInputs(self, jobType, params, job=None, for_schedule=False):
        """Validate that provided values match the job form definition."""
        jobForm = ProcessingConfig.get_job_form(jobType)
        if not jobForm:
            return

        skip_path_exists = None
        if for_schedule and job is not None:
            parent_ids = {inp.parent.id for inp in job.inputs}
            job_ids = [j.id for j in self._wf.jobs()]
            parent_ids.update(
                pid for _, _, pid in workflow_refs.job_refs(
                    params, job_ids, self.relpath) if pid != job.id)
            if parent_ids:
                skip_path_exists = lambda value, ids=parent_ids: (
                    isinstance(value, str)
                    and any(self._param_references_job(value, pid)
                            for pid in ids)
                )

        if not ProcessingConfig.validate_paths():
            # Paths outside the project may only exist on the compute nodes
            skip_parents = skip_path_exists
            skip_path_exists = lambda value: (
                self._is_external_path(value)
                or bool(skip_parents and skip_parents(value))
            )

        errors = JobForm.validate_params(
            jobForm, params,
            project_path=self.path,
            skip_path_exists=skip_path_exists,
        )
        if errors:
            raise JobValidationError(errors)

    def _is_external_path(self, param_value):
        """Return True when a param value is an absolute path outside the project."""
        if not isinstance(param_value, str):
            return False

        value = param_value.strip()
        if not os.path.isabs(value):
            return False

        project = os.path.abspath(self.path)
        return os.path.commonpath([project, os.path.abspath(value)]) != project

    def _param_references_job(self, param_value, job_id):
        """Return True when a param value points at a job folder or its outputs."""
        return workflow_refs.string_references_job(param_value, job_id,
                                                   self.relpath)

    def _updateJobInputs(self, job, params):
        # Clear jobs inputs and add new ones
        job.clearInputs()
        jobs = {j.id: j for j in self._wf.jobs()}
        # Also references nested in lists and dicts (e.g. table params)
        for _, item, jobId2 in workflow_refs.job_refs(params, jobs,
                                                       self.relpath):
            job2 = jobs[jobId2]
            data = job2.getOutput(item)
            if data is None:
                data = job2.registerOutput(item, datatype="File")
            elif 'datatype' not in data:
                info = self._data.getOutputInfo(item)
                data['datatype'] = info['type']
                data['info'] = info.get('info', '')
            job.addInputs([data])

    def saveJob(self, jobTypeOrId, params, update=True):
        """ Save a job. If jobId = None, a new job is created
        and the parameters are saved. If jobId is not None,
        the save action is allowed only if the job is in 'Saved'
        state.
        By default, the saveJob will first update the workflow.
        You can pass update=False in a context where the
        workflow has been already updated before the call to saveJob.
        """
        with self._project_write('save job'):
            if update:
                self._data.updateWorkflow()

            job = None
            is_existing = self._hasJob(jobTypeOrId)
            job_params = params
            if is_existing:
                self._checkCanModifyJob(jobTypeOrId, 'saved')
                job = self._getJob(jobTypeOrId)
                # FIXME Activate the following validation once we allow to override the job's status
                # if job['status'] != STATUS_SAVED:
                #     raise Exception("Can only save un-run jobs.")
                job_params = self._readJobParams(job, extraParams=params)
                self._data.resetJobForSave(job.id)
                self._writeJobStarFile(job['jobtype'], job_params, self.join(job.id, 'job.star'))
            else:
                if jobDef := ProcessingConfig.get_job_form(jobTypeOrId):
                    job = self._createJob(jobTypeOrId, params, update=False)

            if job is None:
                raise Exception(f"{jobTypeOrId} is not an existing jobId or job type.")

            self._data.setJobStatus(job.id, ProjectData.STATUS_SAVED)
            self._updateJobInputs(job, job_params)
            # Only the saved job needs to be computed again, forcing all of
            # them reads every output (minutes on network file systems), and
            # the files of the other jobs were just checked with the lock
            self._data.forceJobInfo(job.id)
            self._data.updateWorkflow(checkFiles=False)
            self._persist_workflow()

        return job

    def copyJob(self, jobId, params=None):
        """ Make a copy of an existing job and optionally update some params. """
        job = self._getJob(jobId)
        job_params = self._readJobParams(job, extraParams=params)
        self.saveJob(job['jobtype'], job_params)

    _JOB_REF_RE = workflow_refs.JOB_REF_RE

    def _external_job_ref(self, param_value, jobIds):
        """ Return the job id referenced by param_value when it is a job
        not in jobIds, otherwise None. """
        return workflow_refs.external_ref(param_value, jobIds, self.relpath)

    def _instanciateJobs(self, jobDict, external_inputs='keep', cleared=None):
        """
        Instanciate jobs in jobDict giving new Ids and preserving dependencies.
        This method can be called from duplicateJobs or from loadWorkflow.
        See workflow_refs.instantiate for external_inputs and cleared.
        """
        return workflow_refs.instantiate(
            jobDict,
            lambda _, jobType, params: self.saveJob(jobType, params).id,
            external_inputs=external_inputs, cleared=cleared,
            relpath=self.relpath)

    def duplicateJobs(self, jobIds):
        """ Duplicate one or many jobs.
        If there are more than one job, the links will be
        fixed to preserve relations to the newly created jobs.
        """
        def _jobInfo(jobId):
            job = self._getJob(jobId)
            return {
                'jobtype': job['jobtype'],
                'params': self._readJobParams(job),
            }

        return self._instanciateJobs({jobId: _jobInfo(jobId) for jobId in jobIds})

    def _clearExternalRefs(self, jobId, params, jobIds, cleared=None):
        """ Return a copy of params where the references to jobs not in
        jobIds (also nested in lists and dicts) are cleared, adding
        {'jobid', 'param', 'value'} to cleared for each one. """
        return workflow_refs.clear_external(params, jobIds, cleared, jobId,
                                            self.relpath)

    def getWorkflowJobs(self, jobIds, clear_external=False, cleared=None):
        """ Return the workflow {'jobs': [{jobid, jobtype, params}]} of the
        given job ids, in that order (see exportWorkflow, loadWorkflow).

        Args:
            clear_external: clear the params referencing jobs that are not
                in jobIds, their ids would mean other jobs in another
                project (e.g. a workflow template).
            cleared: optional list, filled with {'jobid', 'param', 'value'}
                of each cleared param.
        """
        jobs = []
        ids = {workflow_refs.normalize_id(j) for j in jobIds}
        for jobId in jobIds:
            job = self._getJob(workflow_refs.normalize_id(jobId))
            params = self._readJobParams(job)
            if clear_external:
                params = self._clearExternalRefs(job.id, params, ids, cleared)
            jobs.append({
                'jobid': job.id,
                'jobtype': job['jobtype'],
                'params': params,
            })
        return {'jobs': jobs}

    def exportWorkflow(self, jobIds, output_path, in_project=True,
                       clear_external=True, cleared=None):
        """" Export a subworkflow with the given job ids.

        Args:
            jobIds: ids of the jobs to export, in the given order
            output_path: JSON file to write the workflow
            in_project: if True, the file is written in the project folder
                (only with the output_path name), otherwise in output_path.
            clear_external, cleared: see getWorkflowJobs. By default, the
                references to jobs that are not exported are cleared.
        Returns:
            The path of the written file.
        """
        workflow_json = self.getWorkflowJobs(jobIds,
                                             clear_external=clear_external,
                                             cleared=cleared)

        # FIXME: For now, let's write all outputs to the project directory
        if in_project:
            output_path = self.join(os.path.basename(output_path))
        with open(output_path, 'w') as f:
            json.dump(workflow_json, f, indent=4)
        return output_path

    def loadWorkflow(self, external_inputs='clear', cleared=None, **kwargs):
        """ Load a workflow with jobs templates (workflow_file, workflow_id
        or the workflow dict). See _instanciateJobs for external_inputs
        and cleared. By default, the references to jobs not in the
        workflow are cleared: their ids come from the project where the
        workflow was made and mean other jobs here. Use 'keep' only for
        jobs copied from this same project. """
        if 'workflow_file' in kwargs:
            workflow_file = kwargs['workflow_file']
            if not os.path.exists(workflow_file):
                raise Exception(f"Workflow file not found: {workflow_file}")
            with open(workflow_file) as f:
                workflow = json.load(f)
        elif 'workflow_id' in kwargs:
            workflow = ProcessingConfig.get_workflow(kwargs['workflow_id'])
        elif 'workflow' in kwargs:
            workflow = kwargs['workflow']
        else:
            raise Exception("workflow_id, workflow_file or workflow is required.")

        jobDict = {
            workflow_refs.normalize_id(e['jobid']): {
                'jobtype': e['jobtype'], 'params': e['params']}
            for e in workflow['jobs']
        }
        return self._instanciateJobs(
            jobDict,
            external_inputs=external_inputs, cleared=cleared)

    def runJob(self, jobTypeOrId, params=None, clean=False, wait=False, update=True):
        """ Run a job.
        If the job already exist:
            - Must provide jobId and
            - Optionally, some params to override
            - Clean = True will clean up the output directory before run
        If it is a new job:
            - Must provide jobType and params
        """
        if not jobTypeOrId:
            raise Exception("Job type or id is required to run a job.")

        jobTypeOrId = Path.rmslash(jobTypeOrId)
        job = None
        jobStar = None
        job_params = None
        launcher_cmd = None

        with self._project_write('run job'):
            if update:
                self._data.updateWorkflow()

            if self._hasJob(jobTypeOrId):
                self._checkCanModifyJob(jobTypeOrId, 'run again')
                job = self._getJob(jobTypeOrId)
                jobStar = os.path.join(job.id, 'job.star')
                jobType = job['jobtype']

                if (self._data.isActiveJob(job)
                        and not self._hasScheduleId(job.id)):
                    raise Exception("Can not re-run running or launched jobs.")

                # e.g. a stopped job whose cancelled cluster job did not end
                # yet: it would write in the job folder of the new run
                if self.isJobProcessActive(job):
                    raise Exception(
                        f"The previous run of {job.id} has not ended yet "
                        f"({self._jobProcessLabel(job.id)}). Wait for it to "
                        f"end and run the job again.")

                job_params = self._readJobParams(job, extraParams=params)

                if clean:
                    self.log(f"Clean job folder {job.id}")
                    self._deleteJobFolder(job)
                    self.mkdir(job.id)
                    self._data.clearJobOutputs(job.id)

                jobDef = ProcessingConfig.get_job_conf(jobType)
                self._updateJobInputs(job, job_params)
                self._writeJobStarFile(job['jobtype'], job_params, self.join(job.id, 'job.star'))
                self._validateJobInputs(jobType, job_params, job=job)

            else:
                job_params = params
                jobType = jobTypeOrId
                jobDef = ProcessingConfig.get_job_conf(jobType)
                if jobDef:
                    self._validateJobInputs(jobType, job_params)
                    job = self._createJob(jobType, job_params, update=False)
                    self._updateJobInputs(job, job_params)
                    jobStar = os.path.join(job.id, 'job.star')

            if job is None:
                raise Exception(f"{jobTypeOrId} is not an existing jobId or job type.")

            launcher = ProcessingConfig.get_job_launcher(jobType)

            if not launcher:
                raise Exception(f"Invalid launcher for job type: {jobType}")

            self._data._clearJobStatusFiles(job.id)
            self._removeScheduleId(job.id)
            launcher_cmd = f"{launcher} -i {jobStar} -o {job.id}"
            self._persist_workflow()

        self._runCmd(launcher_cmd, job.id, wait=wait, job_params=job_params)

        with self._project_write('mark job launched'):
            self._data.setJobStatus(job.id, ProjectData.STATUS_LAUNCHED)
            self._persist_workflow()

        return job

    def _hasScheduleId(self, job_id):
        return self.exists(job_id, self.JOB_SCHEDULE_ID_FILE)

    def _readSchedulePid(self, job_id):
        return self.readScheduleProcess(job_id)[0]

    def readScheduleProcess(self, job_id):
        """ (pid, host) of the schedule watcher of a scheduled job, from its
        schedule.id file: the pid in the first line and the host in the
        second one (None for files written before the host was stored).
        (None, None) if the file does not exist or is empty. """
        try:
            with open(self.join(job_id, self.JOB_SCHEDULE_ID_FILE)) as f:
                lines = [line.strip() for line in f.readlines()]
        except OSError:
            return None, None
        pid = lines[0] if lines and lines[0] else None
        host = lines[1] if len(lines) > 1 and lines[1] else None
        return pid, host

    def _isScheduleWatcherActive(self, job_id):
        pid, host = self.readScheduleProcess(job_id)
        if not pid:
            return False
        if host and not self.same_host(host, socket.gethostname()):
            return True  # Running in another host, it can not be checked here
        try:
            os.kill(int(pid), 0)
            return True
        except (OSError, ValueError):
            return False

    def _removeScheduleId(self, job_id):
        path = self.join(job_id, self.JOB_SCHEDULE_ID_FILE)
        if os.path.exists(path):
            os.remove(path)

    def _scheduleWatcherCmd(self, job_id, interval_minutes):
        return [
            sys.executable, '-m', 'emwrap',
            '--path', self.path,
            '--schedule-watch', job_id,
            '--interval', str(interval_minutes),
        ]

    def _startScheduleWatcher(self, job_id, interval_minutes=5):
        """Spawn a detached process that monitors one scheduled job."""
        job_dir = self.join(job_id)
        os.makedirs(job_dir, exist_ok=True)
        job_log = self._jobLogPath(job_id)
        cmd = self._scheduleWatcherCmd(job_id, interval_minutes)
        self._log(
            f"Starting schedule watcher: {' '.join(cmd)}",
            jobFile=job_log, flush=True)
        log_file = open(job_log, 'a')
        p = subprocess.Popen(
            cmd,
            cwd=self.path,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            close_fds=True,
            start_new_session=True,
        )
        self._log(
            f"Started schedule watcher for {job_id} (pid={p.pid})",
            jobFile=job_log, flush=True)
        return p.pid

    def _stopScheduleWatcher(self, jobId):
        """Stop the per-job schedule watcher process."""
        job_log = self._jobLogPath(jobId)
        pid, host = self.readScheduleProcess(jobId)
        if not pid:
            self._removeScheduleId(jobId)
            return False

        if host and not self.same_host(host, socket.gethostname()):
            # The pid is of another machine: without schedule.id the
            # watcher exits by itself in its next check
            self._log(f"Schedule watcher of {jobId} runs on {host} (pid {pid}), "
                      f"it exits in its next check", jobFile=job_log, flush=True)
            self._removeScheduleId(jobId)
            return True

        self._log(f"Stopping schedule watcher, pid={pid}",
                  jobFile=job_log, flush=True)
        if Process.checkChilds(None, self.path, kill=True, pid=pid,
                               verbose=max(self._verbose - 1, 0)):
            self._log(f"Killed schedule watcher pid {pid}",
                      jobFile=job_log, flush=True)
        else:
            self._log(f"Schedule watcher pid {pid} is not running",
                      jobFile=job_log, flush=True)

        self._removeScheduleId(jobId)
        return True

    def _jobLogPath(self, job_id):
        return self.join(job_id, 'job.log')

    def _checkScheduledDependencies(self, job):
        """Check parent jobs for each input and log readiness to job.log."""
        job_log = self._jobLogPath(job.id)
        inputs = list(job.inputs)

        if not inputs:
            self._log(
                f"No input dependencies; job {job.id} is ready to launch.",
                jobFile=job_log, flush=True)
            return True

        all_ready = True
        for inp in inputs:
            input_id = inp.id
            parent_id = inp.parent.id
            parent = self._getJob(parent_id, validateExists=False)
            if parent is None:
                all_ready = False
                self._log(
                    f"Checking input {input_id}, parent job {parent_id} not found",
                    jobFile=job_log, flush=True)
                continue

            status = parent['status']
            if status == ProjectData.STATUS_SUCCEEDED:
                self._log(
                    f"Input {input_id} is ready, parent job {parent_id} finished.",
                    jobFile=job_log, flush=True)
            else:
                all_ready = False
                self._log(
                    f"Checking input {input_id}, parent job {parent_id} not "
                    f"finished (status {status})",
                    jobFile=job_log, flush=True)

        return all_ready

    def scheduleJob(self, job_id, interval_minutes=5):
        """Schedule an existing saved job and start a watcher process for it."""
        if not job_id:
            raise Exception("Job id is required to schedule a job.")

        job_id = Path.rmslash(job_id)
        if not self._hasJob(job_id):
            raise Exception(f"{job_id} is not an existing jobId.")

        self._checkReadOnly(job_id)

        if not self.exists(job_id, 'job.star'):
            raise Exception(
                f"Job {job_id} has no saved parameters. Save the job before scheduling.")

        with self._project_write('schedule job'):
            self._data.updateWorkflow()
            self._checkCanModifyJob(job_id, 'scheduled')
            job = self._getJob(job_id)

            if self._isScheduleWatcherActive(job.id):
                raise Exception(f"Job {job.id} is already scheduled.")

            if (self._data.isActiveJob(job)
                    and not self._hasScheduleId(job.id)):
                raise Exception("Can not schedule running or launched jobs.")

            if self._hasScheduleId(job.id):
                self._removeScheduleId(job.id)

            job_params = self._readJobParams(job)
            self._updateJobInputs(job, job_params)
            self._validateJobInputs(
                job['jobtype'], job_params, job=job, for_schedule=True)
            self._data._clearJobStatusFiles(job.id)
            self._data.setJobStatus(job.id, ProjectData.STATUS_SCHEDULED)
            self._persist_workflow()

        job_log = self._jobLogPath(job_id)
        self._log(
            f"Job {job_id} scheduled; starting watcher (interval "
            f"{interval_minutes} min)",
            jobFile=job_log, flush=True)
        self._startScheduleWatcher(job_id, interval_minutes=interval_minutes)
        return self._getJob(job_id)

    def watchScheduledJob(self, job_id, interval_minutes=5):
        """Monitor one scheduled job and launch it when dependencies are ready."""
        if interval_minutes <= 0:
            raise Exception("Schedule interval must be greater than zero minutes.")

        job_id = Path.rmslash(job_id)
        job_log = self._jobLogPath(job_id)
        watcher_pid = str(os.getpid())
        # The pid of the watcher and the host running it
        with open(self.join(job_id, self.JOB_SCHEDULE_ID_FILE), 'w') as f:
            f.write(f"{watcher_pid}\n{socket.gethostname()}\n")
        self._log(
            f"Schedule watcher started for {job_id} (pid={watcher_pid})",
            jobFile=job_log, flush=True)

        while True:
            if not self._hasScheduleId(job_id):
                self._log(
                    f"Schedule watcher for {job_id}: cancelled, exiting",
                    jobFile=job_log, flush=True)
                return False

            current_pid = self._readSchedulePid(job_id)
            if current_pid and current_pid != watcher_pid:
                self._log(
                    f"Schedule watcher for {job_id}: replaced by pid "
                    f"{current_pid}, exiting",
                    jobFile=job_log, flush=True)
                return False

            ready = False
            with self._project_write('schedule watch'):
                if not self._hasScheduleId(job_id):
                    self._log(
                        f"Schedule watcher for {job_id}: cancelled, exiting",
                        jobFile=job_log, flush=True)
                    return False

                self._data.updateWorkflow()
                job = self._getJob(job_id)
                ready = self._checkScheduledDependencies(job)

            if ready:
                break

            self._log(
                f"Waiting {interval_minutes} min before next dependency check",
                jobFile=job_log, flush=True)
            time.sleep(interval_minutes * 60)

        self._log(
            f"All inputs ready. Launching current job {job_id}.",
            jobFile=job_log, flush=True)
        self.runJob(job_id, wait=False, update=True)
        return True

    def getJobQueue(self, jobId):
        """ Name and config of the queue used by a job (from its params), or
        (name, None) if it was not submitted to a configured queue. """
        qname = self._readJobParams(self._getJob(jobId)).get('queue.name', 'NO-NAME')
        if qname in ('', 'None', 'NO-NAME', 'NO-QUEUE'):
            return qname, None
        return qname, ProcessingConfig.get_queue(qname)

    def _readClusterJobId(self, jobId):
        """ Cluster job id of a job submitted to a queue (from its job.id). """
        with open(self.join(jobId, self.JOB_CLUSTER_ID_FILE)) as f:
            return f.readline().strip()

    def canInspectJob(self, jobId):
        """ True if the job has a cluster job id and its queue defines an
        'inspect' command (see inspectJob). """
        if not self.exists(jobId, self.JOB_CLUSTER_ID_FILE):
            return False
        _, queue = self.getJobQueue(jobId)
        return bool(queue and queue.get('inspect'))

    def inspectJob(self, jobId, timeout=90):
        """ Run the 'inspect' command of the job's queue for its cluster job,
        e.g. "inspect": "$SCRIPTS/lsf_inspect_job.sh {job_id} --json"
        (see emtools.hpc.ClusterJob.inspect), adding the queue name. """
        cluster_job_id = self._readClusterJobId(jobId)
        qname, queue = self.getJobQueue(jobId)
        if not queue or not queue.get('inspect'):
            raise Exception(f"No 'inspect' command configured for queue '{qname}'.")
        try:
            result = ClusterJob.inspect(queue['inspect'], cluster_job_id, timeout=timeout)
        except Exception as e:
            raise Exception(f"Inspecting job {jobId}: {e}")
        return {'queue': qname, **result}

    def _stopClusterJob(self, jobId):
        """Cancel a job that was submitted to a cluster queue."""
        qname, queue = self.getJobQueue(jobId)
        if qname == 'NO-NAME':
            raise Exception(f"No queue name found for stopping job {jobId}.")
        if not queue:
            raise Exception(f"Queue {qname} not found in config for stopping job {jobId}.")

        scriptLog = self.join(jobId, 'job.log')
        try:
            p = ClusterJob.run(queue['cancel'], self._readClusterJobId(jobId))
        except Exception as e:
            self._log("ERROR: Stopping CLUSTER job failed", jobFile=scriptLog)
            self._log(f"  Error: '{e}'", jobFile=scriptLog)
            return
        if p.returncode == 0:
            self._log(f"Stopping CLUSTER job, {shlex.join(p.args)}", jobFile=scriptLog, flush=True)
        else:
            self._log("ERROR: Stopping CLUSTER job failed", jobFile=scriptLog)
            self._log(f"  Error: '{p.stderr.rstrip()}'", jobFile=scriptLog)

    @staticmethod
    def same_host(host1, host2):
        """ True if two host names are the same machine (short names, so
        'cryo-em-wkst03' and 'cryo-em-wkst03.stjude.org' are). """
        def _short(h):
            return str(h or '').strip().split('.')[0].lower()
        return bool(_short(host1)) and _short(host1) == _short(host2)

    def readLocalProcess(self, jobId):
        """ (pid, host) of the root process of a locally launched job, from
        its process.id file: the pid in the first line and the host in the
        second one (None for files written before the host was stored).
        (None, None) if the file does not exist or is empty. """
        try:
            with open(self.join(jobId, self.JOB_PROCESS_ID_FILE)) as f:
                lines = [line.strip() for line in f.readlines()]
        except OSError:
            return None, None
        pid = lines[0] if lines and lines[0] else None
        host = lines[1] if len(lines) > 1 and lines[1] else None
        return pid, host

    def _jobProcessLabel(self, jobId):
        """ 'cluster job N' or 'process N in HOST' of the last launch of a
        job, from its job.id or process.id file ('' if there is none). """
        try:
            if clusterJobId := self._readClusterJobId(jobId):
                return f"cluster job {clusterJobId}"
        except OSError:
            pass
        pid, host = self.readLocalProcess(jobId)
        if not pid:
            return ''
        return f"process {pid}" + (f" in {host}" if host else '')

    def isJobProcessActive(self, job):
        """ Check if the process of the last launch of a job is alive: its
        cluster job is pending or running (it asks the queueing system) or,
        for a job run locally, its root process exists in this machine.

        Returns:
            True if it is alive, False if it is not (or the job was never
            launched) and None if it is not known: the queueing system could
            not be queried or the local process is in another machine.
        """
        jobId = getattr(job, 'id', job)
        try:
            clusterJobId = self._readClusterJobId(jobId)
        except OSError:
            clusterJobId = ''
        if clusterJobId:
            # The queueing system recorded by the runs, if any started
            system = next(
                (c['system'] for r in reversed(self.getJobRuns(jobId) or [])
                 if (c := (r.get('computing') or {}).get('cluster'))
                 and c.get('system')), None)
            try:
                return ClusterJob.is_active(clusterJobId, system)
            except Exception:
                return None

        pid, host = self.readLocalProcess(jobId)
        if not pid:
            return False
        if host and not self.same_host(host, socket.gethostname()):
            return None
        try:
            # A launch of this job, not another process reusing an old pid
            return any(jobId in arg for arg in psutil.Process(int(pid)).cmdline())
        except (psutil.NoSuchProcess, ValueError):
            return False
        except psutil.Error:
            return None

    # ------------------- Where a job runs and its usage ---------------------
    # From the files written by emwrap in the job folder (job.id, process.id,
    # schedule.id, info.json, job.log and profile/runNN.csv), never querying
    # the queueing system. The job is a workflow job (id and 'status').
    def getClusterJobId(self, job):
        """ Id of the last cluster job of a job submitted to a queue, or ''
        (run locally). It is the job.id written when submitting (only kept
        if the last launch was submitted to a queue) or, for older jobs, the
        cluster job recorded in the last run (info.json). """
        try:
            if clusterJobId := self._readClusterJobId(job.id):
                return clusterJobId
        except OSError:
            pass
        if job['status'] in ('Launched', 'Running'):
            return ''  # launched locally, the last run may be an old one
        runs = self.getJobRuns(job)
        computing = (runs[-1].get('computing') or {}) if runs else {}
        return str((computing.get('cluster') or {}).get('job_id') or '')

    def getLocalProcess(self, job, runs=None):
        """ {'pid', 'host'} of a job run locally (not in a cluster), {} if
        not known. From process.id (older files have no host) or, for jobs
        without it, the job process recorded in the last run (info.json).
        Strings, '' if not known. Only for jobs without a cluster job id
        (see getClusterJobId); runs: the job runs, if already read. """
        pid, host = self.readLocalProcess(job.id)
        if pid and host:
            return {'pid': pid, 'host': host}
        if job['status'] in ('Launched', 'Running') and pid:
            return {'pid': pid, 'host': ''}  # the last run may be an old one
        runs = self.getJobRuns(job) if runs is None else runs
        computing = next((r['computing'] for r in reversed(runs)
                          if r.get('computing')), None) or {}
        if computing.get('cluster'):
            return {}
        pid = pid or str(computing.get('pid') or '')
        host = str(computing.get('host') or '')
        return {'pid': pid, 'host': host} if pid else {}

    def getScheduleProcess(self, job):
        """ {'pid', 'host'} of the schedule watcher of a scheduled job
        (schedule.id, host '' in older files), {} if it is not scheduled. """
        if job['status'] != 'Scheduled':
            return {}
        pid, host = self.readScheduleProcess(job.id)
        return {'pid': pid, 'host': host or ''} if pid else {}

    def readScheduleLog(self, jobId, maxLines=300):
        """ Lines of job.log written since the job was last scheduled (the
        schedule watcher logs its dependency checks there), the last
        maxLines of them. """
        try:
            with open(self._jobLogPath(jobId), errors='replace') as f:
                lines = [line for line in f.read().splitlines() if line.strip()]
        except OSError:
            return []
        start = 0
        for i, line in enumerate(lines):
            if f"Job {jobId} scheduled" in line:
                start = i
        return lines[start:][-maxLines:]

    def getJobProfiles(self, jobId, active=False, maxPoints=400, maxRuns=5):
        """ Resource usage of the last maxRuns profiled runs of a job (the
        'profile' param or EMWRAP_PROFILE, see ResourceMonitor): run number,
        start, end, interval, node GPUs, file (from the project root),
        samples, summary (from info.json, computed from the CSV while the
        run has none) and series (the CSV columns reduced to maxPoints, see
        ResourceMonitor.load_series). If active (job Launched or Running),
        the last run without end has 'latest': its last sample and 'age',
        seconds since it was written (a killed run never gets an end).
        Reads info.json, not the cached runs, to get the last summary. """
        info = ProcessingPipeline.readJobInfo(self.join(jobId, 'info.json')) or {}
        runs = info.get('runs') or []
        profiles = []
        for i, run in enumerate(runs):
            profile = run.get('profile') or {}
            csvFile = self.join(jobId, profile['file']) if profile.get('file') else None
            if not csvFile or not os.path.exists(csvFile):
                continue
            try:
                data = ResourceMonitor.load_series(csvFile, maxPoints)
                summary = profile.get('summary') or ResourceMonitor.summarize(csvFile)
            except Exception as e:
                print(f"Reading profile {csvFile}: {e}")
                continue
            entry = {'run': i + 1, 'start': run.get('start') or '',
                     'end': run.get('end') or '',
                     'interval': profile.get('interval'),
                     'gpus': profile.get('gpus') or ResourceMonitor.csv_gpus(csvFile),
                     'file': os.path.join(jobId, profile['file']),
                     'samples': data['samples'], 'summary': summary,
                     'series': data['series']}
            if (active and i == len(runs) - 1 and not run.get('end')
                    and data['last']):
                age = time.time() - os.path.getmtime(csvFile)
                entry['latest'] = dict(data['last'], age=round(age))
            profiles.append(entry)
        return profiles[-maxRuns:]

    def _stopLocalJob(self, jobId):
        """Kill a locally launched job using its recorded root process id."""
        scriptLog = self.join(jobId, 'job.log')
        if not self.exists(jobId, self.JOB_PROCESS_ID_FILE):
            self._log(
                f"No {self.JOB_PROCESS_ID_FILE} found for local job {jobId}",
                jobFile=scriptLog, flush=True)
            return

        pid, host = self.readLocalProcess(jobId)

        if not pid:
            self._log(
                f"Empty {self.JOB_PROCESS_ID_FILE} for local job {jobId}",
                jobFile=scriptLog, flush=True)
            return

        if host and not self.same_host(host, socket.gethostname()):
            # The pid is of another machine, it might be any process here
            self._log(
                f"ERROR: Local job {jobId} runs on {host} (pid {pid}), "
                f"it can not be stopped from {socket.gethostname()}",
                jobFile=scriptLog, flush=True)
            return

        self._log(f"Stopping LOCAL job, pid={pid}", jobFile=scriptLog, flush=True)
        if Process.checkChilds(None, self.path, kill=True, pid=pid,
                               verbose=max(self._verbose - 1, 0)):
            self._log(
                f"Killed process tree for pid {pid}",
                jobFile=scriptLog, flush=True)
        else:
            self._log(
                f"Process {pid} is not running or could not be killed",
                jobFile=scriptLog, flush=True)

    def stopJob(self, jobId):
        """ Stop a job. """
        self._checkReadOnly(jobId)
        if self._hasScheduleId(jobId):
            with self._project_write('cancel scheduled job'):
                job = self._getJob(jobId)
                self._stopScheduleWatcher(jobId)
                self._data.setJobStatus(jobId, ProjectData.STATUS_SAVED)
                self._persist_workflow()
            return job

        with self._project_write('stop job'):
            job = self._getJob(jobId)
            if not self._data.isActiveJob(job):
                raise Exception("Can not stop non-running jobs.")

            self._data._signalJobAbort(jobId)
            job_params = self._readJobParams(job)
            qname = job_params.get('queue.name', 'NO-NAME')
            queue = (None if qname in ('None', 'NO-NAME', 'NO-QUEUE')
                     else ProcessingConfig.get_queue(qname))

            if self.exists(jobId, self.JOB_CLUSTER_ID_FILE) and queue:
                self._stopClusterJob(jobId)
            else:
                self._stopLocalJob(jobId)

            # Clear stale RELION_JOB_RUNNING so refresh cannot revert Aborted.
            self._data._writeJobRelionStatus(jobId, 'EXIT_ABORTED')
            self._data.setJobStatus(jobId, ProjectData.STATUS_ABORTED)
            self._persist_workflow()
        return job

    @classmethod
    def manualStatus(cls, status):
        """ Status of MANUAL_STATUSES for a name in any case or one of its
        aliases (e.g. 'finished'), it raises if it is not one of them. """
        name = str(status or '').strip().lower()
        name = cls.MANUAL_STATUS_ALIASES.get(name, name).lower()
        for s in cls.MANUAL_STATUSES:
            if s.lower() == name:
                return s
        raise Exception(f"Invalid job status '{status}', expected one of: "
                        f"{', '.join(cls.MANUAL_STATUSES)}.")

    def setJobStatus(self, jobId, status, force=False, user=None):
        """ Set by hand the status recorded for a job, to correct it when it
        does not match what happened (e.g. a job shown as running whose
        process died, or as aborted while it is running).

        Only the status is changed: its Relion status file in the job
        folder, project.json and default_pipeline.star. The process of the
        job is not stopped (see stopJob) and its outputs are not touched.

        Args:
            jobId: Job id.
            status: One of MANUAL_STATUSES (in any case) or 'finished'.
            force: Set the status even if it does not agree with the job
                process: by default, a job whose process is alive can only
                be set as Running, and as Running only if it is not known
                to be dead.
            user: Who is changing it, written in the job.log.
        """
        jobId = Path.rmslash(str(jobId))
        status = self.manualStatus(status)

        with self._project_write('set job status'):
            job = self._getJob(jobId)
            self._checkCanModifyJob(jobId, 'changed')
            if self._hasScheduleId(jobId):
                raise Exception(f"Job {jobId} is scheduled, stop it before "
                                f"changing its status.")
            oldStatus = job['status']
            if not force:
                active = self.isJobProcessActive(job)
                where = self._jobProcessLabel(jobId)
                if status == ProjectData.STATUS_RUNNING:
                    if active is False:
                        raise Exception(
                            f"Job {jobId} can not be set as {status}, it has "
                            f"no process alive" + (f" ({where} ended)." if where else '.'))
                elif active:
                    raise Exception(
                        f"Job {jobId} can not be set as {status}, it is still "
                        f"running ({where}). Stop it first.")

            if suffix := self.MANUAL_STATUSES[status]:
                self._data._writeJobRelionStatus(jobId, suffix)
            else:
                self._data._clearJobStatusFiles(jobId)
            self._data.setJobStatus(jobId, status)
            self._log(f"Status of {jobId} set by hand: {oldStatus} -> {status}"
                      + (f", by {user}" if user else '')
                      + (" (forced)" if force else ''),
                      jobFile=self._jobLogPath(jobId), flush=True)
            self._persist_workflow()
        return job

    def _deleteJobFolder(self, job, validate=True):
        if (validate and self._data.isActiveJob(job)
                and not self._hasScheduleId(job.id)):
            raise Exception("Can not delete launched or running jobs, stop them first.")

        if not self.exists('.Trash'):
            self.mkdir('.Trash')

        jobId = job.id
        now = datetime.now()
        uniqueTs = now.strftime("%Y%m%d_%H%M%S_%f")
        newName = f"{uniqueTs}_{os.path.basename(jobId)}"
        self.log(f"Deleting job {jobId}: mv {self.join(jobId)} {self.join('.Trash', newName)}")
        if self.exists(jobId):
            shutil.move(self.join(jobId), self.join('.Trash', newName))

    def deleteJobs(self, jobIds):
        """ Clean up job's folder. """
        deleted = []
        with self._project_write('delete jobs'):
            jobIds = [Path.rmslash(j) for j in jobIds]
            self._checkCanDeleteJobs(jobIds)
            unlinked = []
            for jobId in jobIds:
                if job := self._getJob(jobId, validateExists=False):
                    if self.isImportedJob(jobId):
                        # Only the link, never the folder of the source
                        self._unlinkImportedJob(jobId)
                        unlinked.append(jobId)
                    else:
                        self._deleteJobFolder(job)
                    self._data.removeJobFromWorkflow(job)
                    deleted.append(jobId)
                else:
                    raise Exception(f"{jobId} is not an existing jobId.")

            if unlinked:
                self._data.links.removeImportedJobs(unlinked)
                self._data._loadImports()
            self._persist_workflow()
        return deleted

    # ------------------ Jobs shared with other projects --------------------
    # See project_records: a new project can be created with links to some
    # jobs of this one (exportJobs). These jobs are read-only there
    # (imported) and locked here while the other project links to them.

    def isImportedJob(self, jobId):
        """ True if the job is a read-only link to the job of another
        project (also if a job folder is a link not in imports.json). """
        jobId = Path.rmslash(str(jobId))
        return (self._data.isImportedJob(jobId)
                or os.path.islink(self.join(jobId)))

    def _checkReadOnly(self, jobId):
        """ Raise if the job is imported from another project. """
        jobId = Path.rmslash(str(jobId))
        if self.isImportedJob(jobId):
            source = self._data.importedJobs.get(jobId, {}).get('source')
            source = f" from {source}" if source else ''
            raise Exception(
                f"Job {jobId} is read-only, it was imported{source}. "
                f"Duplicate it to have a copy that can be changed.")

    @staticmethod
    def _exportsSummary(exported):
        """ 'job (target, ...)' of {job_id: [export records]}. """
        return '; '.join(
            f"{jobId} ({', '.join(sorted({r['target'] for r in records}))})"
            for jobId, records in sorted(exported.items()))

    def _checkCanModifyJob(self, jobId, action):
        """ Raise if the job is read-only (imported) or used by another
        project (exported). The caller must hold the project lock: the
        exports that are not live anymore are pruned. """
        jobId = Path.rmslash(str(jobId))
        self._checkReadOnly(jobId)
        if records := self._data.links.exportedJobs(prune=True).get(jobId):
            raise Exception(
                f"Job {jobId} can not be {action}, other projects use it: "
                f"{self._exportsSummary({jobId: records})}. "
                f"Release the export first.")

    def _jobChildren(self, jobId):
        """ Ids of the jobs with an input from the given job. """
        return [j.id for j in self._wf.jobs()
                if any(i.parent is not None and i.parent.id == jobId
                       for i in j.inputs)]

    def _checkCanDeleteJobs(self, jobIds):
        """ Raise if some jobs are used by other projects, or are imported
        and used by jobs that are not deleted. """
        exported = self._data.links.exportedJobs(prune=True)
        if locked := {j: exported[j] for j in jobIds if j in exported}:
            raise Exception(
                f"Can not delete jobs, other projects use them: "
                f"{self._exportsSummary(locked)}. Release the exports first.")
        for jobId in jobIds:
            if self._hasJob(jobId) and self.isImportedJob(jobId):
                if users := [c for c in self._jobChildren(jobId)
                             if c not in jobIds]:
                    raise Exception(
                        f"Imported job {jobId} is used by {', '.join(users)}, "
                        f"delete them first.")

    def _unlinkImportedJob(self, jobId):
        path = self.join(jobId)
        if not os.path.islink(path):
            raise Exception(f"Imported job {jobId} is not a link: {path}")
        self.log(f"Deleting imported job {jobId}: rm {path} (link)")
        os.unlink(path)

    def getJobParents(self, jobId, jobIds=None):
        """ Ids of the jobs used as input by a job: the pipeline input
        edges and the references in its params (also nested). """
        job = self._getJob(jobId, validateExists=False)
        parents = {i.parent.id for i in job.inputs if i.parent is not None}
        if jobIds is None:
            jobIds = [j.id for j in self._wf.jobs()]
        try:
            params = self._readJobParams(job)
        except Exception:
            params = {}
        parents.update(pid for _, _, pid in
                       workflow_refs.job_refs(params, jobIds, self.relpath))
        parents.discard(job.id)
        return parents

    def getMissingDependencies(self, jobIds):
        """ Return the ids of the jobs needed by the given ones (also
        indirectly) that are not in jobIds, sorted by index. """
        selected = {Path.rmslash(str(j)) for j in jobIds}
        allIds = [j.id for j in self._wf.jobs()]
        missing, seen = set(), set()
        pending = list(selected)
        while pending:
            jobId = pending.pop()
            if jobId in seen or not self._wf.hasJob(jobId):
                continue
            seen.add(jobId)
            for pid in self.getJobParents(jobId, allIds):
                if pid not in selected:
                    missing.add(pid)
                pending.append(pid)
        return self._sortJobIds(missing)

    def _sortJobIds(self, jobIds):
        def _index(jobId):
            job = self._wf.getJob(jobId)
            return job.index if job is not None else 0
        return sorted(jobIds, key=_index)

    def getJobLinks(self):
        """ Jobs shared with other projects, e.g. to show them:
        {'imported': {job_id: {id, source, created, user, locked}},
         'exported': {job_id: [{id, target, created, user}]}}
        An imported job is 'locked' while its source still has the export,
        otherwise the source might change or delete it. Only live exports
        are returned (nothing is written). """
        links = self._data.links
        imported = {}
        sourceExports = {}
        for r in links.getImports():
            source = r.get('source', '')
            if source not in sourceExports:
                try:
                    sourceExports[source] = {
                        e.get('id'): set(e.get('jobs', []))
                        for e in ProjectLinks(source).getExports()}
                except Exception:
                    sourceExports[source] = None  # unknown: not readable
            exports = sourceExports[source]
            for jobId in r.get('jobs', []):
                imported[jobId] = {
                    'id': r.get('id'), 'source': source,
                    'created': r.get('created', ''), 'user': r.get('user', ''),
                    'locked': (exports is None
                               or jobId in exports.get(r.get('id'), ())),
                }
        exported = {
            jobId: [{k: r.get(k, '') for k in ('id', 'target', 'created', 'user')}
                    for r in records]
            for jobId, records in links.exportedJobs().items()}
        return {'imported': imported, 'exported': exported}

    def getExports(self):
        """ Return the live export records of this project. """
        return self._data.links.liveExports()

    def releaseExport(self, exportId):
        """ Remove an export record, unlocking its jobs here. The other
        project keeps its links, but these jobs can be changed or deleted
        here from now on. Return the removed record. """
        with ProjectLock(self.path, message='release export'):
            record = self._data.links.removeExport(exportId)
        if record is None:
            raise Exception(f"There is no export with id: '{exportId}'")
        self.log(f"Released export {exportId} of jobs "
                 f"{', '.join(record.get('jobs', []))} to {record.get('target')}")
        return record

    def exportJobs(self, jobIds, targetPath, user=''):
        """ Create a new project with links to the given jobs (read-only
        there), with the same ids. The jobs must have succeeded and they
        can not use other jobs that are not given (see
        getMissingDependencies). The top-level links of this project (e.g.
        data) are also created, the jobs info, run names, comments and
        labels are copied. While the new project links to them, these jobs
        are locked here (see releaseExport).

        Jobs imported here are linked to the project with their folders.
        New jobs in the new project get the ids following the ones of
        this project.

        Args:
            jobIds: ids of the jobs to export.
            targetPath: folder of the new project, it must not exist, but
                its parent folder must.
            user: who exports the jobs (stored in the records).
        Returns:
            The ProjectManager of the new project.
        """
        jobIds = list(dict.fromkeys(Path.rmslash(str(j)) for j in jobIds if j))
        if not jobIds:
            raise Exception("Select the jobs to export.")

        target = os.path.abspath(os.path.expanduser(targetPath))
        if os.path.lexists(target):
            raise Exception(f"The folder of the new project already exists: "
                            f"{target}")
        if not os.path.isdir(os.path.dirname(target)):
            raise Exception(f"The parent folder of the new project does not "
                            f"exist: {os.path.dirname(target)}")
        realSource = os.path.realpath(self.path)
        realTarget = os.path.realpath(os.path.dirname(target))
        if os.path.commonpath([realSource, realTarget]) == realSource:
            raise Exception("The new project can not be inside this project.")

        added = []  # (source path, export id), to undo if something fails
        with self._project_write('export jobs'):
            if self._data.updateWorkflow():
                self._persist_workflow()

            for jobId in jobIds:
                job = self._getJob(jobId)
                if job['status'] != ProjectData.STATUS_SUCCEEDED:
                    raise Exception(f"Only succeeded jobs can be exported, "
                                    f"{jobId} is {job['status']}.")
            if missing := self.getMissingDependencies(jobIds):
                raise Exception(f"The selected jobs also need: "
                                f"{', '.join(missing)}. Select them too.")
            jobIds = self._sortJobIds(jobIds)

            # The links point to the project with the real job folders
            imported = self._data.importedJobs
            groups = {}
            for jobId in jobIds:
                source = (imported[jobId]['source'] if jobId in imported
                          else self.path)
                if not os.path.isdir(os.path.join(source, jobId)):
                    raise Exception(f"Missing folder of job {jobId} in "
                                    f"{source}")
                groups.setdefault(source, []).append(jobId)

            wf = self._readPipeline()
            for job in list(wf.jobs()):
                if job.id not in jobIds:
                    wf.deleteJob(job)

            try:
                os.mkdir(target)
                self._createLinkedProject(target, wf, groups, user, added)
            except Exception:
                self._undoExport(target, added)
                raise

        self.log(f"Exported {len(jobIds)} job(s) to the new project: {target}")
        return ProjectManager(target, verbose=self._verbose)

    def _createLinkedProject(self, target, wf, groups, user, added):
        """ Write the new project of exportJobs (in its empty folder). """
        def _join(*p):
            return os.path.join(target, *p)

        jobIds = [j.id for j in wf.jobs()]
        open(_join('.gui_projectdir'), 'w').close()

        # Top-level links (e.g. data), so the paths of the jobs still work
        for entry in os.scandir(self.path):
            if entry.is_symlink():
                link = os.readlink(entry.path)
                if not os.path.isabs(link):
                    link = os.path.normpath(os.path.join(self.path, link))
                os.symlink(link, _join(entry.name))

        # Links to the job folders
        for source, ids in groups.items():
            for jobId in ids:
                os.makedirs(os.path.dirname(_join(jobId)), exist_ok=True)
                os.symlink(os.path.join(source, jobId), _join(jobId))

        # Jobs info (as here, they do not change), run names and labels
        os.makedirs(_join(EMHUB_DIR), exist_ok=True)
        Path.writeJsonAtomic(_join(PROJECT_JSON), self._data.getJobsData(jobIds))
        for jobId in jobIds:
            annotation = self._data._annotationPath(jobId)
            if os.path.isfile(annotation):
                dst = _join(os.path.relpath(annotation, self.path))
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy2(annotation, dst)
        if self.hasLabels():
            ProjectLabels(_join(LABELS_JSON)).importLabels(
                self.getLabels(), self.getJobLabels(), set(jobIds))

        # Records of the links in both projects, with the same id
        targetLinks = ProjectLinks(target)
        imports = []
        for source, ids in groups.items():
            imports.append(ProjectLinks.newRecord('source', source, ids, user))
        targetLinks.setImports(imports)
        for record in imports:
            source = record['source']
            export = ProjectLinks.newRecord('target', target, record['jobs'],
                                            user, recordId=record['id'])
            if source == self.path:  # holding its lock
                ProjectLinks(source).addExport(export)
            else:
                with ProjectLock(source, message='export jobs'):
                    ProjectLinks(source).addExport(export)
            added.append((source, record['id']))

        # New jobs after the ones of this project, not to reuse its ids
        RelionStar.workflow_to_pipeline(wf, _join('default_pipeline.star'))

    def _undoExport(self, target, added):
        """ Remove the new project of a failed exportJobs and its export
        records (only links are removed, never the job folders). """
        for source, exportId in added:
            try:
                if source == self.path:
                    ProjectLinks(source).removeExport(exportId)
                else:
                    with ProjectLock(source, message='undo export'):
                        ProjectLinks(source).removeExport(exportId)
            except Exception as e:
                self.log(f"ERROR removing export {exportId} from {source}: {e}")
        if os.path.isdir(target) and not os.path.islink(target):
            # rmtree removes the links, it does not follow them
            shutil.rmtree(target, ignore_errors=True)

    def _create(self):
        """ Create a new project in the given path. """
        if self.exists(self.pipeline_star):
            raise Exception(f"Can not create project, pipeline already exists: "
                            f"{self.pipeline_star}")

        self.log(f"Creating new project at: {os.path.abspath(self.path)}")

        with open(self.join('.gui_projectdir'), 'w'):
            pass

        RelionStar.write_pipeline(self.pipeline_star)

    def _persist_workflow(self):
        """Write .emhub/project.json and default_pipeline.star (caller must hold project lock)."""
        self.log(f"Updating {self.pipeline_star}")
        self._data.save()
        tmp_pipeline = self.join(
            f'.{os.path.basename(self.pipeline_star)}.{os.getpid()}.tmp')
        RelionStar.workflow_to_pipeline(self._wf, tmp_pipeline)
        os.replace(tmp_pipeline, self.pipeline_star)

    def _save_workflow_data(self, message='save workflow'):
        with self._project_write(message):
            self._persist_workflow()

    def _saveCmd(self, cmd, jobId):
        """ Write command.txt file to be used for restart. """
        with open(self.join(jobId, 'command.txt'), 'w') as f:
            f.write(f"{cmd}\n")

    def _loadCmd(self, jobId):
        with open(self.join(jobId, 'command.txt')) as f:
            return f.readline().strip()

    @staticmethod
    def _mapPath(cluster, path):
        """ The path as the cluster sees it (the 'mappings' of the queue). """
        for k, v in cluster.get('mappings', {}).items():
            if path.startswith(k):
                return path.replace(k, v)
        return path

    def _log(self, msg, jobFile=None, flush=False):
        """ Log also to a job file. """
        self.log(msg)
        if jobFile:
            with open(jobFile, 'a') as f:
                f.write(f"\n{Pretty.now()}: {msg}\n")
                if flush:
                    f.flush()

    def _resolveOutputFolder(self, output_folder):
        if os.path.isabs(output_folder):
            return output_folder
        return self.join(output_folder)

    @staticmethod
    def _count_job_gpus(job_params):
        """Return the number of GPUs of a job, from Relion's native gpu_ids
        param or from the emwrap gpus param."""
        return len(get_job_gpu_list(job_params))

    @staticmethod
    def _relionJobIsContinue(job_dir):
        """Return 1 when the job folder has Relion run markers (resume), else 0."""
        for status_file in ProjectData.JOB_STATUS_FILES:
            if os.path.exists(os.path.join(job_dir, status_file)):
                return 1
        return 0

    def _writeJobStarFile(self, job_type, params, job_star):
        job_conf = ProcessingConfig.get_job_conf(job_type)
        job_form = ProcessingConfig.get_job_form(job_type)
        values = JobForm.get_values(job_form)
        params_to_write = params
        if job_form:
            params_to_write = JobForm.encode_table_params(job_form, params)
            params_to_write = JobForm.encode_multi_pointer_params(job_form, params_to_write)
        values.update(params_to_write)
        job_dir = os.path.dirname(os.path.abspath(job_star))
        is_continue = self._relionJobIsContinue(job_dir)
        is_tomo = 1 if job_conf.get('tomo', False) else 0

        # Queue submission is handled by ProjectManager, not relion_pipeliner.
        values['do_queue'] = False
        self.log(f"Writing job params: {job_star}")

        RelionStar.write_jobstar(job_type, values, job_star,
                                 isTomo=is_tomo, isContinue=is_continue)
        # A backup left by an interrupted Relion native run is outdated now
        clear_job_star_backup(job_dir)

    @staticmethod
    def _template_format_fields(template):
        """Return placeholder names referenced by a str.format template."""
        return {
            field_name
            for _, field_name, _, _ in string.Formatter().parse(template)
            if field_name is not None
        }

    @classmethod
    def _format_queue_template(cls, template, template_path, qparams):
        """Format a queue template, with readable errors for bad placeholders."""
        placeholders = cls._template_format_fields(template)
        missing = placeholders - set(qparams)
        if missing:
            available = ', '.join(sorted(qparams))
            unknown = ', '.join(sorted(missing))
            raise Exception(
                f"Queue template {Color.bold(template_path)} references "
                f"unknown placeholder(s): {unknown}. "
                f"Available placeholders for this job: {available}. "
                "Please ask your sysadmin to update the queue template script "
                "(the 'template' path configured for this queue in "
                "EMWRAP_CONFIG) so its placeholder names match the "
                "available ones.")

        return template.format(**qparams)

    @staticmethod
    def _queueParams(queue, job_params):
        """Return the values of the queue params for a job: the defaults of
        the queue definition (EMWRAP_CONFIG['queues'][i]['params']) updated
        with the job's 'queue.param.<qname>.<name>' values. Jobs created
        without the web form (API, MCP, workflows, command line) usually
        do not have all of them. A missing or None job value takes the
        default, any other value (also '') overrides it."""
        qprefix = f"queue.param.{queue['name']}."
        qparams = {p['name']: p['default'] for p in queue.get('params', [])
                   if 'name' in p and p.get('default') is not None}
        qparams.update({k[len(qprefix):]: v for k, v in job_params.items()
                        if k.startswith(qprefix) and v is not None})
        return qparams

    @staticmethod
    def _gpu_line(queue, gpus, gpu_type, qparams):
        """ The {gpu_line} of a queue template for a job with GPUs: the
        queue's 'gpu_line' (a format string with {gpus}, {gpu_type} and
        {mig}; '' for none) or, by default, the LSF one. """
        mig = ':mig=2' if qparams.get('mig', False) else ''
        fmt = queue.get('gpu_line')
        if fmt is None:
            gpu_line = ProcessingConfig.DEFAULT_GPU_LINE.format(gpus=gpus, mig=mig)
            if gpu_type != 'any':
                gpu_line += f'\n#BSUB -R {gpu_type.lower()}'
            return gpu_line
        try:
            return fmt.format(gpus=gpus, gpu_type=gpu_type, mig=mig)
        except (KeyError, IndexError, ValueError) as e:
            raise Exception(f"Invalid 'gpu_line' of queue {queue.get('name')}: "
                            f"{fmt!r} ({e}). It can use {{gpus}}, {{gpu_type}} "
                            f"and {{mig}}.")

    def _prepareQueueSubmission(self, cmd, job_params, folder_path, job_id=None):
        """Build cluster submission script content and command for a job folder."""
        qname = job_params.get('queue.name', 'NO-NAME')

        def eprint(*args, **kwargs):
            print(Pretty.now(), *args, file=sys.stderr, flush=True, **kwargs)

        eprint(f'qname = {qname}\n')

        if qname == 'None':
            return None

        queue = ProcessingConfig.get_queue(qname)
        if not queue:
            msg = f"Queue {qname} not found in config for submitting job {job_id}."
            self.log(msg)
            eprint(msg)
            return None

        return self.renderQueueSubmission(queue, cmd, job_params, folder_path,
                                          self.path, job_id=job_id)

    @classmethod
    def renderQueueSubmission(cls, queue, cmd, job_params, folder_path,
                              working_dir, job_id=None):
        """ The job script and the submit command of a job for a queue
        entry (variables expanded), without writing or running anything.
        Used by _prepareQueueSubmission and by the queue dry run
        (emwrap.base.queue_test), which renders a queue not saved yet. """
        qname = queue['name']
        qparams = cls._queueParams(queue, job_params)

        script_file = os.path.join(folder_path, 'job.script')
        script_log = os.path.join(folder_path, 'job.log')
        gpus = cls._count_job_gpus(job_params)

        cpus = count_job_cpus(job_params)

        gpu_type = qparams.get('gpu_type', 'any')

        if gpus > 0:
            cores_per_gpu = int(queue.get('cores_per_gpu', 10))
            cpus = max(cpus, gpus * cores_per_gpu)

        gpu_line = cls._gpu_line(queue, gpus, gpu_type, qparams) if gpus else ''

        if cpus == 0:
            raise Exception("Neither CPUs nor GPUs are set. Please set at least one of them.")

        if queue.get('cpu_only', False) and gpus > 0:
            raise Exception(f"Queue {qname} is for CPU-only jobs, but {gpus} GPU(s) "
                            f"were requested. Set GPUs to none or choose a GPU queue.")

        qparams.update({
            'queue_name': qname,
            'jobId': job_id or os.path.basename(folder_path.rstrip(os.sep)),
            'command': cmd,
            'gpu_line': gpu_line,
            'gpus': gpus,
            'cpus': cpus,
            'working_dir': working_dir,
            'job_out': os.path.join(folder_path, 'run.out'),
            'job_err': os.path.join(folder_path, 'run.err')
        })

        template_path = queue['template']
        with open(template_path, 'r') as f:
            template = f.read()

        script_content = cls._format_queue_template(template, template_path, qparams)
        mapped_script = cls._mapPath(queue, script_file)
        submit_cmd = queue['submit'].format(job_script=mapped_script)

        return {
            'queue': queue,
            'script_file': script_file,
            'script_log': script_log,
            'script_content': script_content,
            'submit_cmd': submit_cmd,
        }

    @staticmethod
    def parseSubmitOutput(stdout):
        """ The cluster job id printed by the 'submit' command of a queue
        (only digits, see lsf_submit.sh / slurm_submit.sh), else None. """
        job_id = (stdout or '').strip()
        return job_id if job_id.isdigit() else None

    def _executeQueueSubmission(self, submission):
        script_file = submission['script_file']
        script_log = submission['script_log']
        submit_cmd = submission['submit_cmd']

        self._log(f"Writing CLUSTER submission script: {script_file}",
                  jobFile=script_log, flush=True)
        with open(script_file, 'w') as f:
            f.write(submission['script_content'])

        self._log(f"Executing CLUSTER submit command: {Color.green(submit_cmd)}",
                  jobFile=script_log, flush=True)
        try:
            result = subprocess.run(shlex.split(submit_cmd), check=True,
                                    capture_output=True, text=True)
            job_id = self.parseSubmitOutput(result.stdout)
            if not job_id:
                raise Exception(f"Unexpected submission output: {result.stdout}")
            self._log(f"Submission successful, JOB_ID: {job_id}",
                      jobFile=script_log, flush=True)
            job_dir = os.path.dirname(script_file)
            process_id_file = os.path.join(job_dir, self.JOB_PROCESS_ID_FILE)
            if os.path.exists(process_id_file):
                os.remove(process_id_file)
            with open(os.path.join(job_dir, self.JOB_CLUSTER_ID_FILE), 'w') as f:
                f.write(job_id)
            return job_id
        except subprocess.CalledProcessError as e:
            self._log("ERROR: Submission to cluster failed", jobFile=script_log)
            self._log(f"  Error: '{e.stderr.rstrip()}'", jobFile=script_log)
            self._log("  Maybe try to run locally?\n", jobFile=script_log, flush=True)

    def _runLocalCmd(self, cmd, folder_path, wait=False):
        args = shlex.split(cmd)
        stdout = open(os.path.join(folder_path, 'run.out'), 'a')
        stderr = open(os.path.join(folder_path, 'run.err'), 'a')
        logged_cmd = self.log(f"{Color.green(args[0])} {Color.bold(' '.join(args[1:]))}")
        stdout.write(f"\n\n{logged_cmd}\n")
        stdout.flush()

        p = subprocess.Popen(args, cwd=self.path,
                             stdout=stdout, stderr=stderr, close_fds=True)
        cluster_id_file = os.path.join(folder_path, self.JOB_CLUSTER_ID_FILE)
        if os.path.exists(cluster_id_file):
            os.remove(cluster_id_file)
        # The pid of the root process and the host running it
        with open(os.path.join(folder_path, self.JOB_PROCESS_ID_FILE), 'w') as f:
            f.write(f"{p.pid}\n{socket.gethostname()}\n")
        if wait:
            p.wait()

    def submitJob(self, job_type, params, output_folder, dry=False):
        """Submit a job outside the project workflow.

        When dry=False, write job.star in output_folder and either run locally
        or submit to a cluster queue based on queue parameters in params.
        When dry=True, only print the run or queue submission commands.
        """
        if isinstance(params, str):
            params = ProcessingPipeline.loadParams(params)

        job_conf = ProcessingConfig.get_job_conf(job_type)
        if job_conf is None:
            raise Exception(f"Unknown job type: {job_type}.")

        launcher = ProcessingConfig.get_job_launcher(job_type)
        if not launcher:
            raise Exception(f"Invalid launcher for job type: {job_type}")

        folder_path = self._resolveOutputFolder(output_folder)
        job_star = os.path.join(output_folder, 'job.star')
        cmd = f"{launcher} -i {job_star} -o {output_folder}"

        submission = self._prepareQueueSubmission(cmd, params, folder_path)

        if dry:
            if submission:
                print('COMMAND:', submission['submit_cmd'])
                print('SCRIPT:', submission['script_content'])
            else:
                print('COMMAND:', cmd)
            return cmd

        os.makedirs(folder_path, exist_ok=True)
        self._writeJobStarFile(job_type, params, os.path.join(folder_path, 'job.star'))

        if submission:
            return self._executeQueueSubmission(submission)

        self._runLocalCmd(cmd, folder_path)
        return cmd

    def _runCmd(self, cmd, jobId, wait=False, job_params=None):
        self._saveCmd(cmd, jobId)
        folder_path = self.join(jobId)
        # Written before launching, the run moves it to its own info
        ProcessingPipeline.updateJobInfo(os.path.join(folder_path, 'info.json'),
                                         launched=Pretty.now())
        if submission := self._prepareQueueSubmission(cmd, job_params, folder_path,
                                                      job_id=jobId):
            # FIXME Implement the wait option when submitting to a cluster
            self._executeQueueSubmission(submission)
        else:
            self._runLocalCmd(cmd, folder_path, wait=wait)

    def get_workflow(self):
        return self._wf

    def _readJobParams(self, job, extraParams=None):
        """ Read params from job.star and optionally update
        some of the params.
        """
        # job.star.emwrap while relion_pipeliner runs the job (see job_star)
        job_params = read_job_params(self.join(job.id))
        if extraParams:
            job_params.update(extraParams)
        job_form = ProcessingConfig.get_job_form(job['jobtype'])
        if job_form:
            job_params = JobForm.decode_json_params(job_form, job_params)
        return job_params

    def _createJob(self, jobType, params, update=True):
        # A new job never gets a job type that was merged into another one
        jobType = ProcessingConfig.get_job_type(jobType)
        jobConf = ProcessingConfig.get_job_conf(jobType)

        if jobConf is None:
            raise Exception(f"Unknown job type: {jobType}.")

        # Get jobIndex for the new job
        jobIndex = self._wf.jobNextIndex

        # Setup job's id as its output folder, base on the
        # configured output folder for this jobType and its ID
        jobTypeFolder = jobConf.get('output', 'External')
        jobId = f'{jobTypeFolder}/job{jobIndex:03}'
        self.mkdir(jobId)

        # Register the new job in the workflow dict
        # and write updated pipeline_star
        job = self._wf.registerJob(jobId,
                                   status=ProjectData.STATUS_SAVED,
                                   alias='None',
                                   jobtype=jobType)

        # Write job.star file
        self._writeJobStarFile(jobType, params, self.join(jobId, 'job.star'))

        if update:
            self._data.setJobStatus(job.id, ProjectData.STATUS_SAVED)
            self._save_workflow_data()

        return job

    def _hasJob(self, jobId):
        if not jobId:
            return False
        return self._wf.hasJob(Path.rmslash(jobId))

    def _getJob(self, jobId, validateExists=True):
        """ Load a given job and check its folder exist. """
        jid = Path.rmslash(jobId)
        if not self._wf.hasJob(jid):
            raise Exception(f"There is not job with id: '{jobId}'")

        if validateExists and not self.exists(jobId):
            raise Exception(f"Missing folder for job: '{jobId}'")

        return self._wf.getJob(jid)

    def readJobInfo(self, job, default=None):
        """Load info.json for a workflow job folder."""
        job_id = getattr(job, 'id', job)
        return ProcessingPipeline.readJobInfo(self.join(job_id, 'info.json'),
                                              default=default)

    def loadJobInfo(self, job):
        """Load the info.json file for a given run."""
        return self.readJobInfo(job, default=None)

    def loadJobOutputs(self, job):
        filesDict = {}
        # if jobInfo := self.loadJobInfo(job):
        #     filesDict = {o['files'][0][0]: o for o in jobInfo['outputs'].values()}
        return filesDict

    @staticmethod
    def main():
        p = argparse.ArgumentParser(
            prog='emw',
            description='emwrap project manager, compatible with the Relion '
                        'project structure. This program should be run in '
                        'the project folder')

        p.add_argument('--path', '-p', metavar="PROJECT_PATH",
                       help="Project path", default='.', nargs='?')
        g = p.add_mutually_exclusive_group()

        g.add_argument('--update', '-u', action='store_true',
                       help="Update job status and pipeline star file.")

        # list is None unless -l/--list appears; bare -l uses const 'jobs'.
        g.add_argument('--list', '-l', nargs='?', default=None,
                       metavar='JOB_ID', const='',
                       help="List all jobs or the details of a given one if JOB_ID is passed.")

        g.add_argument('--run', '-r', nargs='+',
                       metavar=('JOB_TYPE_OR_ID', 'PARAMS'),
                       help="Run a new job, passing job type and params"
                            "or re-run an existing one passing job_id."
                            "If --clean is added, the output folder will "
                            "be cleaned before running the job. ")
        g.add_argument('--schedule', metavar='JOB_ID',
                       help="Schedule an existing saved job. A watcher process "
                            "is started for this job and exits after launch.")
        g.add_argument('--schedule-watch', metavar='JOB_ID',
                       help="Internal: monitor one scheduled job until its "
                            "dependencies are ready, then launch it.")
        g.add_argument('--save', '-s', nargs=2,
                       metavar=('JOB_TYPE_OR_ID', 'PARAMS'),
                       help="Save an existing job or create a new one, "
                            "updating the parameters")
        g.add_argument('--copy', '-y', nargs='+',
                       metavar=('JOB_ID', 'PARAMS'),
                       help="Copy an existing job and optionally, "
                            "updating some parameters")
        g.add_argument('--duplicate', nargs='+',
                       metavar='JOB_IDS',
                       help="Duplicate one or more jobs, preserving relations.")
        g.add_argument('--delete', '-d', nargs='+', metavar='JOB_IDS',
                       help="Delete one or more jobs.")

        g.add_argument('--stop', '-t', metavar='JOB_ID',
                       help="Stop a launched or running job.")
        g.add_argument('--set-status', nargs=2, metavar=('JOB_ID', 'STATUS'),
                       help="Set by hand the status recorded for a job, when "
                            "it is not the right one: "
                            f"{', '.join(ProjectManager.MANUAL_STATUSES)}. "
                            "The job process is not stopped. Use --force to "
                            "set a status that does not agree with the job "
                            "process (alive or not).")

        g.add_argument('--export-workflow', nargs='+', metavar='JOB_ID_OR_OUTPUT',
                       help="Export the given jobs as a workflow JSON file: "
                            "[JOB_ID ...] OUTPUT_JSON. If no job id is given, "
                            "all the project jobs are exported. The workflow can "
                            "be loaded in other projects with --workflow.")
        g.add_argument('--workflow', '-w', metavar='WORKFLOW_FILE',
                       help="Load a workflow from a JSON file and create its jobs.")
        g.add_argument('--export-jobs', nargs='+', metavar='JOB_ID_OR_PATH',
                       help="Create a new project with links to the given "
                            "jobs: JOB_ID [JOB_ID ...] NEW_PROJECT_PATH. The "
                            "jobs are read-only there and locked here while "
                            "the new project uses them.")
        g.add_argument('--exports', action='store_true',
                       help="List the jobs of this project used by other "
                            "projects (exports) and the imported ones.")
        g.add_argument('--release-export', metavar='EXPORT_ID',
                       help="Release an export: its jobs can be changed or "
                            "deleted here again (see --exports).")

        g.add_argument('--submit', nargs=3,
                       metavar=('JOB_TYPE', 'PARAMS_OR_FILE', 'OUTPUT_FOLDER'),
                       help="Submit a job: write job.star and run locally or "
                            "submit to a cluster queue. PARAMS_OR_FILE is a "
                            "JSON string or a path to a .json or .star file. "
                            "Use --dry to only print the commands.")

        g.add_argument('-k', '--check', action='count', default=0,
                       help='Check and/or kill processes related to this project.'
                            'Pass more than one -k to kill processes.')

        p.add_argument('-v', '--verbose', action='count', default=0,
                       help='Increase verbosity (-v or -vv).')

        p.add_argument('--dry', action='store_true',
                       help="With --submit, print the run or queue submission "
                            "commands without writing files or executing.")

        p.add_argument('--wait', action='store_true',
                       help="Works with --run and make the project waits for "
                            "the sub-process to complete. Useful for scripting "
                            "and benchmarking.")

        p.add_argument('--clean', '-c', action='store_true',
                       help="If this option is used alone, it will "
                            "clean project files and create a new project. "
                            "If used in with --run, it will clean the job "
                            "output before running the command. ")

        p.add_argument('--force', '-f', action='store_true',
                       help='Force recomputation of cached metadata '
                            '(e.g. with --list). With --set-status, set the '
                            'status without checking the job process.')

        p.add_argument('--interval', type=int, default=5,
                       help='Schedule watcher polling interval in minutes '
                            '(used with --schedule and --schedule-watch).')

        args = p.parse_args()
        n = len(sys.argv)

        if n == 1:
            p.print_help(sys.stderr)
            sys.exit(1)
        else:
            pipeline_star = os.path.join(args.path, 'default_pipeline.star')
            create = (not os.path.exists(pipeline_star)
                      and (args.clean or args.workflow))
            pm = ProjectManager(args.path, create=create, verbose=args.verbose,
                                force=args.force and not args.set_status)

        def _params(params, i):
            n = len(params)
            return ProcessingPipeline.loadParams(params[i]) if i < n else None

        if args.update:
            pm.update()

        elif args.list is not None:  # only when -l / --list is on the command line
            if args.force:
                pm.recomputeAllInfos()
            # It can be empty string when no value is passed, and the job id
            # might have a trailing / (e.g. from the shell autocompletion)
            if inputId := Path.rmslash(args.list):
                w = pm.get_workflow()
                if job := w.getJob(inputId):
                    pm.listJobDetails(job)
                elif w.hasData(inputId):
                    pm.listOutputDetails(w.getData(inputId))
                else:
                    print(Color.red(f"ERROR: '{inputId}' is not a job or output "
                                    f"of the project"), file=sys.stderr)
                    sys.exit(1)
            else:
                pm.listJobs()

        elif args.run:
            jobTypeOrId = args.run[0]
            pm.runJob(jobTypeOrId, _params(args.run, 1),
                      clean=args.clean,
                      wait=args.wait)

        elif args.schedule:
            pm.scheduleJob(args.schedule, interval_minutes=args.interval)

        elif args.schedule_watch:
            pm.watchScheduledJob(args.schedule_watch,
                                 interval_minutes=args.interval)

        elif args.copy:
            jobId = args.copy[0]
            pm.copyJob(jobId,  _params(args.copy, 1))

        elif args.duplicate:
            pm.duplicateJobs(args.duplicate)

        elif args.save:
            jobIdOrType = args.save[0]
            params = json.loads(args.save[1])
            pm.saveJob(jobIdOrType, params)

        elif args.stop:
            pm.stopJob(args.stop)

        elif args.set_status:
            pm.setJobStatus(*args.set_status, force=args.force,
                            user=os.environ.get('USER', ''))

        elif args.export_workflow:
            *jobIds, output = args.export_workflow
            if not output.endswith('.json'):
                raise Exception("Expecting: --export-workflow [JOB_ID ...] OUTPUT_JSON")
            if not jobIds:  # export all project jobs
                jobIds = [job.id for job in pm._readPipelineWorkflow().jobs()]
            output = os.path.abspath(output)  # relative to the current folder
            pm.exportWorkflow(jobIds, output, in_project=False)
            pm.log(f"Exported workflow with {len(jobIds)} job(s) to: {output}")

        elif args.export_jobs:
            *jobIds, target = args.export_jobs
            if not jobIds:
                raise Exception("Expecting: --export-jobs JOB_ID [JOB_ID ...] "
                                "NEW_PROJECT_PATH")
            user = os.environ.get('USER', '')
            newPm = pm.exportJobs(jobIds, target, user=user)
            pm.log(f"Created project {newPm.path} with {len(jobIds)} job(s)")

        elif args.exports:
            links = pm.getJobLinks()
            for jobId, records in links['exported'].items():
                for r in records:
                    print(f"EXPORTED {jobId} -> {r['target']} "
                          f"(id: {r['id']}, {r['created']}, {r['user']})")
            for jobId, r in links['imported'].items():
                locked = 'locked' if r['locked'] else 'NOT LOCKED'
                print(f"IMPORTED {jobId} <- {r['source']} ({locked}, "
                      f"id: {r['id']}, {r['created']}, {r['user']})")

        elif args.release_export:
            pm.releaseExport(args.release_export)

        elif args.workflow:
            if args.clean:
                pm.clean()
            id_map = pm.loadWorkflow(workflow_file=args.workflow)
            pm.log(f"Loaded workflow from {args.workflow}: "
                   f"{len(id_map)} job(s) created")
            for old_id, new_id in id_map.items():
                pm.log(f"  {old_id} -> {new_id}")

        elif args.submit:
            params = ProcessingPipeline.loadParams(args.submit[1])
            pm.submitJob(args.submit[0], params, args.submit[2], dry=args.dry)

        elif args.delete:
            pm.deleteJobs(args.delete)

        elif args.clean and not args.run and not args.workflow:
            pm.clean()

        elif args.check > 0:
            kill = args.check > 1
            folderPath = os.path.abspath(pm.path)
            Process.checkChilds('emw', folderPath, kill=kill, verbose=True)

