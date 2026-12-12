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
import json
from datetime import datetime

from emtools.utils import FolderManager, Color, Pretty, Path
from emtools.metadata import StarFile, RelionStar, WarpPopulation
from emtools.image import Image

from .config import ProcessingConfig
from .processing_pipeline import ProcessingPipeline
from .project_lock import atomic_write_json
from .project_labels import ProjectLabels
from .project_links import ProjectLinks
from .job_form import JobForm, iter_param_strings
from .job_star import read_job_params
from . import workflow_refs


# Hidden folder inside the project where EMhub/emwrap keep their own state
EMHUB_DIR = '.emhub'
# Project data cache (jobs/outputs info and extended statuses)
PROJECT_JSON = os.path.join(EMHUB_DIR, 'project.json')
# Project labels (tags) and their assignment to jobs
LABELS_JSON = os.path.join(EMHUB_DIR, 'labels.json')


class ProjectData(FolderManager):
    """ Class to manage additional information about jobs and outputs of a project. 

    Despite the project structure is compatible with Relion, we need to handle additional information
    that is not part of the Relion pipeline.star file. We will store output's type and info, together
    with extended job information, such as some status that are not supported by Relion. 

    The simplest implementation will use a .emhub/project.json file to store the additional information,
    but later we might want to use a database (e.g. Redis) to store the information.
    """
    STATUS_LAUNCHED = 'Launched'
    STATUS_RUNNING = 'Running'
    STATUS_SUCCEEDED = 'Succeeded'
    STATUS_FAILED = 'Failed'
    STATUS_ABORTED = 'Aborted'
    STATUS_SAVED = 'Saved'
    STATUS_SCHEDULED = 'Scheduled'

    JOB_STATUS_FILES = {
        'RELION_JOB_RUNNING': STATUS_RUNNING,
        'RELION_JOB_EXIT_SUCCESS': STATUS_SUCCEEDED,
        'RELION_JOB_EXIT_FAILURE': STATUS_FAILED,
        'RELION_JOB_EXIT_ABORTED': STATUS_ABORTED
    }

    # Job files that invalidate the cached job info (see _getJobInfo)
    JOB_INFO_FILES = ('job.star', 'RELION_OUTPUT_NODES.star', 'info.json',
                      *JOB_STATUS_FILES.keys())
    # Job files checked on every update (also for the job status)
    JOB_FILES = (*JOB_INFO_FILES, 'schedule.id')

    JOB_STATUS_ACTIVE = [STATUS_LAUNCHED, STATUS_RUNNING, STATUS_SCHEDULED]

    JOB_STATUS_TERMINAL = [STATUS_SUCCEEDED, STATUS_FAILED, STATUS_ABORTED]

    # Emwrap-specific statuses Relion stores as Scheduled in default_pipeline.star
    JOB_STATUS_EMWRAP = [STATUS_SAVED, STATUS_LAUNCHED]

    # Version of the cached output info (stored with each output in
    # project.json): increase it when the computed info changes, and list
    # the outputs whose info changed in OUTPUT_INFO_CHANGED, so their info
    # cached by previous versions is computed again (see _loadOutputs).
    # Computing all outputs again is slow for large projects.
    OUTPUT_INFO_VERSION = 4
    OUTPUT_INFO_CHANGED = {
        # Version 2: Relion optimiser files are Classes{dim}D (were all Classes2D)
        2: re.compile(r'_optimiser\.star$'),
        # Version 3: tilt series and tomograms without rows (were errors),
        # PDF files are PdfFile (were File)
        3: re.compile(r'(_series[^/]*|tomograms)\.star$|\.pdf$', re.IGNORECASE),
        # Version 4: TomoParticles/TomoCoordinates with the pixel size, tilt
        # series with the pixel size, number of tilts and dimensions
        4: re.compile(r'optimisation_set\.star$|_series[^/]*\.star$'),
    }

    # Relion iterative jobs whose outputs are resolved from the files of the
    # last completed iteration, instead of the nodes registered in the pipeline,
    # which might be placeholders never written (e.g. run_optimisation_set.star).
    # Resolved on every update while running, and from the cache once finished.
    RELION_ITER_JOBTYPES = ('relion.class3d', 'relion.class3d.tomo',
                            'relion.refine3d', 'relion.refine3d.tomo',
                            'relion.initialmodel', 'relion.initialmodel.tomo')
    # Version of the outputs cached for these jobs, cached outputs of other
    # versions are resolved again from the files (see _getJobInfo)
    # Version 2: Refine3D and InitialModel jobs (were the pipeline nodes)
    # Version 3: Refine3D jobs list the volume first, without the optimiser
    # (Classes3D), the unfiltered half map and, in tomography, the data STAR
    # file (Particles)
    RELION_ITER_OUTPUTS_VERSION = 3

    # Version of the inputs detected from the job params (cached with each
    # job info), the info of jobs cached by other versions is computed again
    # Version 2: references nested in table and multi-pointer params (e.g.
    # the 'sources' of Warp M create population, a list of dicts)
    # Version 3: unwritten outputs of finished Relion jobs are ignored (see
    # _isUnwrittenOutputsJob), the cached outputs of the jobs are updated
    JOB_INPUTS_VERSION = 3

    # Files of an iteration that are outputs, in the order they are listed.
    # Refine3D iterations only have half maps (half1 is listed, as Relion does)
    RELION_ITER_OUTPUTS = ('initial_model', 'optimiser.star',
                           'optimisation_set.star', 'data.star', 'class', 'half1')
    # Refine3D: one refined volume (no classes), listed first. The optimiser
    # is not an output, and the data STAR file neither when it is linked
    # by the optimisation set (tomography), which already has the particles
    REFINE3D_JOBTYPES = ('relion.refine3d', 'relion.refine3d.tomo')
    REFINE3D_OUTPUTS = ('class', 'half1', 'optimisation_set.star', 'data.star')
    RELION_ITER_FILE = re.compile(
        r'^run(?:_ct\d+)?_it(\d+)_(optimiser\.star|optimisation_set\.star'
        r'|data\.star|class\d+\.mrc|half1_class\d+\.mrc)$')
    # Final files written after the last iteration: Refine3D results (from
    # the converged iteration, they replace the iteration files once the final
    # optimiser is written) and the InitialModel map (with the iteration files)
    RELION_FINAL_FILE = re.compile(
        r'^(?:run(?:_ct\d+)?_(optimiser\.star|optimisation_set\.star|data\.star'
        r'|class\d+\.mrc|half1_class\d+_unfil\.mrc)|(initial_model\.mrc))$')

    # Check terminal RELION markers before RUNNING; stale RUNNING must not
    # mask EXIT_* files left by a finished or aborted worker process.
    JOB_STATUS_FILE_ORDER = (
        'RELION_JOB_EXIT_SUCCESS',
        'RELION_JOB_EXIT_FAILURE',
        'RELION_JOB_EXIT_ABORTED',
        'RELION_JOB_RUNNING',
    )

    def __init__(self, project):
        FolderManager.__init__(self, project.path)
        self._project = project
        self._project_json_path = self.join(PROJECT_JSON)
        self._labels = ProjectLabels(self.join(LABELS_JSON))
        self._jobParamsCache = {}  # {job_id: (job.star mtime, params)}
        self._computedJobs = set()  # Jobs with info computed in the last update
        self._forcedJobs = set()  # Jobs with info to compute in the next update
        self._outputsComputed = False  # Output info computed in the last update
        self._jobFilesCache = {}  # {job_id: {filename: mtime}}
        self._jobFilesChanged = False  # Job files to be saved in project.json
        self._jobFilesFresh = False
        self._annotatedJobsCache = None  # See _annotatedJobs
        self._wf = project.get_workflow()  # FIXME: It might be the other way around, i.e. the project has the workflow and the data manager has the project

        self._data = {'jobs': {}, 'outputs': {}}

        if os.path.exists(self._project_json_path):
            try:
                with open(self._project_json_path, 'r') as f:
                    self._data = json.load(f)
            except Exception as e:
                self._debug(f"Error loading project data from {Color.bold(self._project_json_path)}: {e}")

        self._jobs = self._data.get('jobs', {})
        self._outputs = self._loadOutputs()
        self._jobFiles = self._data.setdefault('job_files', {})
        self._loadImports()
        self.restoreJobStatuses()
        self.restoreOutputInfo()

    def reload(self):
        """Reload project.json from disk and re-sync workflow job statuses."""
        self._annotatedJobsCache = None
        self._wf = self._project.get_workflow()
        self._data = {'jobs': {}, 'outputs': {}}

        if os.path.exists(self._project_json_path):
            try:
                with open(self._project_json_path, 'r') as f:
                    self._data = json.load(f)
            except Exception as e:
                self._debug(
                    f"Error loading project data from {Color.bold(self._project_json_path)}: {e}")

        self._jobs = self._data.get('jobs', {})
        self._outputs = self._loadOutputs()
        self._jobFiles = self._data.setdefault('job_files', {})
        self._loadImports()
        self.restoreJobStatuses()
        self.restoreOutputInfo()

    def _loadImports(self):
        """ Load the imported jobs ({job_id: import record}), read-only
        links to the job folders of another project (see project_links). """
        self._links = ProjectLinks(self.path)
        try:
            self._imported = self._links.importedJobs()
        except Exception as e:
            self._project.log(f"ERROR loading imported jobs: {e}")
            self._imported = {}

    @property
    def links(self):
        """ ProjectLinks instance (.emhub/imports.json, exports.json). """
        return self._links

    @property
    def importedJobs(self):
        """ {job_id: import record} of the jobs imported from other
        projects. Their info and status are not updated from the files,
        the jobs can not change while they are imported. """
        return self._imported

    def isImportedJob(self, job_id):
        return workflow_refs.normalize_id(job_id) in self._imported

    def getJobsData(self, job_ids):
        """ Return the project.json data ({'jobs', 'job_files', 'outputs'})
        of the given jobs and their outputs, e.g. for a project with
        links to these jobs (see ProjectManager.exportJobs). """
        job_ids = set(job_ids)

        def _job_of(output_id):
            return next((j for j in job_ids
                         if output_id == j or output_id.startswith(f'{j}/')),
                        None)

        return {
            'jobs': {j: v for j, v in self._jobs.items() if j in job_ids},
            'job_files': {j: v for j, v in self._jobFiles.items()
                          if j in job_ids},
            'outputs': {o: v for o, v in self._outputs.items() if _job_of(o)},
        }

    def _loadOutputs(self):
        """ Return the cached outputs info, without the info of the outputs
        that changed (OUTPUT_INFO_CHANGED) cached by previous versions
        (OUTPUT_INFO_VERSION), to be computed again. """
        outputs = self._data.setdefault('outputs', {})

        def _changed(output_id, info):
            cached_version = info.get('version', 1)
            return any(cached_version < version and regex.search(output_id)
                       for version, regex in self.OUTPUT_INFO_CHANGED.items())

        for output_id in [k for k, v in outputs.items() if _changed(k, v)]:
            del outputs[output_id]
        return outputs

    def _jobFilesMtimes(self, job_id):
        """ Return {filename: mtime} of the existing job files (JOB_FILES),
        and the job folder ('.'), missing if the folder does not exist.
        Each file is checked once (stat is slow on network file systems) and
        the result kept until the next update (see _clearJobFilesCache).
        The files are also stored in project.json ('job_files') and only
        checked again if the job folder or job.star changed: the other files
        are always created, removed or renamed (e.g. info.json), changing
        the folder mtime. """
        mtimes = self._jobFilesCache.get(job_id)
        if mtimes is None and job_id in self._imported:
            # Imported jobs do not change: the files checked when imported,
            # and kept if the link can not be resolved now (e.g. source not
            # mounted), the job is not removed from the project
            path = self.join(job_id)
            if stored := self._jobFiles.get(job_id):
                mtimes = stored
            elif os.path.lexists(path) and not os.path.exists(path):
                mtimes = {'.': 0}
            if mtimes is not None:
                self._jobFilesCache[job_id] = mtimes
                return mtimes
        if mtimes is None:
            def _mtime(*paths):
                try:
                    return os.stat(self.join(*paths)).st_mtime
                except OSError:
                    return None

            dir_mtime = _mtime(job_id)
            stored = self._jobFiles.get(job_id)
            if dir_mtime is None:
                mtimes = {}
            elif (stored and stored.get('.') == dir_mtime
                    and stored.get('job.star') == _mtime(job_id, 'job.star')):
                mtimes = stored
            else:
                mtimes = {'.': dir_mtime}
                for fn in self.JOB_FILES:
                    if (t := _mtime(job_id, fn)) is not None:
                        mtimes[fn] = t
                self._jobFiles[job_id] = mtimes
                self._jobFilesChanged = True
            self._jobFilesCache[job_id] = mtimes
        return mtimes

    def _clearJobFilesCache(self, job_id=None):
        if job_id is None:
            self._jobFilesCache = {}
        else:
            self._jobFilesCache.pop(job_id, None)

    def _isScheduledJob(self, job_id):
        return 'schedule.id' in self._jobFilesMtimes(job_id)

    def _statusFromRelionFiles(self, job_id):
        mtimes = self._jobFilesMtimes(job_id)
        for statusFile in self.JOB_STATUS_FILE_ORDER:
            if statusFile in mtimes:
                return self.JOB_STATUS_FILES[statusFile]
        return None

    def _resolveJobStatus(self, job):
        """ Resolve canonical status: project.json intent > RELION files > pipeline.star."""
        cached_status = self._jobs.get(job.id, {}).get('status')
        if job.id in self._imported:
            # Only succeeded jobs are imported, they can not change here
            return cached_status or self.STATUS_SUCCEEDED

        if self._isScheduledJob(job.id):
            return self.STATUS_SCHEDULED

        relion_status = self._statusFromRelionFiles(job.id)
        pipeline_status = job['status']

        # Saved in project.json overrides stale terminal RELION markers after re-save
        if cached_status == self.STATUS_SAVED:
            if relion_status == self.STATUS_RUNNING:
                return relion_status
            return cached_status

        # Actual completion markers on disk always win over cached active status
        if relion_status in self.JOB_STATUS_TERMINAL:
            return relion_status

        # User-set terminal status beats a stale RELION_JOB_RUNNING left behind
        # when a worker exited without updating its marker files.
        if cached_status in self.JOB_STATUS_TERMINAL:
            if relion_status == self.STATUS_RUNNING or relion_status is None:
                return cached_status

        if relion_status:
            return relion_status

        # Relion pipeline stores Saved/Launched as Scheduled; recover emwrap status.
        if pipeline_status == self.STATUS_SCHEDULED:
            if cached_status in self.JOB_STATUS_EMWRAP:
                return cached_status
            if self.exists(job.id, 'job.star'):
                return self.STATUS_SAVED

        return pipeline_status

    def _clearJobStatusFiles(self, job_id):
        self._clearJobFilesCache(job_id)
        for statusFile in self.JOB_STATUS_FILES:
            path = self.join(job_id, statusFile)
            if os.path.exists(path):
                os.remove(path)

    def _signalJobAbort(self, job_id):
        """Ask a running worker to abort using Relion's marker convention."""
        job_dir = self.join(job_id)
        if os.path.isdir(job_dir):
            with open(os.path.join(job_dir, 'RELION_JOB_ABORT_NOW'), 'w'):
                pass

    def _writeJobRelionStatus(self, job_id, suffix):
        """Replace RELION job status markers with a single terminal marker."""
        self._clearJobFilesCache(job_id)
        job_dir = self.join(job_id)
        if os.path.isdir(job_dir):
            ProcessingPipeline.output_file(suffix, job_dir)

    def _removeJobOutput(self, job, output_id):
        """Remove one output from the workflow graph and project.json cache."""
        job.removeOutput(output_id)
        if output_id in self._outputs:
            del self._outputs[output_id]

    def removeJobFromWorkflow(self, job):
        """Remove a job from the workflow graph and project.json cache."""
        job_id = job.id
        output_ids = set(job._outputs.keys())
        job_prefix = f'{job_id}/'

        for other in self._wf.jobs():
            if other.id == job_id:
                continue
            for input_id in list(other._inputs.keys()):
                if input_id in output_ids or input_id.startswith(job_prefix):
                    data = other._inputs.pop(input_id)
                    if other in data.childs:
                        data.childs.remove(other)

        self._wf.deleteJob(job)

        if job_id in self._jobs:
            del self._jobs[job_id]
        self._jobFiles.pop(job_id, None)

        for output_id in list(self._outputs.keys()):
            if output_id == job_id or output_id.startswith(job_prefix):
                del self._outputs[output_id]

        self._labels.removeJobs([job_id])

        return True

    def removeMissingJobs(self):
        """Remove pipeline jobs whose on-disk folder no longer exists."""
        removed = []
        for job in list(self._wf.jobs()):
            if '.' not in self._jobFilesMtimes(job.id):
                self._project.log(
                    f"Removing job {job.id} from pipeline (missing folder)")
                self.removeJobFromWorkflow(job)
                removed.append(job.id)
        return removed

    def clearJobOutputs(self, job_id):
        """Clear workflow outputs and project.json output cache for a job."""
        job = self._wf.getJob(job_id, None)
        if job:
            for output_id in list(job._outputs.keys()):
                self._removeJobOutput(job, output_id)

        if job_id in self._jobs:
            info = dict(self._jobs[job_id])
            info['outputs'] = []
            self._set_info(self._jobs, job_id, info)

    def invalidateJobOutputs(self, job_id):
        """Reset output metadata for a re-saved job without removing graph nodes."""
        job = self._wf.getJob(job_id, None)
        if not job:
            return

        output_ids = self._collectJobOutputIds(job_id, job=job)
        for output_id in output_ids:
            if not job.hasOutput(output_id):
                job.registerOutput(output_id, datatype="File")
            if output_id in self._outputs:
                self._set_info(self._outputs, output_id,
                               self._pendingOutputInfo(output_id))

        if job_id in self._jobs:
            info = dict(self._jobs[job_id])
            info['outputs'] = output_ids
            self._set_info(self._jobs, job_id, info)

    def resetJobForSave(self, job_id):
        """Reset a re-saved job: drop stale RELION markers and output metadata."""
        self._clearJobStatusFiles(job_id)
        output_nodes = self.join(job_id, 'RELION_OUTPUT_NODES.star')
        if os.path.exists(output_nodes):
            os.remove(output_nodes)
        self.invalidateJobOutputs(job_id)

    def setJobStatus(self, job_id, status):
        """ Persist status in project.json and the in-memory workflow."""
        job = self._wf.getJob(job_id, None)
        if job:
            job['status'] = status
        info = dict(self._jobs.get(job_id, {}))
        info['status'] = status
        self._set_info(self._jobs, job_id, info)

    def restoreJobStatuses(self):
        """ Apply statuses from project.json after loading the Relion pipeline."""
        # The job files checked here are reused by the next update
        self._clearJobFilesCache()
        self._jobFilesFresh = True
        for job in self._wf.jobs():
            job['status'] = self._resolveJobStatus(job)

    def restoreOutputInfo(self):
        """ Apply the cached output datatypes and info (project.json) after
        loading the Relion pipeline. The pipeline only stores the Relion
        node type labels (e.g. 'DensityMap.mrc.relion.refine3d'), so without
        this a workflow reloaded from disk without updating it (e.g. in the
        project write transactions) shows those instead of our datatypes.
        Only the cache is used here (no files are read), the next update
        computes the info that is missing or stale. """
        for job in self._wf.jobs():
            for data in job.outputs:
                if cached := self._outputs.get(data.id):
                    data['datatype'] = cached.get('type', data.get('datatype'))
                    data['info'] = cached.get('info', '')

    def _debug(self, message, **kwargs):
        self._project._print(f">>> ProjectData:: {message}", level=2)

    def _outputParentJob(self, output_id):
        if self._wf.hasData(output_id):
            return self._wf.getData(output_id).parent
        return None

    def _pendingOutputInfo(self, output_id):
        datatype = 'File'
        if self._wf.hasData(output_id):
            datatype = self._wf.getData(output_id).get('datatype', datatype)
        return {'type': datatype, 'info': 'Pending'}

    @staticmethod
    def _sameInfo(cached, info):
        """ True if the cached info has the same values as info (ignoring
        the keys added when storing it, e.g. 'ts'). """
        return bool(cached) and all(cached.get(k) == v for k, v in info.items())

    def _isPendingOutput(self, output_id):
        job = self._outputParentJob(output_id)
        filepath = self.join(output_id)
        return (job is not None and self.isActiveJob(job)
                and not os.path.exists(filepath))

    def _outputTarget(self, output_id, filepath):
        return output_id or self._projectPath(filepath)

    def _fileNoInfo(self, output_id, filepath, reason='No-info', datatype='File'):
        target = self._outputTarget(output_id, filepath)
        return {'type': datatype, 'info': f'{reason}: {target}'}

    def _relionOutputNodes(self, job_id):
        """Return {node name: node type label} from the job's RELION_OUTPUT_NODES.star. """
        nodes_star = self.join(job_id, 'RELION_OUTPUT_NODES.star')
        if not os.path.exists(nodes_star):
            return {}
        table = StarFile.getTableFromFile('pipeline_nodes', nodes_star)
        return {row.rlnPipeLineNodeName: getattr(row, 'rlnPipeLineNodeTypeLabel', '')
                for row in table} if table else {}

    def _jobRelPath(self, path, job_id):
        """Return the part of a path that follows the job folder, or None.

        Node names can be absolute paths from a different mount point, so they
        are matched by what follows the job folder instead of by computing a
        path relative to the project root.
        """
        _, sep, rest = Path.rmslash(str(path)).partition(f'{Path.rmslash(job_id)}/')
        return rest if sep else None

    def _outputId(self, path, job_id):
        """Normalize an output node name into a project-relative output id. """
        if rest := self._jobRelPath(path, job_id):
            return f'{Path.rmslash(job_id)}/{rest}'
        return path

    # Relion keywords of node type labels that are one of our datatypes
    NODE_TYPE_DATATYPES = {'mask3d': 'VolumeMask'}
    # Jobs whose outputs were cached as Volume before masks were VolumeMask
    MASK_JOBTYPES = ('emw-relion-mask_create', 'emw-pytom-create_template')

    def _outputTypeFromRelionNodes(self, output_id):
        """Return the output type declared in RELION_OUTPUT_NODES.star, if any.

        The type is the last part of the node type label, e.g. the label
        'TomogramGroupMetadata.star.relion.tomo.MissAlignmentModelDir'
        gives the 'MissAlignmentModelDir' type, and 'mask3d' (a 3D mask)
        gives 'VolumeMask' (see NODE_TYPE_DATATYPES). Jobs without that file
        (e.g. older runs) use the node type of the output in the pipeline.
        """
        if (job := self._outputParentJob(output_id)) is None:
            return None

        if (target := self._jobRelPath(output_id, job.id)) is None:
            return None

        label = None
        for name, type_label in self._relionOutputNodes(job.id).items():
            if self._jobRelPath(name, job.id) == target and type_label:
                label = type_label
                break
        else:
            label = self._wf.getData(output_id).get('nodetype')
        if not label:
            return None
        datatype = label.split('.')[-1]
        return self.NODE_TYPE_DATATYPES.get(datatype, datatype)

    # Relion node types (last part) of tilt series tables without rows
    EMPTY_TS_DATATYPES = {
        'aligntiltseries': 'TiltSeriesAligned',
        'TiltSeriesAligned': 'TiltSeriesAligned',
        'frameseries': 'TiltSeriesMovies',
        'TiltSeriesMovies': 'TiltSeriesMovies',
    }

    def _emptyTsDatatype(self, output_id):
        """ Datatype of a tilt series STAR file without rows, from the node
        type declared by its job (e.g. 'aligntiltseries' for the aligned
        ones), 'TiltSeries' if it does not tell. """
        nodeType = self._outputTypeFromRelionNodes(output_id) or ''
        return self.EMPTY_TS_DATATYPES.get(nodeType, 'TiltSeries')

    def _isPlaceholderOutputInfo(self, info):
        """Return True for generic cached output info that should be recomputed."""
        text = str(info.get('info', '')) if info else ''
        return text.startswith(('No-info:', 'Missing:', 'Error:'))

    def _outputInfoFilesForId(self, output_id):
        """Return output path and any job metadata files that invalidate its cache."""
        files = [self.join(output_id)]
        if job := self._outputParentJob(output_id):
            nodes_star = self.join(job.id, 'RELION_OUTPUT_NODES.star')
            if os.path.exists(nodes_star):
                files.append(nodes_star)
        return self._outputInfoFiles(*files)

    def _computeOutputTypeInfo(self, output_id, outputFiles):
        filepath = self.join(output_id)
        self._debug(f"{Color.warn('OUTPUT')}: {Color.red('Computing')} info for {Color.bold(filepath)}")

        if not os.path.exists(filepath):
            if self._isPendingOutput(output_id):
                return self._pendingOutputInfo(output_id)
            return self._fileNoInfo(output_id, filepath, reason='Missing')

        info = 'No-info'

        if filepath.endswith('.star'):            
            try:
                if filepath.endswith('tilt_analysis.star'):
                    global_table = StarFile.getTableFromFile('global', filepath)
                    return {
                        'type': 'TiltSeriesAnalysis',
                        'info': f'{len(global_table)} items'
                    }
                elif '_series' in filepath:
                    
                        datatype = 'TiltSeriesMovies'
                        global_table = StarFile.getTableFromFile('global', filepath)
                        if not global_table or global_table[0] is None:
                            # e.g. all tilt series failed, the type comes
                            # from the job's node type (columns are unknown)
                            return {
                                'type': self._emptyTsDatatype(output_id),
                                'info': '0 items'
                            }
                        first = global_table[0]
                        ts_table = StarFile.getTableFromFile(first.rlnTomoName, self.join(first.rlnTomoTiltSeriesStarFile))

                        # Validate that have tilt columns
                        if not ts_table.hasAllColumns(RelionStar.TOMO_FRAME_SERIES_COLUMNS):
                            raise ValueError(f"Tilt series {filepath} does not have the required columns:  "
                                            f"{RelionStar.TOMO_FRAME_SERIES_COLUMNS}")

                        imageCol = 'rlnMicrographMovieName'
                        if ts_table.hasColumn('rlnMicrographName'):
                            datatype = 'TiltSeries'
                            imageCol = 'rlnMicrographName'

                        if ts_table.hasAllColumns(RelionStar.TOMO_ALIGNMENT_COLUMNS):
                            datatype = 'TiltSeriesAligned'
                        return {
                            'type': datatype,
                            'info': self._tsInfo(global_table, ts_table, imageCol)
                    }
                    
                elif filepath.endswith('tomograms.star'):
                    global_table = StarFile.getTableFromFile('global', filepath)
                    if not global_table or global_table[0] is None:
                        return {'type': 'Tomograms', 'info': '0 items'}
                    first = global_table[0]
                    datatype = 'Tomograms'
                    n = len(global_table)
                    ps = RelionStar.getTomoPixelSize(first)
                    binning = RelionStar.getTomoBinning(first)
                    return {
                        'type': datatype,
                        'info': f'{n} items, {ps:0.1f} Å/px, bin: {binning:0.1f}'
                    }
                elif filepath.endswith('optimisation_set.star'):
                    if not RelionStar.isTomoOptimisationSet(filepath):
                        raise Exception(
                            f"{filepath} is not a compliant tomography "
                            "optimisation_set STAR file."
                        )
                    t = RelionStar.readTomoOptimisationSet(filepath)

                    cols = {
                        'rlnTomoParticlesFile': 'particles',
                        'rlnTomoTomogramsFile': 'global'
                    }
                    info = {}
                    for col, tableName in cols.items():
                        linked_path = getattr(t[0], col)
                        star_path = self.join(linked_path)
                        with StarFile(star_path, 'r') as sf:
                            info[col] = {
                                'size': sf.getTableSize(tableName),
                                'table': sf.getTableInfo(tableName),
                            }
                            if tableName == 'particles':
                                info[col]['ps'] = self._spaPixelSize(sf, tableName)

                    ptsInfo = info['rlnTomoParticlesFile']
                    datatype = 'TomoParticles' if ptsInfo['table'].hasColumn('rlnTomoParticleName') else 'TomoCoordinates'
                    text = f'{ptsInfo["size"]} items'
                    if ptsInfo['ps']:
                        text += f', {ptsInfo["ps"]:0.3f} Å/px'
                    text += f', Tomograms: {info["rlnTomoTomogramsFile"]["size"]}'
                    return {'type': datatype, 'info': text}
                elif spaInfo := self._spaStarInfo(output_id, filepath):
                    return spaInfo
            except Exception as e:
                self._debug(
                    f"Error computing {Color.warn('OUTPUT')} info for "
                    f"{Color.bold(filepath)}: {e}")
                if self._isPendingOutput(output_id):
                    return self._pendingOutputInfo(output_id)
                info = f'Error: {str(e)}'

        elif filepath.lower().endswith('.pdf'):
            return {'type': 'PdfFile', 'info': self._pdfInfo(filepath)}

        elif filepath.endswith('.population'):
            try:
                wp = WarpPopulation(filepath)
                parts = []
                if wp.Sources:
                    parts.append('sources: ' + ', '.join(s['name'] for s in wp.Sources))
                if wp.Species:
                    parts.append('species: ' + ', '.join(s['name'] for s in wp.Species))
                summary = '; '.join(parts) if parts else wp.Name

                return {
                    'type': 'WarpPopulation',
                    'info': summary,
                }
            except Exception as e:
                self._debug(
                    f"Error computing {Color.warn('OUTPUT')} info for "
                    f"{Color.bold(filepath)}: {e}")
                if self._isPendingOutput(output_id):
                    return self._pendingOutputInfo(output_id)
                info = f'Error: {str(e)}'

        elif filepath.endswith('.mrc') or filepath.endswith('.mrcs'):
            try:
                meta = Image.get_metadata(filepath)
                if meta:
                    # A datatype declared by the job (e.g. VolumeMask) first
                    datatype = self._outputTypeFromRelionNodes(output_id) or ''
                    if not datatype[:1].isupper():
                        datatype = meta.get('dataType', 'File')
                    return {
                        'type': datatype,
                        'info': meta['info'],
                    }
            except Exception as e:
                self._debug(
                    f"Error computing {Color.warn('OUTPUT')} info for "
                    f"{Color.bold(filepath)}: {e}")
                if self._isPendingOutput(output_id):
                    return self._pendingOutputInfo(output_id)
                info = f'Error: {str(e)}'

        if info == 'No-info':
            # Only emwrap datatypes (capitalized), not Relion keywords (e.g. class3d)
            datatype = self._outputTypeFromRelionNodes(output_id) or ''
            if not datatype[:1].isupper():
                datatype = 'File'
            return self._fileNoInfo(output_id, filepath, datatype=datatype)

        return {
            'type': 'File',
            'info': info
        }

    def _tsInfo(self, global_table, ts_table, imageCol):
        """ Info of a tilt series STAR file: number of tilt series, pixel
        size, tilts and image dimensions (x x y) of the first one, read from
        the header of its first image (the image data is not read). """
        first = global_table[0]
        info = f'{len(global_table)} items'
        for label in ('rlnTomoTiltSeriesPixelSize', 'rlnMicrographOriginalPixelSize'):
            if global_table.hasColumn(label):
                info += f', {float(getattr(first, label)):0.3f} Å/px'
                break
        info += f', {len(ts_table)} tilts'
        try:
            if dims := self._imageDims(self.join(getattr(ts_table[0], imageCol))):
                info += f', {dims[0]} x {dims[1]}'
        except Exception as e:
            self._debug(f"Error reading tilt image dimensions: {e}")
        return info

    @staticmethod
    def _imageDims(imagePath):
        """ (x, y) of an MRC or TIFF/EER image from its header, or None. """
        lower = imagePath.lower()
        if not os.path.exists(imagePath):
            return None
        if lower.endswith(('.mrc', '.mrcs', '.st')):
            import mrcfile
            with mrcfile.open(imagePath, header_only=True, permissive=True) as mrc:
                return int(mrc.header.nx), int(mrc.header.ny)
        if lower.endswith(('.tif', '.tiff', '.eer')):
            import tifffile
            with tifffile.TiffFile(imagePath) as tif:
                y, x = tif.pages[0].shape[:2]
                return x, y
        return None

    # Number of pages of the page tree root (/Type /Pages ... /Count N)
    _PDF_PAGE_COUNT = re.compile(rb'/Type\s*/Pages\b[^>]*?/Count\s+(\d+)'
                                 rb'|/Count\s+(\d+)[^>]*?/Type\s*/Pages\b')
    _PDF_MAX_SCAN = 32 * 1024 * 1024

    @classmethod
    def _pdfInfo(cls, filepath):
        """ Size and, if found without a PDF library, number of pages of a
        PDF file (in compressed object streams it is not found). """
        size = os.path.getsize(filepath)
        info = Pretty.size(size)
        if size <= cls._PDF_MAX_SCAN:
            with open(filepath, 'rb') as f:
                counts = [int(a or b) for a, b in cls._PDF_PAGE_COUNT.findall(f.read())]
            if counts:
                # The root of the page tree has the total
                info = f'{max(counts)} pages, {info}'
        return info

    # SPA STAR files: table with the items -> datatype
    SPA_TABLES = {
        'movies': 'Movies',
        'micrographs': 'Micrographs',
        'particles': 'Particles'
    }

    @staticmethod
    def _spaPixelSize(sf, tableName):
        """ Current pixel size of the items from the optics table, i.e. the
        particles' one for particles and the (binned) micrographs' one for
        micrographs and movies. """
        if 'optics' not in sf.getTableNames():
            return None
        optics = sf.getTable('optics')
        labels = ['rlnMicrographPixelSize', 'rlnMicrographOriginalPixelSize']
        if tableName == 'particles':
            # Tomography particles: the subtomograms' one, else (e.g.
            # picked coordinates) the one of the tilt series
            labels = ['rlnImagePixelSize', 'rlnTomoTiltSeriesPixelSize'] + labels
        for label in labels:
            if optics.hasColumn(label):
                return float(getattr(optics[0], label))
        return None

    def _spaStarInfo(self, output_id, filepath):
        """ Return output info of SPA STAR files (Movies, Micrographs,
        Particles, Classes2D from Relion optimiser files and MultiClasses2D),
        with the number of items and the current pixel size, or None. Also
        the references of a multi-reference 3D classification (Volumes).
        The datatype declared in RELION_OUTPUT_NODES.star is used if it is
        an emwrap datatype (capitalized, e.g. 'Particles'), not a lowercase
        Relion keyword (e.g. 'relion' in 'ParticleGroupMetadata.star.relion'). """
        if filepath.endswith('_optimiser.star'):
            return self._classesInfo(filepath)

        nodeType = self._outputTypeFromRelionNodes(output_id) or ''

        with StarFile(filepath) as sf:
            tables = sf.getTableNames()
            if 'classes2d' in tables:
                return self._multiClasses2dInfo(sf)
            # Volumes, or Volume (emw-align-volumes jobs before Volumes)
            if 'references' in tables and nodeType in ('Volumes', 'Volume'):
                return self._referencesInfo(sf, filepath)
            for tableName, datatype in self.SPA_TABLES.items():
                if tableName in tables:
                    n = sf.getTableSize(tableName)
                    ps = self._spaPixelSize(sf, tableName)
                    info = f'{n} items'
                    if ps:
                        info += f', {ps:0.3f} Å/px'
                    if (tableName == 'micrographs'
                            and sf.getTableInfo(tableName).hasColumn('rlnDefocusU')):
                        info += ', CTF'
                    if nodeType[:1].isupper():
                        datatype = nodeType
                    return {'type': datatype, 'info': info}
        return None

    def _referencesInfo(self, sf, filepath):
        """ Info of a list of references of a multi-reference 3D
        classification (data_references, rlnReferenceImage, as written by
        emw-align-volumes): Volumes, they go to the 'Reference map' of the
        3D classification. Box and pixel size of the first reference. """
        table = sf.getTable('references')
        info = f'{len(table)} references'
        if len(table):
            try:
                meta = Image.get_metadata(self.join(table[0].rlnReferenceImage))
                info += f", {meta['info']}" if meta else ''
            except Exception as e:
                self._debug(f"Error reading the first reference of {filepath}: {e}")
        return {'type': 'Volumes', 'info': info}

    def _classesInfo(self, optimiserStar):
        """ Info of 2D/3D classes from a Relion optimiser STAR file, with the
        model and data STAR files of the same iteration (in the same folder). """
        modelStar = optimiserStar.replace('_optimiser.star', '_model.star')
        dataStar = optimiserStar.replace('_optimiser.star', '_data.star')
        # Refine3D iterations only have the models of the half sets
        halfStars = []
        if not os.path.exists(modelStar):
            halfStars = [optimiserStar.replace('_optimiser.star', f'_half{i}_model.star')
                         for i in (1, 2)]
            modelStar = halfStars[0]

        with StarFile(modelStar) as sf:
            n = sf.getTableSize('model_classes')
            general = sf.getTable('model_general')[0]
            ps = float(general.rlnPixelSize)
            dim = int(getattr(general, 'rlnReferenceDimensionality', 2))
            particles = self._modelParticles(sf)
        # Auto-refine models only have the particles of a half set: the two
        # half models of an iteration are added, the final model is not used
        if particles is not None and self._isAutoRefine(optimiserStar):
            half2 = None
            if halfStars:
                with StarFile(halfStars[1]) as sf:
                    half2 = self._modelParticles(sf)
            particles = particles + half2 if half2 is not None else None
        info = f'{n} classes'
        # The data STAR file is big (slow to read on network file systems),
        # only counted if the model does not have the particles per group
        if particles is None and os.path.exists(dataStar):
            with StarFile(dataStar) as sf:
                particles = sf.getTableSize('particles')
        if particles is not None:
            info += f', {particles} particles'
        return {'type': f'Classes{dim}D', 'info': f'{info}, {ps:0.3f} Å/px'}

    @staticmethod
    def _isAutoRefine(optimiserStar):
        """ True if the Relion optimiser STAR file is from an auto-refine
        (Refine3D), whose models are computed from the two half sets. """
        with StarFile(optimiserStar) as sf:
            general = sf.getTable('optimiser_general', guessType=False)
            return (general.hasColumn('rlnDoAutoRefine')
                    and general[0].rlnDoAutoRefine.strip() == '1')

    @staticmethod
    def _modelParticles(sf):
        """ Number of particles of a Relion model STAR file, from its groups
        table (rlnGroupNrParticles), or None if not available. """
        groups = sf.getTable('model_groups') if 'model_groups' in sf else None
        if not groups or not groups.hasColumn('rlnGroupNrParticles'):
            return None
        return sum(int(row.rlnGroupNrParticles) for row in groups) or None

    @staticmethod
    def _multiClasses2dInfo(sf):
        """ Info of a MultiClasses2D STAR file: a 'classes2d' table with one
        row per set of 2D classes (e.g. 2D classification batches). """
        table = sf.getTable('classes2d')
        classes = sum(int(row.classesCount) for row in table)
        particles = sum(int(row.particlesCount) for row in table)
        info = f'{len(table)} batches, {classes} classes, {particles} particles'
        if len(table):
            info += f', {float(table[0].pixelSize):0.3f} Å/px'
        return {'type': 'MultiClasses2D', 'info': info}

    def _collectJobOutputIds(self, job_id, job=None):
        """Gather output node ids from the workflow graph, RELION star, and cache."""
        job = job or self._wf.getJob(job_id)
        outputs = []

        def _add(*paths):
            """ Add outputs, normalized and without duplicates. """
            for path in paths:
                output_id = self._outputId(path, job_id)
                if output_id not in outputs:
                    outputs.append(output_id)

        if self._isRelionIterJob(job):
            # Only the files written so far. The nodes registered by Relion
            # (e.g. run_it025_*, run_optimisation_set.star) are ignored, since
            # some might not be written and the others are not written until
            # the last iteration
            _add(*self._relionIterOutputs(job_id, job))
        else:
            _add(*(o.id for o in job.outputs))
            _add(*self._relionOutputNodes(job_id))
            _add(*self._jobs.get(job_id, {}).get('outputs', []))

        # Infer expected outputs from downstream job parameter references.
        job_prefix = f'{job_id}/'
        referenced = set()
        for other in self._wf.jobs():
            if other.id == job_id:
                continue
            for value in self._jobParams(other.id).values():
                if not isinstance(value, str):
                    continue
                rel_value = self._outputId(value, job_id)
                if rel_value.startswith(job_prefix):
                    referenced.add(rel_value)
                    _add(rel_value)

        if self._isUnwrittenOutputsJob(job):
            outputs = [o for o in outputs
                       if o in referenced or os.path.exists(self.join(o))]

        return outputs

    def _isUnwrittenOutputsJob(self, job):
        """ True for finished Relion jobs, whose outputs registered in the
        pipeline that were not written are ignored: Relion (e.g. 5.1) adds
        some that its tomography jobs never write (e.g. corrected_micrographs.star
        of motion correction or micrographs_ctf.star of CTF estimation). The
        ones used by other jobs are kept, to show that they are missing. """
        return (str(job['jobtype']).startswith('relion.')
                and not self._isRelionIterJob(job)
                and self._resolveJobStatus(job) in self.JOB_STATUS_TERMINAL)

    def _isRelionIterJob(self, job):
        return job['jobtype'] in self.RELION_ITER_JOBTYPES

    def _jobNodeTypes(self, job, outputs):
        """ Relion node types of the job outputs, kept apart from our datatypes.
        For Relion iterative jobs, the types registered by the pipeliner in
        job_pipeline.star (for the last iteration) are used for the outputs
        of any iteration with the same suffix (e.g. class001.mrc). """
        if not self._isRelionIterJob(job):
            return {self._outputId(name, job.id): label
                    for name, label in self._relionOutputNodes(job.id).items()
                    if RelionStar.isNodeTypeLabel(label)}

        job_pipeline = self.join(job.id, 'job_pipeline.star')
        if not os.path.exists(job_pipeline):
            return {}

        def _suffix(path):
            fn = os.path.basename(path)
            if m := self.RELION_ITER_FILE.match(fn):
                return m.group(2)
            if m := self.RELION_FINAL_FILE.match(fn):
                return m.group(1) or m.group(2)
            return None

        table = StarFile.getTableFromFile('pipeline_nodes', job_pipeline) or []
        labels = {_suffix(row.rlnPipeLineNodeName): row.rlnPipeLineNodeTypeLabel
                  for row in table
                  if row.rlnPipeLineNodeName.startswith(f'{job.id}/')
                  and RelionStar.isNodeTypeLabel(row.rlnPipeLineNodeTypeLabel)}
        return {o: labels[_suffix(o)] for o in outputs if _suffix(o) in labels}

    def _relionIterOutputs(self, job_id, job):
        """ Return the outputs of the last completed iteration of a Relion
        iterative job (the optimiser STAR file is written last), or its final
        files once written (see RELION_FINAL_FILE). """
        job_dir = self.join(job_id)
        if not os.path.isdir(job_dir):
            return []

        iterations = {}
        final = {}
        for fn in os.listdir(job_dir):
            if m := self.RELION_ITER_FILE.match(fn):
                iterations.setdefault(int(m.group(1)), []).append((m.group(2), fn))
            elif m := self.RELION_FINAL_FILE.match(fn):
                final[m.group(1) or m.group(2)] = fn

        completed = [it for it, files in iterations.items()
                     if any(s == 'optimiser.star' for s, _ in files)]
        if 'optimiser.star' in final:
            files = list(final.items())
        else:
            files = iterations[max(completed)] if completed else []
            files += [(s, fn) for s, fn in final.items() if s == 'initial_model.mrc']

        order = self.RELION_ITER_OUTPUTS
        if job['jobtype'] in self.REFINE3D_JOBTYPES:
            order = self.REFINE3D_OUTPUTS
            hasOptSet = any(s == 'optimisation_set.star' for s, _ in files)
            # The final unfiltered half map is not listed either (the
            # half1 map is while running, the only volume of an iteration)
            files = [(s, fn) for s, fn in files
                     if s != 'optimiser.star' and not s.endswith('_unfil.mrc')
                     and not (hasOptSet and s == 'data.star')]

        def _order(item):
            suffix, fn = item
            index = next(i for i, s in enumerate(order)
                         if suffix.startswith(s))
            return index, fn

        return [os.path.join(job_id, fn) for _, fn in sorted(files, key=_order)]

    def _jobParams(self, job_id):
        """ Return the params of the job.star file of a job, read once
        while the file does not change (they are needed for every job when
        inferring the outputs referenced by other jobs). """
        # The job.star mtime is already checked with the job files
        if (mtime := self._jobFilesMtimes(job_id).get('job.star')) is None:
            return {}
        cached = self._jobParamsCache.get(job_id)
        if cached is None or cached[0] != mtime:
            # job.star.emwrap while relion_pipeliner runs the job (see job_star)
            cached = (mtime, read_job_params(self.join(job_id)))
            self._jobParamsCache[job_id] = cached
        return cached[1]

    def _extendJobInfoOutputs(self, job_id, jobInfo, job=None):
        """Merge the latest output ids for an active job without invalidating cache."""
        job = job or self._wf.getJob(job_id)
        outputs = self._collectJobOutputIds(job_id, job=job)
        if outputs == jobInfo.get('outputs'):
            return jobInfo
        extended = dict(jobInfo)
        extended['outputs'] = outputs
        if self._isRelionIterJob(job):
            extended['nodetypes'] = self._jobNodeTypes(job, outputs)
        return extended

    def _optimisationSetLinkedFiles(self, optimisation_set_path):
        """Return particles/tomograms STAR files referenced by an optimisation_set."""
        linked = []
        seen = set()
        if not os.path.isfile(optimisation_set_path):
            return linked
        if not RelionStar.isTomoOptimisationSet(optimisation_set_path):
            return linked
        try:
            row = RelionStar.readTomoOptimisationSet(optimisation_set_path)[0]
            for col in ('rlnTomoParticlesFile', 'rlnTomoTomogramsFile'):
                path = getattr(row, col, None)
                if not path:
                    continue
                star_path = self.join(path)
                if star_path in seen or not os.path.isfile(star_path):
                    continue
                seen.add(star_path)
                linked.append(star_path)
        except Exception:
            pass
        return linked

    def _outputInfoFiles(self, *info_files):
        """Return output files whose mtimes should invalidate cached info."""
        files = []
        seen = set()
        for info_file in info_files:
            if info_file in seen:
                continue
            seen.add(info_file)
            files.append(info_file)
            if info_file.endswith('optimisation_set.star'):
                for linked in self._optimisationSetLinkedFiles(info_file):
                    if linked not in seen:
                        seen.add(linked)
                        files.append(linked)
        return files

    def _shouldRefreshOutputInfo(self, output_id, job):
        """Return True when a running job likely has newer output metadata."""
        if job is None or not self.isActiveJob(job):
            return False

        cached = self._outputs.get(output_id)
        cached_ts = cached.get('ts', 0) if cached else 0

        output_path = self.join(output_id)
        for info_file in self._outputInfoFilesForId(output_id):
            if os.path.exists(info_file):
                if os.stat(info_file).st_mtime > cached_ts:
                    return True

        run_out = self.join(job.id, 'run.out')
        if os.path.exists(run_out):
            if os.stat(run_out).st_mtime > cached_ts:
                return True

        return cached is None

    def _computeJobInfo(self, jobId, jobFiles):
        jobStarFile = jobFiles[0]

        self._computedJobs.add(jobId)

        if not os.path.exists(jobStarFile):
            return {
                'inputs': [],
                'outputs': [],
                'status': self.STATUS_FAILED
            }

        self._debug(f"{Color.cyan('JOB')}: {Color.red('Computing')} info for {Color.bold(jobStarFile)}")

        params = read_job_params(os.path.dirname(jobStarFile))
        job = self._wf.getJob(jobId)
        all_job_ids = [job.id for job in self._project.get_workflow().jobs()]

        # Detect inputs not already in the job
        inputs = []

        # Table and multi-pointer params are JSON strings in job.star,
        # decode them to also find the job references inside (e.g. the
        # 'sources' of Warp M create population)
        job_form = ProcessingConfig.get_job_form(job['jobtype']) if job else None
        if job_form:
            params = JobForm.decode_json_params(job_form, params)

        relpath = self._project.relpath
        for _, value, pid in workflow_refs.job_refs(params, all_job_ids,
                                                     relpath):
            inputs.append((pid, workflow_refs.normalize_value(value, relpath)))

        # Compute outputs info
        outputs = self._collectJobOutputIds(jobId, job=job)

        nodetypes = self._jobNodeTypes(job, outputs)

        # Resolve status: RELION marker files, then project.json, then pipeline
        status = self._resolveJobStatus(job)
        job['status'] = status

        info = {
            'inputs': inputs,
            'outputs': outputs,
            'nodetypes': nodetypes,
            **self._readJobTiming(jobId),
            'status': status
        }
        if self._isRelionIterJob(job):
            info['iterOutputsVersion'] = self.RELION_ITER_OUTPUTS_VERSION
        return info

    def _readJobTiming(self, job_id):
        """ Runs (launched, start, end, elapsed, status) and the pending
        launch time (not started yet) from the job info.json file, kept in
        the job info to not read all the info.json files on every load. """
        info = ProcessingPipeline.readJobInfo(self.join(job_id, 'info.json')) or {}
        return {
            'runs': info.get('runs') or [],
            'launched': info.get('launched')
        }

    def getJobTiming(self, job_id):
        """ Return the runs and the pending launch time of a job from its
        cached info. """
        info = self._jobs.get(job_id)
        if info is None or 'runs' not in info:
            return self._readJobTiming(job_id)
        return {'runs': info['runs'], 'launched': info.get('launched')}

    def getJobRuns(self, job_id):
        """ Return the runs of a job from its cached info. """
        return self.getJobTiming(job_id)['runs']

    def _set_info(self, info_dict, item_id, info):
        info['ts'] = datetime.now().timestamp()
        if info_dict is self._outputs:
            info['version'] = self.OUTPUT_INFO_VERSION
            self._outputsComputed = True
        self._debug(f"Setting info for {item_id}, ts: {Pretty.timestamp(info['ts'])}")
        info_dict[item_id] = info

    def _get_info(self, info_dict, item_id, info_files, compute_info_func):
        info, computed = info_dict.get(item_id, None), False
        force = self._project.force
        info_files = self._outputInfoFiles(*info_files)

        if info and not force:
            output_path = info_files[0] if info_files else None
            if (info_dict is self._outputs
                    and self._isPlaceholderOutputInfo(info)
                    and output_path
                    and os.path.exists(output_path)):
                info = None
            else:
                # Check if the info is up to date by checking the timestamp of the info files
                for info_file in info_files:
                    if os.path.exists(info_file):
                        s = os.stat(info_file)
                        ts = s.st_mtime
                        if ts > info['ts']:
                            info = None
                            break
            if info:
                return info, computed

        computed = True
        info = compute_info_func(item_id, info_files)
        self._set_info(info_dict, item_id, info)
        return info, computed

    def recomputeAllInfos(self):
        """Recompute and persist metadata for all jobs and outputs."""
        seen_outputs = set()
        for job in self._wf.jobs():
            self._getJobInfo(job.id)
            for data in list(job.inputs) + list(job.outputs):
                if data.id in seen_outputs:
                    continue
                seen_outputs.add(data.id)
                self.getOutputInfo(data.id)
        self.save()

    def _canPruneOutputs(self, job):
        """ Outputs of active jobs might not be listed yet, except for Relion
        iterative jobs, resolved from the files of the last iteration. """
        return not self.isActiveJob(job) or self._isRelionIterJob(job)

    def _updateJob(self, job, jobInfo, prune_outputs=False):
        """ Update the job data base on the updated info. """
        def _update_data(data, data_id):
            info = self.getOutputInfo(data_id)
            data['datatype'] = info['type']
            data['info'] = info['info']

        inputs = jobInfo.get('inputs', [])
        for pid, rel_value in inputs:
            data = None
            if job.hasInput(rel_value):
                data = job.getInput(rel_value)
                if data.parent.id != pid:
                    del job._inputs[rel_value]
                    if job in data.childs:
                        data.childs.remove(job)
                    data = None

            if data is None:
                # If the parent job has been deleted, it might be None
                if parent_job := self._wf.getJob(pid):
                    if not parent_job.hasOutput(rel_value):
                        data = parent_job.registerOutput(rel_value)
                    else:
                        data = parent_job.getOutput(rel_value)
                    job.addInputs([data])

            if data:
                _update_data(data, rel_value)
                if job not in data.childs:
                    data.childs.append(job)

        outputs = jobInfo.get('outputs', [])
        output_ids = set(outputs)
        # Info cached before Relion node types and runs were stored: add them
        filled = 'nodetypes' not in jobInfo or 'runs' not in jobInfo
        if 'nodetypes' not in jobInfo:
            jobInfo['nodetypes'] = self._jobNodeTypes(job, outputs)
        if 'runs' not in jobInfo:
            jobInfo.update(self._readJobTiming(job.id))
        nodetypes = jobInfo['nodetypes']
        for o in outputs:
            data = job.getOutput(o) if job.hasOutput(o) else job.registerOutput(o)
            _update_data(data, o)
            if nodetype := nodetypes.get(o):
                data['nodetype'] = nodetype

        pruned = False
        if prune_outputs and self._canPruneOutputs(job):
            for output in list(job.outputs):
                if output.id not in output_ids and not output.childs:
                    self._removeJobOutput(job, output.id)
                    pruned = True

        status = self._resolveJobStatus(job)
        cached = self._jobs.get(job.id, {})
        cached_status = cached.get('status')
        if self._isScheduledJob(job.id):
            status = self.STATUS_SCHEDULED
        elif (status == self.STATUS_SCHEDULED
                and cached_status in self.JOB_STATUS_EMWRAP):
            status = cached_status
        job['status'] = status
        info_changed = (
            cached.get('outputs') != jobInfo.get('outputs')
            or cached.get('inputs') != jobInfo.get('inputs')
        )
        if cached.get('status') != status or info_changed:
            info = dict(jobInfo)
            info['status'] = status
            self._set_info(self._jobs, job.id, info)
            return True
        # Pruned nodes need to be removed from default_pipeline.star
        return pruned or filled

    def updateWorkflow(self, checkFiles=True):
        """ Update the jobs info and status. If checkFiles is False, the job
        files checked in the previous update are reused (e.g. updating again
        while holding the project lock, after changing a job). """
        self._computedJobs = set()
        self._outputsComputed = False
        # Check the job files again, unless just checked when loading
        if checkFiles and not self._jobFilesFresh:
            self._clearJobFilesCache()
        self._jobFilesFresh = False
        updated = bool(self.removeMissingJobs())
        for job in self._wf.jobs():
            info, computed = self._getJobInfo(job.id)
            active = self.isActiveJob(job)
            if active:
                extended = self._extendJobInfoOutputs(job.id, info, job=job)
                if extended['outputs'] != info.get('outputs'):
                    info = extended
                    computed = True
            # Outputs of Relion iterative jobs are only the cached ones, so
            # nodes added to the pipeline by Relion are always pruned
            prune = computed or self._isRelionIterJob(job)
            if (self._updateJob(job, info, prune_outputs=prune)
                    or computed):
                updated = True
            else:
                self._debug(f"{Color.cyan('JOB')}: Info for {Color.bold(job.id)} is up to date")

        # Computed output info (and checked job files) also needs to be saved,
        # otherwise it is computed again on every load (slow for large files)
        return updated or self._outputsComputed or self._jobFilesChanged

    def _getJobInfo(self, job_id):
        self._debug(f"{Color.cyan('JOB')}: Getting info for {Color.bold(job_id)}")
        # Only this job's on-disk files should invalidate its cache. Global files
        # such as default_pipeline.star and project.json change whenever any job
        # is updated, which would otherwise recompute and prune inactive jobs while
        # another job is running and the GUI auto-refreshes.
        cached = self._jobs.get(job_id)
        # Outputs of Relion iterative jobs cached before they were resolved
        # from the files (of this version) might be placeholders
        if (cached and 'outputs' in cached
                and cached.get('iterOutputsVersion') != self.RELION_ITER_OUTPUTS_VERSION
                and (job := self._wf.getJob(job_id, None))
                and self._isRelionIterJob(job)):
            cached = None

        # Inputs cached before references in nested params were detected
        if (cached and 'inputs' in cached
                and cached.get('inputsVersion') != self.JOB_INPUTS_VERSION):
            cached = None

        if cached and job_id in self._imported:
            return cached, False

        mtimes = self._jobFilesMtimes(job_id)
        if (cached and not self._project.force
                and job_id not in self._forcedJobs
                and all(mtimes.get(fn, 0) <= cached['ts']
                        for fn in self.JOB_INFO_FILES)):
            return cached, False

        jobFiles = [self.join(job_id, fn) for fn in self.JOB_INFO_FILES]
        info = self._computeJobInfo(job_id, jobFiles)
        info['inputsVersion'] = self.JOB_INPUTS_VERSION
        self._set_info(self._jobs, job_id, info)
        self._forcedJobs.discard(job_id)
        return info, True

    def forceJobInfo(self, job_id):
        """ Compute the info of this job in the next update, even if its
        files did not change (e.g. job.star saved in the same second). """
        self._forcedJobs.add(job_id)
        self._clearJobFilesCache(job_id)

    def getJobInfo(self, job_id):
        info, computed = self._getJobInfo(job_id)
        return info

    def setJobInfo(self, job_id, job_info):
        self._set_info(self._jobs, job_id, job_info)

    @property
    def labels(self):
        """ ProjectLabels instance (.emhub/labels.json). """
        return self._labels

    def _annotationPath(self, jobId):
        return self.join(EMHUB_DIR, Path.rmslash(jobId), 'annotation.json')

    def _annotatedJobs(self):
        """ Return the ids of the jobs with a folder in .emhub (that might
        have an annotation), listing the folder once instead of checking
        the annotation file of every job (slow on network file systems). """
        if self._annotatedJobsCache is None:
            jobs = set()
            emhub_dir = self.join(EMHUB_DIR)
            for entry in os.scandir(emhub_dir) if os.path.isdir(emhub_dir) else []:
                if entry.is_dir():
                    jobs.update(f'{entry.name}/{job}' for job in os.listdir(entry.path))
            self._annotatedJobsCache = jobs
        return self._annotatedJobsCache

    def getJobAnnotation(self, jobId):
        """Return run name and comment stored for a workflow job."""
        path = self._annotationPath(jobId)
        if (Path.rmslash(jobId) not in self._annotatedJobs()
                or not os.path.isfile(path)):
            return {'runName': '', 'comment': ''}

        try:
            with open(path) as f:
                data = json.load(f)
        except (OSError, json.JSONDecodeError):
            return {'runName': '', 'comment': ''}

        if not isinstance(data, dict):
            return {'runName': '', 'comment': ''}

        return {
            'runName': str(data.get('runName') or data.get('run_name') or ''),
            'comment': str(data.get('comment') or ''),
        }

    def saveJobAnnotation(self, jobId, runName='', comment=''):
        """Persist run name and comment for a workflow job."""
        jobId = Path.rmslash(str(jobId))
        if not self._wf.hasJob(jobId):
            raise Exception(f"There is not job with id: '{jobId}'")

        path = self._annotationPath(jobId)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        payload = {
            'runName': str(runName or ''),
            'comment': str(comment or ''),
        }
        atomic_write_json(path, payload, indent=2)
        if self._annotatedJobsCache is not None:
            self._annotatedJobsCache.add(jobId)
        return payload

    def getOutputInfo(self, output_id):
        self._debug(f"{Color.warn('OUTPUT')}: Getting info for {Color.bold(output_id)}")
        job = self._outputParentJob(output_id)
        force = self._project.force
        cached = self._outputs.get(output_id)

        # Outputs of finished jobs do not change unless the job does, so the
        # cached info is used without checking the files (slow on network FS)
        if (not force and cached and job is not None
                and not self.isActiveJob(job)
                and job.id not in self._computedJobs
                and not self._isStaleVolumeInfo(output_id, job, cached)):
            return cached

        if self._isPendingOutput(output_id):
            if not force:
                if not (job and self.isActiveJob(job)):
                    cached = self._outputs.get(output_id)
                    if cached and not str(cached.get('info', '')).startswith('Error:'):
                        return cached
                pending = self._pendingOutputInfo(output_id)
                # Only store it if it changed: storing marks the outputs as
                # computed, so the project would be saved on every update
                # while an active job has a pending output
                if (job and self.isActiveJob(job)
                        and not self._sameInfo(cached, pending)):
                    self._set_info(self._outputs, output_id, pending)
                return pending

        if (force or self._shouldRefreshOutputInfo(output_id, job)
                or (cached and job is not None
                    and self._isStaleVolumeInfo(output_id, job, cached))):
            info = self._computeOutputTypeInfo(
                output_id, self._outputInfoFilesForId(output_id))
            self._set_info(self._outputs, output_id, info)
            if (self._isPendingOutput(output_id)
                    and str(info.get('info', '')).startswith('Error:')):
                return self._pendingOutputInfo(output_id)
            return info

        info_files = self._outputInfoFilesForId(output_id)
        info, computed = self._get_info(
            self._outputs, output_id, info_files, self._computeOutputTypeInfo)
        if (self._isPendingOutput(output_id)
                and str(info.get('info', '')).startswith('Error:')):
            return self._pendingOutputInfo(output_id)
        return info

    def _isStaleVolumeInfo(self, output_id, job, cached):
        """ True for a mask cached as a Volume (before masks were VolumeMask)
        or a list of references of emw-align-volumes cached as a Volume
        (before they were Volumes). """
        if cached.get('type') != 'Volume':
            return False
        if job['jobtype'] in self.MASK_JOBTYPES:
            return self._outputTypeFromRelionNodes(output_id) == 'VolumeMask'
        return (job['jobtype'] == 'emw-align-volumes'
                and output_id.endswith('.star'))

    def setOutputInfo(self, output_id, output_info):
        self._set_info(self._outputs, output_id, output_info)

    def save(self):
        os.makedirs(os.path.dirname(self._project_json_path), exist_ok=True)
        atomic_write_json(self._project_json_path, self._data)
        self._jobFilesChanged = False

    def isActiveJob(self, job):
        return job['status'] in self.JOB_STATUS_ACTIVE

    def _projectPath(self, *parts):
        """ Return a path relative to the project root. """
        if len(parts) == 1 and not os.path.isabs(parts[0]):
            return Path.rmslash(parts[0])
        return Path.rmslash(self.relpath(self.join(*parts)))

    def _printRunLogs(self, jobId, tail_lines=10):
        """ Print run.err summary and last lines of run.out. """
        err_path = self.join(jobId, 'run.err')
        out_path = self.join(jobId, 'run.out')
        err_rel = self._projectPath(jobId, 'run.err')
        out_rel = self._projectPath(jobId, 'run.out')

        print("RUN LOGS:")

        if os.path.exists(err_path):
            s = os.stat(err_path)
            if s.st_size > 0:
                print(f"  {err_rel}: {Color.red(Pretty.size(s.st_size))}, "
                      f"{Pretty.elapsed(s.st_mtime)}")
                with open(err_path) as f:
                    err_lines = f.readlines()
                for line in err_lines[-min(5, len(err_lines)):]:
                    print(f"    {Color.red(line.rstrip())}")
            else:
                print(f"  {err_rel}: empty")
        else:
            print(f"  {err_rel}: missing")

        if os.path.exists(out_path):
            s = os.stat(out_path)
            print(f"  {out_rel}: {Pretty.size(s.st_size)}, "
                  f"{Pretty.elapsed(s.st_mtime)}")
            if s.st_size > 0:
                with open(out_path) as f:
                    lines = f.readlines()
                for line in lines[-tail_lines:]:
                    print(f"    {line.rstrip()}")
        else:
            print(f"  {out_rel}: missing")

    def listJobDetails(self, job, update=True, tail_lines=10):
        """ Print status, inputs, outputs and run logs for a single job. """
        if isinstance(job, str):
            job = self._project._getJob(job)

        if update:
            self._project.update()

        print(f"JOB:     {job.id}")
        print(f"TYPE:    {job['jobtype']}")
        print(f"STATUS:  {job['status']}")
        print()

        print("INPUTS:")
        if job.inputs:
            for i in job.inputs:
                info = self.getOutputInfo(i.id)
                print(f"  {i.id:<45} {info['type']:<20} {info['info']}")
        else:
            print("  (none)")
        print()

        print("OUTPUTS:")
        if job.outputs:
            for o in job.outputs:
                info = self.getOutputInfo(o.id)
                print(f"  {o.id:<45} {info['type']:<20} {info['info']}")
        else:
            print("  (none)")
        print()

        self._printRunLogs(job.id, tail_lines=tail_lines)

    def listOutputDetails(self, output, update=True):
        """ Print details for a single workflow output/data node. """
        if isinstance(output, str):
            output_id = Path.rmslash(output)
            if not self._wf.hasData(output_id):
                raise Exception(f"There is no output with id: {output_id}.")
            output = self._wf.getData(output_id)

        if update:
            self._project.update()

        job = output.parent
        info = self.getOutputInfo(output.id)
        file_path = self.join(output.id)

        print(f"OUTPUT:  {output.id}")
        print(f"TYPE:    {info['type']}")
        print(f"INFO:    {info['info']}")
        print()
        print(f"JOB:     {job.id}")
        print(f"         {job['jobtype']}, {job['status']}")
        print()

        print("FILE:")
        if os.path.exists(file_path):
            s = os.stat(file_path)
            print(f"  {output.id}")
            print(f"  {Pretty.size(s.st_size)}, {Pretty.elapsed(s.st_mtime)}")
        else:
            print(f"  {Color.red('missing')}: {output.id}")
        print()

        print("USED BY:")
        if output.childs:
            for child in output.childs:
                print(f"  {child.id:<25} {child['jobtype']:<20} {child['status']}")
        else:
            print("  (none)")

    def listJobs(self, update=True):
        """ List current jobs. """
        if update:
            self._project.update()

        header = ["JOB_ID", "JOB_TYPE", "JOB_STATUS", "OUTPUTS", "INPUTS"]
        format = u'{:<25}{:<30}{:<15}{:<35}{:<45}'
        print(format.format(*header))

        def _data_id(data_list, index):
            return data_list[index].id if data_list and index < len(data_list) else ''

        def _output(job_id, input_value):
            return input_value.replace(f'{job_id}/', '') if input_value else ''

        for job in self._wf.jobs():
            inputs = list(job.inputs)
            outputs = list(job.outputs)
            first_input = _data_id(inputs, 0)
            first_output = _output(job.id, _data_id(outputs, 0))
            print(format.format(job.id, job['jobtype'], job['status'],
                                first_output, first_input))
            max_length = max(len(inputs), len(outputs))
            for i in range(1, max_length):
                input = _output(job.id, _data_id(inputs, i))
                output = _output(job.id, _data_id(outputs, i))
                print(format.format('', '', '', output, input))

    def listOutputs(self):
        """ List outputs for all jobs. """
        self._project.update()

        header = ["JOB_ID", "OUTPUT", "DATATYPE", "INFO"]
        format = u'{:<20}{:<55}{:<45}{:<45}'
        print(format.format(*header))

        for job in self._wf.jobs():
            for o in job.outputs:
                oInfo = self.getOutputInfo(o.id)
                print(format.format(job.id, o.id, oInfo['type'], oInfo['info']))

    def listInputs(self):
        """ List job inputs detected from job.star parameters. """
        header = ["JOB_ID", "KEY", "INPUT", "DATATYPE", "INFO"]
        format = u'{:<20}{:25}{:<45}{:<35}{:<45}'

        for job in self._wf.jobs():
            params = self._project._readJobParams(job)
            for k, value in params.items():
                for v in iter_param_strings(value):
                    v = workflow_refs.normalize_id(
                        workflow_refs.normalize_value(v, self._project.relpath))
                    if not self._wf.hasData(v):
                        continue
                    info = self.getOutputInfo(v)
                    print(format.format(job.id, k, v, info['type'], info['info']))
                    if not job.hasInput(v):
                        job.addInputs([self._wf.getData(v)])

        self._project._save_workflow_data(message='sync job inputs')
