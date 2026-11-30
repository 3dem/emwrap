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

"""
On-The-Fly (OTF) processing of EMhub sessions.

An OTF project is an emwrap project created from a workflow template
(config/workflows/*.json), whose jobs are filled with the session values
and then launched, each one when its input has some data.
The workflow template is taken from (first found): the --workflow option,
sconfig['otf'][workflow]['emwrap_workflow'] or the OTF class default
(e.g. config/workflows/internal/spa-otf.json), and its full path is printed.

The OTF class is generic and subclasses define the processing type:
    - SpaOTF: single-particle (import movies, preprocessing and 2D)
    - TomoOTF: tomography (import tilt series, Warp and AreTomo3)
The type is taken from sconfig['otf'][workflow]['emwrap_otf'] or, by default,
detected from the session data: tomography if there are tilt series (from
mdoc files or the tilt movie names, found with emtools TomoFiles), SPA if
there are SPA images ('images_pattern') and no tilt series. If the data is
not conclusive yet, it waits for it up to 'detect_timeout' seconds (see
OTF.detectType).

Settings (e.g. 'images_pattern' or 'emwrap_workflow') are read from the
workflow config or the microscope config (sconfig['acquisition'][microscope]),
and a setting for the OTF type takes precedence, e.g.:
    "acquisition": {"Krios01": {
        "images_pattern": "Images-Disc*/GridSquare_*/Data/Foil*fractions.tiff",
        "tomo": {"images_pattern": "Frames/*.eer", "tilt_axis_angle": 85}}}
    "otf": {"emwrap": {"tomo": {"emwrap_workflow": "tomo-otf"}}}

Instance (facility) specific behaviour can be added in two ways:
    1. EMhub 'sessions' config, with job params that are applied in order
       (the last one wins):
         sconfig['otf']['job_params']
         sconfig['otf'][workflow]['job_params']
         sconfig['otf'][workflow]['microscopes'][microscope]['job_params']
    2. Subclassing a processing type and overriding customizeJobs (e.g. to
       write extra files that depend on the data). The class used by the
       command line can be set in sconfig['otf'][workflow]['emwrap_otf'],
       either a type ('spa' or 'tomo') or a 'module.Class' string.
"""

import os
import time
import json
import argparse
import importlib
from glob import glob

from emtools.utils import Color, FolderManager, Pretty, Path
from emtools.metadata import StarFile, Mdoc, TomoFiles
from emtools.image import Image
from emtools.jobs import Args

from emwrap.base import ProjectManager, ProcessingConfig


class OTF(FolderManager):
    """ Base class for the On-The-Fly processing of an EMhub session.

    Subclasses should define:
        WORKFLOW: default workflow template
        STEPS: list of (jobtype, input) to run the jobs in order, where
            input is None or a tuple (jobtype, star_file, table): the job
            will be launched once the table of the input job has some rows.
        OUTPUTS: dict jobtype -> [(star_file, table)] to report the status.
        REQUIRED_JOBS: job types that the workflow template must have.
    and implement setupJobs to fill the jobs params with session values.
    """
    TYPE = None
    WORKFLOW = None
    STEPS = []
    OUTPUTS = {}
    REQUIRED_JOBS = []

    def __init__(self, path, **kwargs):
        FolderManager.__init__(self, path)

    # ------------------- Creation -----------------------------------
    def create(self, session, sconfig, resources, workflow=None):
        cwd = os.getcwd()
        # Resolve a relative workflow file before changing the working dir
        if workflow and workflow.endswith('.json'):
            workflow = os.path.abspath(os.path.expanduser(workflow))
        os.chdir(self.path)
        try:
            self._create(session, sconfig, resources, workflow=workflow)
        finally:
            os.chdir(cwd)

    def _create(self, session, sconfig, resources, workflow=None):
        """ Create the OTF project for this session.

        Args:
            session: EMhub session (dict)
            sconfig: EMhub 'sessions' config. The workflow template can be
                selected in sconfig['otf'][workflow]['emwrap_workflow'], as a
                workflow id or a JSON file (default: cls.WORKFLOW).
                Instance specific params for each job type (e.g. launchers
                or GPUs) can be defined in the config (see module doc), e.g.:
                {"emw-preprocessing": {"launcher_preprocessing": "/path/to/script.sh"}}
            resources: EMhub resources, to find the microscope of the session
            workflow: workflow template (id or JSON file) that takes
                precedence over the one in the config.
        """
        project = ProjectManager(self.path, create=True)
        project.clean()
        FolderManager(self.join('.slurm')).create()  # used by cluster launchers

        self._linkData(session['extra']['raw']['path'])
        ctx = self.createContext(session, sconfig, resources)

        if workflow:
            source = 'from --workflow'
        elif workflow := self.getSetting(ctx, 'emwrap_workflow'):
            source = "from config 'emwrap_workflow'"
        else:
            source = f"default for {self.TYPE} OTF: '{self.WORKFLOW}'"
        workflowFile = self.getWorkflowTemplateFile(workflow)
        workflow = self.loadWorkflowTemplate(workflow, source=source, log=self.log)
        # Params are setup in the first job of each type and then the
        # changes are copied to other jobs of the same type (if any)
        jobs = {}
        for j in workflow['jobs']:
            jobs.setdefault(j['jobtype'], j['params'])
        original = {jobType: dict(params) for jobType, params in jobs.items()}
        if missing := [t for t in self.REQUIRED_JOBS if t not in jobs]:
            raise Exception(f"Workflow template {workflowFile} is missing jobs "
                            f"{missing} required by the {self.TYPE} OTF")

        self.setupJobs(jobs, ctx)
        self.customizeJobs(jobs, ctx)

        # Config params are shared by workflows, only apply the ones of our jobs
        for params in self.configJobParams(ctx):
            for jobType, jobParams in params.items():
                if jobType in jobs:
                    jobs[jobType].update(jobParams)

        for j in workflow['jobs']:
            params = jobs[j['jobtype']]
            if j['params'] is not params:
                j['params'].update({k: v for k, v in params.items()
                                    if original[j['jobtype']].get(k) != v})

        idMap = project.loadWorkflow(workflow=workflow)
        # First job of each type, used for the outputs reported to EMhub
        jobIds = {}
        for j in workflow['jobs']:
            jobIds.setdefault(j['jobtype'], idMap[j['jobid']])

        self._dumpJson('acquisition.json', ctx['acq'])

        def _star(jobType, starFn):
            return os.path.join(jobIds[jobType], starFn)

        # Paths used by EMhub (and session workers) to show the session data
        sessionJson = {
            'session_id': session['id'],
            'otf_type': self.TYPE,
            # Workflow template used to create the project
            'workflow': {
                'file': workflowFile,
                'source': source,
                'title': workflow.get('title', ''),
                'created': Pretty.now()
            },
            'jobs': jobIds,
            'steps': self._stepsFromWorkflow(workflow, idMap),
            'outputs': [_star(jobType, starFn)
                        for jobType, outputs in self.OUTPUTS.items()
                        if jobType in jobIds
                        for starFn, _ in outputs]
        }
        sessionJson.update(self.sessionInfo(jobIds))
        self._dumpJson('session.json', sessionJson)

        with open(self.join('README.txt'), 'a') as f:
            f.write(f'\n\n# OTF CREATED: {Pretty.now()}\n')
            f.write(f'# SESSION_ID = {session["id"]}\n')
            f.write(f'# WORKFLOW = {workflowFile} ({source})\n\n')
            f.write('# Run the OTF (jobs are launched when their inputs are ready):\n')
            f.write('emh-tomo --launch emwrap.mix.otf --run\n\n')
            f.write('# or run the jobs one by one:\n')
            for jobId in jobIds.values():
                f.write(f'emw --run {jobId}\n')

    @staticmethod
    def getWorkflowConf(session, sconfig):
        """ Return the EMhub config of the OTF workflow selected for the session. """
        otf = session['extra'].get('otf', {})
        # Same (lowercase) workflow key used to launch the OTF command
        wf_conf = sconfig.get('otf', {}).get(otf.get('workflow', 'none').lower(), {})
        return wf_conf if isinstance(wf_conf, dict) else {}

    @classmethod
    def sessionContext(cls, session, sconfig, resources):
        """ Session and config values, without the ones that depend
        on the OTF type (see createContext). """
        micMap = {r['id']: r['name'] for r in resources}
        microscope = micMap[session['resource_id']]
        return {
            'session': session,
            'microscope': microscope,
            'raw': session['extra']['raw'],
            'otf': session['extra'].get('otf', {}),
            'otf_conf': sconfig.get('otf', {}),
            'wf_conf': cls.getWorkflowConf(session, sconfig),
            'conf_acq': sconfig['acquisition'][microscope]
        }

    def createContext(self, session, sconfig, resources):
        """ Collect the session and config values used to setup the jobs. """
        ctx = self.sessionContext(session, sconfig, resources)
        ctx['type'] = self.TYPE

        acq = {k: float(v) for k, v in session['acquisition'].items()}
        acq['gain'] = None
        if gain_pattern := self.getSetting(ctx, 'gain_pattern'):
            gains = glob(self.join('data', gain_pattern.format(microscope=ctx['microscope'])))
            acq['gain'] = gains[-1] if gains else None
        ctx['acq'] = acq
        return ctx

    @staticmethod
    def getSetting(ctx, key, default=None, otfType=None, generic=True):
        """ Get a setting from the workflow config or, if not there,
        from the microscope acquisition config. A setting for the OTF type
        (e.g. conf['tomo'][key]) takes precedence over the generic one
        (conf[key]), that is not used if generic=False.
        The OTF type is ctx['type'] if otfType is not given. """
        otfType = otfType or ctx.get('type')
        confs = [ctx['wf_conf'], ctx['conf_acq']]
        typed = [c.get(otfType) for c in confs if isinstance(c.get(otfType), dict)]
        for conf in typed + (confs if generic else []):
            if key in conf:
                return conf[key]
        return default

    # Where to look for mdoc files (relative to the data folder),
    # if 'mdoc_pattern' is not in the config
    MDOC_PATTERNS = ['*.mdoc', '*/*.mdoc']

    @classmethod
    def findMdocs(cls, dataPath, pattern=None):
        """ Return (pattern, files) of the mdoc files in the data folder,
        with the given pattern or the first of MDOC_PATTERNS with files. """
        for p in [pattern] if pattern else cls.MDOC_PATTERNS:
            if files := sorted(glob(os.path.join(dataPath, p))):
                return p, files
        return pattern or cls.MDOC_PATTERNS[0], []

    # Detection of the OTF type, see detectType
    DETECT_MIN_TILTS = 3          # tilts (with different angles) of a tilt series
    DETECT_MIN_TILT_RANGE = 4.0   # degrees between the min and max tilt angles
    DETECT_MIN_SPA_IMAGES = 4     # SPA images ('images_pattern') without tilt series
    DETECT_TIMEOUT = 600          # seconds waiting for conclusive data
    DETECT_SLEEP = 30             # seconds between checks

    @classmethod
    def _isTiltSeries(cls, angles):
        """ True if the angles (e.g. from an mdoc or from the movie names)
        look like a tilt series: enough different tilts over some range. """
        angles = {round(float(a), 1) for a in angles if a is not None
                  and -90 <= float(a) <= 90}
        return (len(angles) >= cls.DETECT_MIN_TILTS
                and max(angles) - min(angles) >= cls.DETECT_MIN_TILT_RANGE)

    @classmethod
    def scanData(cls, ctx):
        """ Collect the evidence to detect the OTF type from the session data
        folder, using emtools TomoFiles (mdocs in the root or 'mdoc(s)'
        folders, tilt movies in the root or '*frames*' folders) plus the
        'mdoc_pattern' (tomo) and 'images_pattern' (spa) settings.
        Return a dict with the counts and examples of each kind of files. """
        dataPath = ctx['raw']['path']
        info = {'path': dataPath, 'tilt_mdocs': [], 'movie_mdocs': [],
                'other_mdocs': [], 'tilt_movies': [], 'movies': 0, 'spa_images': 0,
                'images_pattern': cls.getSetting(ctx, 'images_pattern', otfType='spa')}
        if not dataPath or not os.path.isdir(dataPath):
            return info

        tf = TomoFiles(dataPath)
        mdocs = dict(tf.mdocs)
        # Also the mdocs that TomoOTF would import: from the 'mdoc_pattern'
        # setting or MDOC_PATTERNS (e.g. in other subfolders)
        _, mdocFiles = cls.findMdocs(
            dataPath, cls.getSetting(ctx, 'mdoc_pattern', otfType='tomo'))
        for fn in mdocFiles:
            name = os.path.basename(fn)
            if name not in mdocs and (m := TomoFiles.parseMdoc(fn)):
                mdocs[name] = m

        for name, m in sorted(mdocs.items()):
            if cls._isTiltSeries(m['angles']):
                key = 'tilt_mdocs'
            elif m['tilts'] <= 1 and os.path.exists(m['path'][:-len('.mdoc')]):
                # Mdoc of a single movie next to it (e.g. SerialEM SPA)
                key = 'movie_mdocs'
            else:  # e.g. a tilt series being acquired
                key = 'other_mdocs'
            info[key].append(f"{name} ({m['tilts']} tilts)")

        # Tilt series from the movie names (<TS>_<index>_<angle>...)
        for ts, movies in sorted(tf.moviesTs.items()):
            angles = []
            for fn in movies:
                if match := TomoFiles.MOVIE_REGEX.match(TomoFiles._stem(fn)):
                    angles.append(match.group('angle'))
            if cls._isTiltSeries(angles):
                info['tilt_movies'].append(f"{ts} ({len(movies)} movies)")
        info['movies'] = len(tf.movies)

        if info['images_pattern']:
            info['spa_images'] = len(glob(os.path.join(dataPath, info['images_pattern'])))
        return info

    @classmethod
    def decideType(cls, info, final=False):
        """ Decide the OTF type from the scanData info. Return (type, reason),
        with type None if the data is not conclusive yet (only when not final):
            - 'tomo' if there are tilt series, from mdoc files or from the
              names of the movies (at least DETECT_MIN_TILTS tilts over
              DETECT_MIN_TILT_RANGE degrees)
            - 'spa' if there are at least DETECT_MIN_SPA_IMAGES SPA images
              ('images_pattern'), or movies with their own mdoc file (e.g.
              written by SerialEM for SPA), and no tilt series.
        When final (e.g. waiting timed out), with partial data: 'tomo' if
        there are mdoc files and no SPA images, 'spa' if there are SPA images
        or other movies; None if there is no data at all. """
        def _examples(items):
            more = f" and {len(items) - 2} more" if len(items) > 2 else ''
            return ', '.join(items[:2]) + more

        if items := info['tilt_mdocs']:
            return 'tomo', f"tilt series mdoc files: {_examples(items)}"
        if items := info['tilt_movies']:
            return 'tomo', f"tilt series movies: {_examples(items)}"
        nSpa = info['spa_images']
        if nSpa >= cls.DETECT_MIN_SPA_IMAGES:
            return 'spa', (f"{nSpa} SPA images ({info['images_pattern']}) "
                           f"and no tilt series")
        if len(items := info['movie_mdocs']) >= cls.DETECT_MIN_SPA_IMAGES:
            return 'spa', (f"{len(items)} movies with their own mdoc file "
                           f"({_examples(items)}) and no tilt series")
        if not final:
            return None, None

        others = info['other_mdocs']
        if others and not nSpa:
            return 'tomo', (f"mdoc files without complete tilt series yet "
                            f"({_examples(others)}) and no SPA images")
        if nSpa or info['movies'] or info['movie_mdocs']:
            return 'spa', (f"{nSpa} SPA images, {info['movies']} movies, "
                           f"{len(info['movie_mdocs'])} movie mdocs and no "
                           f"tilt series")
        return None, f"no movies or mdoc files in {info['path']}"

    @classmethod
    def detectType(cls, ctx, log=print, timeout=None, sleep=None):
        """ Detect the OTF type ('spa' or 'tomo') from the session data (see
        scanData and decideType). If the data is not conclusive yet (e.g. the
        first tilt series is being acquired or there are only a few files),
        check again every 'detect_sleep' seconds, up to 'detect_timeout'
        seconds (settings, defaults DETECT_SLEEP and DETECT_TIMEOUT), and then
        decide with the data found. Raise an exception if there is no data.
        """
        if timeout is None:
            timeout = float(cls.getSetting(ctx, 'detect_timeout', cls.DETECT_TIMEOUT))
        if sleep is None:
            sleep = float(cls.getSetting(ctx, 'detect_sleep', cls.DETECT_SLEEP))
        deadline = time.time() + timeout

        while True:
            info = cls.scanData(ctx)
            final = time.time() >= deadline
            otfType, reason = cls.decideType(info, final=final)
            if otfType:
                waited = ' (after waiting for conclusive data)' if final else ''
                log(f"Detected {Color.bold(otfType)} OTF{waited}: {reason}")
                return otfType
            if final:
                raise Exception(f"Could not detect the OTF type: {reason}. Set "
                                f"'emwrap_otf' ('spa' or 'tomo') in the config "
                                f"or use --otf.")
            log(f"OTF type not detected yet in {info['path']} "
                f"({len(info['other_mdocs'])} mdocs without tilt series, "
                f"{len(info['movie_mdocs'])} movie mdocs, {info['movies']} "
                f"movies, {info['spa_images']} SPA images), "
                f"checking again in {sleep:g} seconds")
            time.sleep(min(sleep, max(0, deadline - time.time())))

    def setupJobs(self, jobs, ctx):
        """ Fill jobs params (jobtype -> params) with the session values. """
        raise NotImplementedError

    def customizeJobs(self, jobs, ctx):
        """ Hook for instance specific changes of the jobs params.
        It is called after setupJobs and before applying the config params. """
        pass

    def configJobParams(self, ctx):
        """ Return the jobs params from the config, from general to specific. """
        micConf = ctx['wf_conf'].get('microscopes', {}).get(ctx['microscope'], {})
        return [conf.get('job_params', {})
                for conf in [ctx['otf_conf'], ctx['wf_conf'], micConf]]

    def sessionInfo(self, jobIds):
        """ Extra keys for session.json (e.g. paths used by EMhub). """
        return {}

    def _linkData(self, rawPath):
        self._remove('data')
        os.symlink(rawPath, self.join('data'))
        self.log(f"Raw data: {rawPath}")

    def _remove(self, fn):
        if os.path.lexists(self.join(fn)):
            self.log(f"Removing: {Color.warn(fn)}")
            os.remove(self.join(fn))

    def _dumpJson(self, fn, obj):
        fullFn = self.join(fn)
        self.log(f"Creating file: {Color.warn(fullFn)}")
        with open(fullFn, 'w') as f:
            json.dump(obj, f, indent=4)
            f.write('\n')

    def _loadSession(self):
        with open(self.join('session.json')) as f:
            return json.load(f)

    @classmethod
    def getWorkflowTemplateFile(cls, workflow=None):
        """ Return the full path of the workflow template, either from a
        workflow id (emwrap config/workflows or its internal folder) or from a
        JSON file path. By default, cls.WORKFLOW is used. """
        workflow = workflow or cls.WORKFLOW
        if workflow.endswith('.json'):
            return os.path.abspath(os.path.expanduser(workflow))
        return ProcessingConfig.get_workflow_file(workflow)

    @classmethod
    def loadWorkflowTemplate(cls, workflow=None, source=None, log=print):
        """ Load the workflow template (see getWorkflowTemplateFile),
        logging the full path of the file it is loaded from. """
        workflowFile = cls.getWorkflowTemplateFile(workflow)
        source = f" ({source})" if source else ''
        log(f"Loading workflow template{source}: {Color.bold(workflowFile)}")
        if not os.path.exists(workflowFile):
            raise Exception(f"Workflow template not found: {workflowFile}")
        with open(workflowFile) as f:
            return json.load(f)

    # ------------------- Run and status ---------------------------------
    def _waitTable(self, starFn, tableName, sleep=30):
        """ Wait until the STAR file exists and has some rows in the table
        (or in any table if tableName is None). """
        self.log(f"Waiting for {tableName or 'any table'} in {starFn}")
        while True:
            try:
                with StarFile(self.join(starFn)) as sf:
                    tables = [tableName] if tableName else sf.getTableNames()
                    if any(sf.getTableSize(t) for t in tables):
                        return
            except Exception:
                pass
            time.sleep(sleep)

    def run(self):
        """ Run the OTF jobs (session.json steps), each one launched
        when its input has some data. """
        session = self._loadSession()
        project = ProjectManager(self.path)

        for step in self._getSteps(session):
            if wait := step['wait']:
                self._waitTable(*wait)
            project.runJob(step['job'])

    def _getSteps(self, session):
        """ Steps from session.json, or from STEPS for old projects. """
        return session.get('steps') or self._stepsFromJobs(session['jobs'])

    @classmethod
    def jobsFromSession(cls, session):
        """ All OTF job ids (from the steps), or from 'jobs' (one per type)
        for old projects. """
        if steps := session.get('steps'):
            return [s['job'] for s in steps]
        return list(session.get('jobs', {}).values())

    def _stepsFromWorkflow(self, workflow, idMap):
        """ Steps to run all the workflow jobs, in the workflow order.
        A job waits for its input (a STAR file of other workflow job in
        its params), for the table defined in STEPS or any table. """
        types = {j['jobid']: j['jobtype'] for j in workflow['jobs']}
        tables = {(jobType, inp[0], inp[1]): inp[2]
                  for jobType, inp in self.STEPS if inp}

        def _input(job):
            for value in job['params'].values():
                for token in str(value).split():
                    for otherId in idMap:
                        prefix = Path.rmslash(otherId) + '/'
                        if otherId != job['jobid'] and token.startswith(prefix):
                            starFn = token[len(prefix):]
                            if starFn.endswith('.star'):
                                table = tables.get((job['jobtype'], types[otherId], starFn))
                                return [os.path.join(idMap[otherId], starFn), table]
            return None

        # Keep the workflow order, but a job always after the job it waits for
        pending = [{'job': idMap[j['jobid']], 'wait': _input(j)} for j in workflow['jobs']]
        steps, launched = [], set()
        while pending:
            step = next((s for s in pending
                         if not s['wait'] or os.path.dirname(s['wait'][0]) in launched
                         or os.path.dirname(s['wait'][0]) not in idMap.values()),
                        pending[0])
            pending.remove(step)
            steps.append(step)
            launched.add(step['job'])
        return steps

    def _stepsFromJobs(self, jobIds):
        """ Steps to run (job and input to wait for) from STEPS. """
        return [{'job': jobIds[jobType],
                 'wait': [os.path.join(jobIds[inp[0]], inp[1]), inp[2]] if inp else None}
                for jobType, inp in self.STEPS]

    def isEmwrapProject(self):
        """ True if the OTF was created with emwrap workflows (session.json
        with 'jobs'), not with the old OTF (session.json only with paths). """
        return self.exists('session.json') and 'jobs' in self._loadSession()

    def stop(self, log=None):
        """ Stop the OTF processing: the OTF runner processes in this folder
        (emwrap.mix.otf --run, launching the jobs when their inputs are ready),
        the active jobs of the project, that are marked as Aborted, so they
        can be run again (continuing with their outputs), and any other process
        still running in the OTF folder (e.g. jobs of old OTF projects).
        Return the list of stopped processes pids and jobs ids. """
        import psutil

        log = log or self.log
        path = os.path.realpath(self.path)
        me = os.getpid()

        def _cwd(proc):
            cwd = proc.info['cwd']
            return os.path.realpath(cwd) if cwd else ''

        def _kill(proc):
            for p in proc.children(recursive=True) + [proc]:
                try:
                    p.kill()
                except psutil.NoSuchProcess:
                    pass

        runners = []
        for proc in psutil.process_iter(['pid', 'cmdline', 'cwd']):
            try:
                cmdline = ' '.join(proc.info['cmdline'] or [])
                if (proc.pid != me and 'emwrap.mix.otf' in cmdline
                        and '--run' in cmdline and _cwd(proc) == path):
                    _kill(proc)
                    runners.append(proc.pid)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        if runners:
            log(f"Stopped OTF runner processes: {runners}")

        jobs = []
        if self.isEmwrapProject():
            project = ProjectManager(self.path)
            project.update()
            for jobId in self.jobsFromSession(self._loadSession()):
                try:
                    project.stopJob(jobId)
                    jobs.append(jobId)
                except Exception:  # not running
                    pass
        if jobs:
            log(f"Stopped OTF jobs: {jobs}")

        # Other processing programs still running in the OTF folder (e.g.
        # jobs of old OTF projects, not created with emwrap workflows), but
        # not other processes there (e.g. user shells)
        others = []
        programs = ('emw', 'emwrap', 'relion')
        for proc in psutil.process_iter(['pid', 'cwd', 'cmdline']):
            try:
                cwd = _cwd(proc)
                cmdline = ' '.join(proc.info['cmdline'] or [])
                if (proc.pid != me and proc.pid not in runners
                        and (cwd == path or cwd.startswith(path + os.sep))
                        and any(p in cmdline for p in programs)):
                    _kill(proc)
                    others.append(proc.pid)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        if others:
            log(f"Stopped other processes in the OTF folder: {others}")

        return runners + others, jobs

    def status(self):
        def _log(logFn):
            msg = 'missing'
            if os.path.exists(logFn):
                s = os.stat(logFn)
                msg = f"{Pretty.size(s.st_size)}, {Pretty.elapsed(s.st_mtime)}"
            return f"{logFn} ({msg})"

        def _check_starfile(starFn, tableName):
            if not os.path.exists(starFn):
                color = Color.red
                msg = 'missing'
            else:
                with StarFile(starFn) as sf:
                    if tableName in sf.getTableNames():
                        n = sf.getTableSize(tableName)
                    else:
                        n = 0
                color = Color.green if n else Color.cyan
                msg = f"{n} items"
            return starFn, color(msg)

        session = self._loadSession()
        for jobType, outputs in self.OUTPUTS.items():
            if jobType not in session['jobs']:
                continue
            runDir = self.join(session['jobs'][jobType])
            starMsgs = [_check_starfile(os.path.join(runDir, starFn), table)
                        for starFn, table in outputs]
            runOut = _log(os.path.join(runDir, 'run.out'))
            runErr = _log(os.path.join(runDir, 'run.err'))
            print(f"- {Color.bold(jobType): <20}")
            for starFn, msg in starMsgs:
                print(f"   {starFn:<35} {msg:<20}")
            print(f"   {runOut:<40}\n"
                  f"   {runErr:<40}")

    # ------------------- Class selection -----------------------------
    @staticmethod
    def getClass(name, types=None):
        """ Return the OTF class from a type ('spa', 'tomo', mapped with
        types or OTF_TYPES) or from a 'module.Class' string. """
        types = types or OTF_TYPES
        if name in types:
            return types[name]
        moduleName, className = name.rsplit('.', 1)
        return getattr(importlib.import_module(moduleName), className)

    @classmethod
    def classFromSession(cls, session, sconfig, resources, types=None, log=print):
        """ Return the OTF class for the EMhub session, from the workflow
        config 'emwrap_otf': a type ('spa', 'tomo'), a 'module.Class' string,
        'auto' (default) to detect the type from the data (see detectType),
        or a dict type -> class (e.g. {"spa": "my_otf.MySpaOTF"}) to use
        with the detected type. """
        ctx = cls.sessionContext(session, sconfig, resources)
        name = ctx['wf_conf'].get('emwrap_otf') or 'auto'
        classes = {}
        if isinstance(name, dict):
            classes, name = name, 'auto'
        if name == 'auto':
            name = cls.detectType(ctx, log=log)
            name = classes.get(name, name)
        return cls.getClass(name, types=types)

    @classmethod
    def fromSession(cls, path, sessionJson=None, session=None, sconfig=None,
                    resources=None, log=print):
        """ Create the OTF instance from the session.json in the path
        or from the EMhub session config (see classFromSession, the type
        detection is logged with log). """
        if session is not None:
            return cls.classFromSession(session, sconfig, resources, log=log)(path)
        with open(sessionJson or os.path.join(path, 'session.json')) as f:
            name = json.load(f).get('otf_type') or 'spa'
        return cls.getClass(name)(path)


class SpaOTF(OTF):
    """ Single-particle On-The-Fly processing of an EMhub session.

    The project is created from the 'spa-otf' workflow template
    (config/workflows/internal/spa-otf.json) with the following jobs:
        - emw-import-movies: import movies while they are acquired
        - emw-preprocessing: MotionCor, ctffind, crYOLO and extraction in batches
        - emw-rln2d: Relion 2D classification in batches
    Jobs are run through the ProjectManager, so they are launched with the
    central emwrap launcher (emh-tomo --launch) and use the programs
    defined in EMWRAP_CONFIG['programs'].

    Settings (from the workflow or microscope config):
        motioncor_patches: patches in the shortest dimension (default 5),
            the other one keeps the image ratio (e.g. '5 5' or '7 5')
        gain_flip, gain_rot: MotionCor -FlipGain and -RotGain values
            (template default is used if not set)
    An MRC gain of half or twice the movie size (e.g. counting gain with
    super-resolution movies) is resized to '<gain>_x2.mrc' or
    '<gain>_bin2.mrc' in the project folder; other sizes fail the creation.
        eer_fractions: fractions to group EER frames (default 40), written
            to fmint.txt and passed with -FmIntFile. The session dose is
            used as the dose per raw (EER) frame.
    These are merged into 'motioncor.extra_args', so setting this param in
    the config job_params would replace them.
    """
    TYPE = 'spa'
    WORKFLOW = 'spa-otf'
    IMPORT = 'emw-import-movies'
    PREPROCESSING = 'emw-preprocessing'
    CLASS2D = 'emw-rln2d'
    REQUIRED_JOBS = [IMPORT, PREPROCESSING]

    STEPS = [
        (IMPORT, None),
        (PREPROCESSING, (IMPORT, 'movies.star', 'movies')),
        (CLASS2D, (PREPROCESSING, 'particles.star', 'particles'))
    ]
    OUTPUTS = {
        IMPORT: [('movies.star', 'movies')],
        PREPROCESSING: [('micrographs.star', 'micrographs'),
                        ('coordinates.star', 'coordinates'),
                        ('particles.star', 'particles')],
    }

    def setupJobs(self, jobs, ctx):
        acq = ctx['acq']
        if not (images_pattern := self.getSetting(ctx, 'images_pattern')):
            raise Exception("Missing 'images_pattern' setting for the SPA OTF")
        input_movies = os.path.join('data', images_pattern)

        if movies := glob(self.join(input_movies)):
            first = movies[0]
            ctx['dims'] = Image.get_dimensions(first)
            self.log(f"Dimensions from: {first}: {ctx['dims']}")
        else:
            raise Exception(f"There are not movies in: {input_movies}")

        self._matchGain(ctx)
        self._setupMotioncor(jobs[self.PREPROCESSING], ctx, first)

        jobs[self.IMPORT].update({
            'in_movies': input_movies,
            'acq.gain': acq['gain'] or '',
            'acq.pixel_size': acq['pixel_size'],
            'acq.voltage': acq.get('voltage', 300),
            'acq.cs': acq.get('cs', 2.7),
            'acq.dose': acq['dose']
        })

        # crYOLO model selected when creating the session
        if cryolo_model := ctx['otf'].get('cryolo_model'):
            jobs[self.PREPROCESSING]['picking.model'] = cryolo_model

    def _matchGain(self, ctx):
        """ Use a gain with the movie size, since MotionCor applies the gain
        before binning (-FtBin). An MRC gain of half the movie size (e.g. a
        counting gain with super-resolution K3 movies) is upsampled 2x, and
        one of twice the movie size is binned 2x, into the project folder.
        With 'gain_rot' 1 or 3 (90 or 270 degrees) the gain X and Y are
        swapped with respect to the movies. Other sizes raise an exception,
        so the OTF fails at creation instead of in every MotionCor batch. """
        gain = ctx['acq']['gain']
        if not gain:
            return
        gx, gy = Image.get_dimensions(gain)[:2]
        mx, my = ctx['dims'][:2]
        if int(self.getSetting(ctx, 'gain_rot', 0) or 0) % 2:
            mx, my = my, mx
        if (gx, gy) == (mx, my):
            return
        isMrc = gain.lower().endswith('.mrc')
        for factor, label, suffix in [(2, 'half', 'x2'), (0.5, 'twice', 'bin2')]:
            if isMrc and (gx * factor, gy * factor) == (mx, my):
                base, ext = os.path.splitext(os.path.basename(gain))
                newGain = self.join(f"{base}_{suffix}{ext}")
                self.log(f"Gain {gx}x{gy} is {label} the movies size "
                         f"{mx}x{my}, creating: {Color.warn(newGain)}")
                self.resizeGain(gain, newGain, factor)
                ctx['acq']['gain'] = newGain
                return
        raise Exception(
            f"Gain size {gx}x{gy} does not match the movies size {mx}x{my}"
            f"{'' if isMrc else ' (only MRC gains are resized)'}: "
            f"{os.path.basename(gain)}. Only 2x or 0.5x MRC gains are "
            f"resized, check the gain or the 'gain_pattern' setting.")

    @staticmethod
    def resizeGain(inputFn, outputFn, factor):
        """ Write the gain (MRC) resized by factor 2 (each pixel repeated
        2x2) or 0.5 (mean of each 2x2 block). """
        import numpy as np
        import mrcfile
        with mrcfile.open(inputFn, permissive=True) as mrc:
            data = np.asarray(mrc.data, dtype=np.float32)
            voxel = mrc.voxel_size
        if factor == 2:
            out = np.repeat(np.repeat(data, 2, axis=-1), 2, axis=-2)
        elif factor == 0.5:
            y, x = data.shape[-2:]
            out = data.reshape(y // 2, 2, x // 2, 2).mean(axis=(1, 3))
        else:
            raise Exception(f"Unsupported gain resize factor: {factor}")
        tmp = outputFn + '.tmp'
        with mrcfile.new(tmp, overwrite=True) as mrc:
            mrc.set_data(out.astype(np.float32))
            if voxel.x:
                mrc.voxel_size = (voxel.x / factor, voxel.y / factor, voxel.z)
        os.replace(tmp, outputFn)

    def _setupMotioncor(self, pp, ctx, firstMovie):
        """ MotionCor params that depend on the data and the microscope
        settings (see SpaOTF doc). """
        pp['motioncor.patch'] = self.getPatches(
            ctx['dims'], int(self.getSetting(ctx, 'motioncor_patches', 5)))

        mcArgs = {}
        for setting, arg in [('gain_flip', '-FlipGain'), ('gain_rot', '-RotGain')]:
            if (value := self.getSetting(ctx, setting)) is not None:
                mcArgs[arg] = value

        self._remove('fmint.txt')
        if firstMovie.lower().endswith('.eer'):
            fractions = int(self.getSetting(ctx, 'eer_fractions', 40))
            fmint = self.join('fmint.txt')
            self.log(f"Creating file: {Color.warn(fmint)} ({fractions} fractions)")
            self.writeFmIntFile(fmint, ctx['dims'][2], fractions, ctx['acq']['dose'])
            # Absolute path, since MotionCor runs from the batch folder
            mcArgs['-FmIntFile'] = os.path.abspath(fmint)

        if mcArgs:
            args = Args.fromString(pp.get('motioncor.extra_args') or '')
            args.update(mcArgs)
            pp['motioncor.extra_args'] = ' '.join(args.toList())

    @staticmethod
    def getPatches(dims, n=5):
        """ MotionCor patches ('X Y'), with n patches in the shortest
        dimension and the same ratio for the other one,
        e.g. '5 5' for 4096x4096 or '7 5' for 5760x4092. """
        x, y = dims[:2]
        m = max(n, round(n * max(x, y) / min(x, y)))
        return f"{m} {n}" if x >= y else f"{n} {m}"

    @staticmethod
    def writeFmIntFile(fn, nframes, fractions, dose):
        """ Write the MotionCor FmIntFile to group the EER frames into
        the given number of fractions. Each line is: <raw frames>
        <raw frames per fraction> <dose per raw frame>. The remaining
        frames are added to the last fraction. """
        group = max(1, nframes // fractions)
        ngroups = nframes // group
        rest = nframes % group
        lines = [(group * (ngroups - 1), group)] if ngroups > 1 else []
        lines.append((group + rest, group + rest))
        with open(fn, 'w') as f:
            for frames, size in lines:
                f.write(f"{frames:>8} {size:>5} {dose}\n")

    def sessionInfo(self, jobIds):
        ppId = jobIds[self.PREPROCESSING]
        return {
            "movies": f"{jobIds[self.IMPORT]}/movies.star",
            "micrographs": f"{ppId}/micrographs.star",
            "coordinates": f"{ppId}/coordinates.star",
            "classes2d": jobIds.get(self.CLASS2D, ''),
        }


class TomoOTF(OTF):
    """ Tomography On-The-Fly processing of an EMhub session.

    The project is created from the 'tomo-otf' workflow template
    (config/workflows/internal/tomo-otf.json) with the following jobs:
        - emw-import-ts: import tilt series (from mdoc files) while acquired
        - emw-warp-otf: Warp motion/CTF, alignment and reconstruction
        - emw-aretomo3: AreTomo3 motion/CTF, alignment and reconstruction
    Both processing jobs use the imported tilt series as input and monitor
    it for new tilt series (with their 'input_timeout' param).

    Settings (from the workflow or microscope config, 'tomo' settings,
    e.g. conf['tomo']['images_pattern'], take precedence):
        mdoc_pattern: pattern of mdoc files, relative to the data folder
            (default: first of MDOC_PATTERNS with files)
        tilt_images: frames folder, relative to the data folder. If not set,
            it is the folder of the 'tomo' images_pattern (the generic one is
            for SPA) or the folder of the first mdoc SubFramePath found.
        tilt_axis_angle: nominal tilt axis angle
    """
    TYPE = 'tomo'
    WORKFLOW = 'tomo-otf'
    IMPORT = 'emw-import-ts'
    WARP = 'emw-warp-otf'
    ARETOMO3 = 'emw-aretomo3'
    REQUIRED_JOBS = [IMPORT]

    STEPS = [
        (IMPORT, None),
        (WARP, (IMPORT, 'tilt_series.star', 'global')),
        (ARETOMO3, (IMPORT, 'tilt_series.star', 'global'))
    ]
    OUTPUTS = {
        IMPORT: [('tilt_series.star', 'global')],
        WARP: [('aligned_tilt_series.star', 'global'),
               ('tomograms.star', 'global')],
        ARETOMO3: [('aligned_tilt_series.star', 'global'),
                   ('tomograms.star', 'global')],
    }

    def setupJobs(self, jobs, ctx):
        acq = ctx['acq']
        pattern, mdocs = self.findMdocs(self.join('data'),
                                        self.getSetting(ctx, 'mdoc_pattern'))
        mdoc_files = os.path.join('data', pattern)
        if not mdocs:
            raise Exception(f"There are not mdoc files in: {mdoc_files}")
        tilt_images = os.path.join('data', self._tiltImagesFolder(ctx, mdocs))
        self.log(f"Mdoc files: {mdoc_files}, tilt images: {tilt_images}")

        importParams = {
            'mdoc_files': mdoc_files,
            'tilt_images': tilt_images,
            'acq.gain': acq['gain'] or '',
            'acq.pixel_size': acq['pixel_size'],
            'acq.voltage': acq.get('voltage', 300),
            'acq.cs': acq.get('cs', 2.7),
            'acq.total_dose': acq['dose']
        }
        jobs[self.IMPORT].update(importParams)

        if tilt_axis := self.getSetting(ctx, 'tilt_axis_angle'):
            jobs[self.IMPORT]['tilt_axis_angle'] = tilt_axis
            # AreTomo3 TiltAxis is '<angle> <refine_flag>'
            if at3 := jobs.get(self.ARETOMO3):
                refine = (at3.get('aretomo3.TiltAxis') or '').split()[1:] or ['0']
                at3['aretomo3.TiltAxis'] = f"{tilt_axis} {refine[0]}"

    def _tiltImagesFolder(self, ctx, mdocs):
        """ Tilt images folder, relative to the data folder
        (see 'tilt_images' setting in the class doc). """
        if (folder := self.getSetting(ctx, 'tilt_images')) is not None:
            return folder
        if pattern := self.getSetting(ctx, 'images_pattern', generic=False):
            return os.path.dirname(pattern)

        dataPath = self.join('data')
        for mdocFn in mdocs[:5]:
            try:
                zvalues = Mdoc.parse(mdocFn).zvalues
            except Exception:
                continue
            if not zvalues or not (frame := Mdoc.getSubFrameBase(zvalues[0][1])):
                continue
            # Frames are usually next to the mdoc or in a subfolder
            for p in [os.path.dirname(mdocFn), dataPath]:
                for d in [p, os.path.join(p, '*'), os.path.join(p, '**')]:
                    if found := glob(os.path.join(d, frame), recursive=True):
                        folder = os.path.relpath(os.path.dirname(found[0]), dataPath)
                        return '' if folder == '.' else folder
        raise Exception("Tilt images not found, set the 'tilt_images' or "
                        "the 'tomo' 'images_pattern' settings")

    def sessionInfo(self, jobIds):
        return {
            "tilt_series": f"{jobIds[self.IMPORT]}/tilt_series.star",
            "tomograms_warp": f"{jobIds[self.WARP]}/tomograms.star" if self.WARP in jobIds else '',
            "tomograms_aretomo3": f"{jobIds[self.ARETOMO3]}/tomograms.star" if self.ARETOMO3 in jobIds else '',
        }


OTF_TYPES = {c.TYPE: c for c in [SpaOTF, TomoOTF]}


def main():
    p = argparse.ArgumentParser()
    g = p.add_mutually_exclusive_group()
    g.add_argument('--create', '-c', metavar='SESSION_ID',
                   help="Create new OTF project, previous files will be cleaned.")
    g.add_argument('--run', '-r', action='store_true')
    g.add_argument('--status', '-s', action='store_true')
    g.add_argument('--stop', action='store_true',
                   help="Stop the OTF runner and the running jobs.")
    g.add_argument('--detect', metavar='DATA_FOLDER',
                   help="Print the OTF type ('spa' or 'tomo') detected from "
                        "the data folder and the files found, without "
                        "waiting (use --images-pattern for the SPA images).")
    p.add_argument('--images-pattern', metavar='PATTERN',
                   help="SPA images pattern, relative to the data folder, "
                        "used with --detect.")
    p.add_argument('--otf', metavar='TYPE_OR_CLASS',
                   help="OTF type ('spa', 'tomo') or 'module.Class' to "
                        "create the project. By default, it is taken from "
                        "the workflow config ('emwrap_otf') or detected "
                        "from the session data (mdoc files for 'tomo').")
    p.add_argument('--workflow', '-w', metavar='ID_OR_JSON',
                   help="Workflow template used to create the project (with "
                        "--create): a workflow id (from emwrap config/workflows) "
                        "or a JSON file. By default, it is taken from the "
                        "workflow config ('emwrap_workflow') or the OTF type "
                        "default (e.g. 'spa-otf').")

    args = p.parse_args()
    path = os.getcwd()

    if args.create:
        # This option required that emhub client is properly configured
        from emhub.client import open_client
        with open_client() as dc:
            session = dc.get_session(int(args.create))
            sconfig = dc.get_config('sessions')
            resources = dc.get('resources').json()
        if args.otf:
            otf = OTF.getClass(args.otf)(path)
        else:
            otf = OTF.fromSession(path, session=session, sconfig=sconfig,
                                  resources=resources)
        otf.create(session, sconfig, resources, workflow=args.workflow)

    elif args.run:
        OTF.fromSession(path).run()

    elif args.status:
        OTF.fromSession(path).status()

    elif args.stop:
        OTF.fromSession(path).stop()

    elif args.detect:
        conf = {'images_pattern': args.images_pattern} if args.images_pattern else {}
        ctx = {'raw': {'path': os.path.abspath(args.detect)},
               'wf_conf': conf, 'conf_acq': {}}
        info = OTF.scanData(ctx)
        for k, v in info.items():
            print(f"{k:>15}: {v}")
        otfType, reason = OTF.decideType(info)
        if otfType is None:
            otfType, reason = OTF.decideType(info, final=True)
            reason = f"not conclusive yet, after waiting: {reason}"
        print(f"\nDetected: {Color.bold(str(otfType))} ({reason})")


if __name__ == '__main__':
    main()
