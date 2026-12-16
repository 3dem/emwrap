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

import filecmp
import os
import re
import json
import shutil
import sys
from pprint import pprint

from emtools.utils import Pretty, Color, Path

# Location of this file: <code_root>/emwrap/base/config.py
# The built-in configuration ships with the code, in <code_root>/config:
# emwrap_config.json (jobs and packages), forms, workflows and the scripts
# templates. It is never written by the code.
_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
_CODE_DIR = os.path.dirname(os.path.dirname(_BASE_DIR))
_DEFAULT_CONFIG_DIR = os.path.join(_CODE_DIR, 'config')
_DEFAULT_FORMS_DIR = os.path.join(_DEFAULT_CONFIG_DIR, 'forms')
_DEFAULT_WORKFLOWS_DIR = os.path.join(_DEFAULT_CONFIG_DIR, 'workflows')
# Workflows used by the code (OTF: spa-otf, tomo-otf) and the tests, not
# offered to users: get_workflows() does not list them
_INTERNAL_WORKFLOWS_DIR = os.path.join(_DEFAULT_WORKFLOWS_DIR, 'internal')
_DEFAULT_SCRIPTS_TEMPLATES_DIR = os.path.join(_DEFAULT_CONFIG_DIR, 'scripts')
# Name of the config file, the same in the built-in and site folders
CONFIG_FILE_NAME = 'emwrap_config.json'
_BUILTIN_CONFIG_FILE = os.path.join(_DEFAULT_CONFIG_DIR, CONFIG_FILE_NAME)

BUILTIN = 'builtin'
SITE = 'site'

# $NAME or ${NAME} (not $1 or other shell positional/special parameters)
_VAR_RE = re.compile(r'\$(?:\{([A-Za-z_]\w*)\}|([A-Za-z_]\w*))')


def _load_json(path):
    """ Load a JSON file, raising an error with the file, line and column
    when it does not parse (no fallback to other versions of the file).
    The config files are written atomically (Path.writeJsonAtomic), so
    there is no need for Path.readConsistent, which would retry (and wait)
    on every read of a broken file. """
    with open(path) as f:
        try:
            return json.load(f)
        except json.JSONDecodeError as e:
            raise Exception(f"Invalid JSON in {path}: {e}")


class ProcessingConfig:
    """ EMwrap configuration, from two layers with the same format
    (emwrap_config.json):

    - builtin: <code_root>/config/emwrap_config.json (jobs and packages),
      plus the forms and workflows folders next to it.
    - site: the file in the EMWRAP_CONFIG environment variable (queues,
      programs, settings and extra or overridden jobs), plus the 'forms'
      and 'workflows' folders next to it. EMWRAP_CONFIG can still be an
      inline JSON (deprecated): then there is no site folder.

    The site file is reloaded when it changes (no restart needed), see
    _get_config(). The merge rules are in _merge().
    """
    # Default prefix for running emwrap job modules (see emh --launch).
    DEFAULT_EMWRAP_LAUNCHER = 'emh --launch'
    # {gpu_line} of a queue template without its own 'gpu_line' (LSF; plus
    # '#BSUB -R <gpu_type>' when a GPU type is chosen)
    DEFAULT_GPU_LINE = '#BSUB -gpu "num={gpus}/host:mode=shared{mig}"'

    # Site layer: the config loaded from EMWRAP_CONFIG (variables expanded).
    # Tests can patch it with a dict, which is then used as it is.
    _config = None
    _config_loaded = None  # the dict loaded from EMWRAP_CONFIG
    _config_sig = None  # signature of the site file (or 'inline')
    _builtin = None
    _builtin_sig = None
    _merged = None
    _merged_key = None
    _origins = {}
    _unresolved = set()

    # ------------------- Layers loading and merging ---------------------
    @classmethod
    def get_site_config_file(cls):
        """ Path of the site config file (EMWRAP_CONFIG), None if the
        variable is not set or contains an inline JSON. """
        value = os.environ.get('EMWRAP_CONFIG', '').strip()
        if not value or value.startswith('{'):
            return None
        return os.path.abspath(os.path.expanduser(value))

    @classmethod
    def is_inline_config(cls):
        """ True if EMWRAP_CONFIG contains an inline JSON (deprecated). """
        return os.environ.get('EMWRAP_CONFIG', '').strip().startswith('{')

    @classmethod
    def get_site_dir(cls):
        """ Site config folder: the folder of the site config file. None
        without a site file (inline or unset EMWRAP_CONFIG). """
        if site_file := cls.get_site_config_file():
            return os.path.dirname(site_file)
        return None

    @classmethod
    def _site_subdir(cls, name):
        site_dir = cls.get_site_dir()
        return os.path.join(site_dir, name) if site_dir else None

    @classmethod
    def get_site_forms_dir(cls):
        return cls._site_subdir('forms')

    @classmethod
    def get_site_workflows_dir(cls):
        return cls._site_subdir('workflows')

    @classmethod
    def get_site_scripts_dir(cls):
        return cls._site_subdir('scripts')

    @classmethod
    def _expand(cls, value, variables):
        """ Expand $VAR and ${VAR} in the strings of value, from variables
        (e.g. CONFIG_DIR) or the environment. Unknown ones are left as they
        are and recorded in cls._unresolved. """
        if isinstance(value, dict):
            return {k: cls._expand(v, variables) for k, v in value.items()}
        if isinstance(value, list):
            return [cls._expand(v, variables) for v in value]
        if isinstance(value, str) and '$' in value:
            def _repl(m):
                name = m.group(1) or m.group(2)
                if name in variables:
                    return variables[name]
                if name in os.environ:
                    return os.environ[name]
                cls._unresolved.add(name)
                return m.group(0)
            return _VAR_RE.sub(_repl, value)
        return value

    @classmethod
    def _load_builtin(cls):
        sig = Path.signature(_BUILTIN_CONFIG_FILE)
        if cls._builtin is None or sig != cls._builtin_sig:
            cls._builtin = _load_json(_BUILTIN_CONFIG_FILE)
            cls._builtin_sig = sig
        return cls._builtin

    @classmethod
    def _load_site(cls):
        """ Return the site config, (re)loading it when EMWRAP_CONFIG or
        its file changed. A file that does not exist or does not parse
        raises an error, every time until it is fixed. """
        if cls._config is not None and cls._config is not cls._config_loaded:
            return cls._config  # Set from outside (e.g. tests)

        site_file = cls.get_site_config_file()
        if site_file:
            # (inode, size, mtime_ns), revalidated with the server on NFS
            sig = Path.signature(site_file)
            if sig is None:
                cls._config = cls._config_loaded = None
                raise Exception(f"EMWRAP_CONFIG file not found: {site_file}")
            if cls._config is None or sig != cls._config_sig:
                cls._config = cls._config_loaded = None
                cls._unresolved = set()
                site_dir = os.path.dirname(site_file)
                variables = {'CONFIG_DIR': site_dir,
                             'SITE_SCRIPTS': os.path.join(site_dir, 'scripts')}
                config = cls._expand(_load_json(site_file), variables)
                cls._config = cls._config_loaded = config
                cls._config_sig = sig
        elif cls._config is None or cls._config_sig != 'inline':
            # Inline JSON (deprecated, already expanded by bash) or unset:
            # loaded once, changing it needs a restart
            value = os.environ.get('EMWRAP_CONFIG', '').strip() or '{}'
            try:
                config = json.loads(value)
            except json.JSONDecodeError as e:
                raise Exception(f"Invalid JSON in EMWRAP_CONFIG: {e}")
            cls._config = cls._config_loaded = config
            cls._config_sig = 'inline'

        return cls._config

    @classmethod
    def _merge(cls, builtin, site):
        """ Merge the site config into the built-in one:
        - jobs: per job id, a site entry is merged into the built-in one
          (e.g. {"visible": false} hides it), null removes it.
        - packages: by name, 'prefixes' appended.
        - programs: per name, the site entry replaces the built-in one.
        - queues and other keys: the site value replaces the built-in one.
        Also sets cls._origins: {section: {name: 'builtin'|'site'|'builtin+site'}}.
        """
        merged = dict(builtin)
        origins = {}

        def _origin(section, name, layer):
            sorigins = origins.setdefault(section, {})
            old = sorigins.get(name)
            sorigins[name] = layer if not old or old == layer else f'{old}+{layer}'

        for section in ('jobs', 'programs'):
            for name in builtin.get(section) or {}:
                _origin(section, name, BUILTIN)
        for p in builtin.get('packages') or []:
            _origin('packages', p['name'], BUILTIN)

        for key, value in site.items():
            if key == 'jobs':
                jobs = {k: dict(v) for k, v in (builtin.get('jobs') or {}).items()}
                for name, conf in (value or {}).items():
                    if conf is None:
                        jobs.pop(name, None)
                        origins.get('jobs', {}).pop(name, None)
                    else:
                        jobs[name] = {**jobs.get(name, {}), **conf}
                        _origin('jobs', name, SITE)
                merged['jobs'] = jobs
            elif key == 'packages':
                packages = [dict(p) for p in builtin.get('packages') or []]
                byName = {p['name']: p for p in packages}
                for p in value or []:
                    if old := byName.get(p['name']):
                        prefixes = old.get('prefixes', []) + p.get('prefixes', [])
                        old.update(p)
                        if prefixes:
                            old['prefixes'] = prefixes
                    else:
                        packages.append(dict(p))
                    _origin('packages', p['name'], SITE)
                merged['packages'] = packages
            elif key == 'programs':
                merged['programs'] = {**(builtin.get('programs') or {}), **(value or {})}
                for name in value or {}:
                    _origin('programs', name, SITE)
            else:
                merged[key] = value

        for q in merged.get('queues') or []:
            _origin('queues', q.get('name'), SITE)

        cls._origins = origins
        return merged

    @classmethod
    def _get_config(cls, key='', default=None):
        """ Return the merged config (or one of its keys). The layers are
        reloaded when their files change, the merge is cached. """
        builtin = cls._load_builtin()
        site = cls._load_site()
        # The merge is cached for the same layer dicts (kept referenced in
        # _merged_key, so their ids are not reused by new dicts)
        mkey = cls._merged_key
        if cls._merged is None or not mkey or mkey[0] is not builtin or mkey[1] is not site:
            cls._merged = cls._merge(builtin, site)
            cls._merged_key = (builtin, site)
        config = cls._merged
        return config.get(key, default or {}) if key else config

    @classmethod
    def get_origin(cls, section, name):
        """ Layer of a jobs/programs/packages/queues entry: 'builtin',
        'site' or 'builtin+site' (a site override of a built-in entry). """
        cls._get_config()
        return cls._origins.get(section, {}).get(name)

    @classmethod
    def get_unresolved_variables(cls):
        """ Variables of the site config not found when expanding it. """
        cls._get_config()
        return sorted(cls._unresolved)

    @classmethod
    def get_builtin_config(cls):
        """ The built-in layer (code's emwrap_config.json). """
        return cls._load_builtin()

    @classmethod
    def get_site_config(cls):
        """ The site layer (EMWRAP_CONFIG file or inline JSON), with its
        variables expanded. """
        return cls._load_site()

    @classmethod
    def get_layers(cls):
        """ Description of the config layers: name, file (None for an inline
        or unset site config) and the site folders. """
        site_file = cls.get_site_config_file()
        return [
            {'layer': BUILTIN, 'file': _BUILTIN_CONFIG_FILE,
             'forms': cls.get_forms_dir(), 'workflows': cls.get_workflows_dir()},
            {'layer': SITE, 'file': site_file,
             'inline': cls.is_inline_config(),
             'forms': cls.get_site_forms_dir(),
             'workflows': cls.get_site_workflows_dir(),
             'scripts': cls.get_site_scripts_dir()},
        ]

    @classmethod
    def export_inline_config(cls, path):
        """ Write the inline JSON of EMWRAP_CONFIG (deprecated) to a site
        config file (migration helper). Absolute paths inside the folder of
        the new file are written with ${SITE_SCRIPTS} (its 'scripts'
        folder) or ${CONFIG_DIR}. The file must not exist. """
        if not cls.is_inline_config():
            raise Exception("EMWRAP_CONFIG does not contain an inline JSON "
                            "to export.")
        path = os.path.abspath(os.path.expanduser(path))
        if os.path.exists(path):
            raise Exception(f"File already exists: {path}")
        config = json.loads(os.environ['EMWRAP_CONFIG'])
        config_dir = os.path.dirname(path)
        prefixes = [(os.path.join(config_dir, 'scripts') + os.sep, '${SITE_SCRIPTS}/'),
                    (config_dir + os.sep, '${CONFIG_DIR}/')]

        def _vars(value):
            if isinstance(value, dict):
                return {k: _vars(v) for k, v in value.items()}
            if isinstance(value, list):
                return [_vars(v) for v in value]
            if isinstance(value, str):
                for prefix, var in prefixes:
                    value = value.replace(prefix, var)
            return value

        os.makedirs(config_dir, exist_ok=True)
        Path.writeJsonAtomic(path, _vars(config))
        return path

    @classmethod
    def get_jobs(cls):
        return cls._get_config('jobs')

    @classmethod
    def get_programs(cls):
        return cls._get_config('programs')

    @classmethod
    def get_program(cls, name):
        """ Return the configuration of a program from EMWRAP_CONFIG['programs'],
        e.g. {'launcher': '...', 'version': 5} (empty dict if not defined). """
        return cls.get_programs().get(name, {})

    @classmethod
    def get_scratch_dir(cls):
        return cls._get_config().get('scratch')

    @classmethod
    def validate_paths(cls):
        """ Return whether job paths outside the project folder (e.g. models,
        scratch or launcher scripts) must exist on the machine validating the
        job (EMWRAP_CONFIG['validate_paths'], True by default). Set it to false
        when jobs run on compute nodes with paths not visible on the server.
        Paths inside the project folder are always validated. """
        return bool(cls._get_config().get('validate_paths', True))

    @classmethod
    def get_projects_root(cls):
        """ Folder where the processing projects are usually created
        (EMWRAP_CONFIG['projects_root'], ~ expanded), e.g. the root of the
        folder browser when creating a project. None if it is not defined
        or is not an existing folder. """
        root = cls._get_config().get('projects_root')
        if not root:
            return None
        root = os.path.abspath(os.path.expanduser(str(root)))
        return root if os.path.isdir(root) else None

    @classmethod
    def get_testdata_path(cls, name, validate=False):
        from emwrap.tests.test_data import TestData
        return TestData.get_dataset_path(name, validate=validate)

    @classmethod
    def get_packages(cls):
        return cls._get_config('packages', [])

    @classmethod
    def get_queues(cls):
        return cls._get_config('queues')

    @classmethod
    def get_queues_dict(cls):
        return {q['name']: q for q in cls.get_queues()}

    @classmethod
    def get_queue(cls, queue_name):
        return cls.get_queues_dict().get(queue_name, None)

    @classmethod
    def get_job_aliases(cls):
        """ Job types merged into another one: {old type: new type}
        ('job_aliases' of the config, see get_job_type). """
        return cls._get_config('job_aliases')

    @classmethod
    def get_job_type(cls, jobtype):
        """ Return the job type that handles this one: the same type or,
        for a type that was merged into another one, that other type
        ('job_aliases' of the config: {old type: type that replaces it};
        jobs saved with the old type keep it and their folder, new jobs
        are created with the new one). """
        return cls.get_job_aliases().get(jobtype, jobtype)

    @classmethod
    def get_job_conf(cls, jobtype):
        return cls.get_jobs().get(cls.get_job_type(jobtype))

    @classmethod
    def is_job_visible(cls, jobtype):
        """Return whether a job appears in the processing menu (default: True)."""
        job_conf = cls.get_job_conf(jobtype) or {}
        return job_conf.get('visible', True)

    @classmethod
    def get_forms_dir(cls):
        """Return the built-in forms directory, shipped alongside the code."""
        return _DEFAULT_FORMS_DIR

    @classmethod
    def get_job_form_file(cls, jobtype):
        """ Form of a job type (or of the type it was merged into, see
        get_job_type): from the site forms folder if it is there (a site
        job, or an override of a built-in form), else built-in. """
        fn = f'{cls.get_job_type(jobtype)}.json'
        if site_dir := cls.get_site_forms_dir():
            site_file = os.path.join(site_dir, fn)
            if os.path.exists(site_file):
                return site_file
        return os.path.join(cls.get_forms_dir(), fn)

    @classmethod
    def get_job_form(cls, jobtype):
        if cls.get_job_type(jobtype) in cls.get_jobs():
            jsonFile = cls.get_job_form_file(jobtype)
            if os.path.exists(jsonFile):
                job_form = _load_json(jsonFile)
                cls._validate_enum_orders(job_form, jsonFile)
                return job_form
            else:
                Pretty.dprint(Color.red(f"Form file not found: {jsonFile}"))
        else:
            Pretty.dprint(Color.red(f"Job type not found: {jobtype}"))

        return None

    @staticmethod
    def _validate_enum_orders(job_form, form_file):
        """Reject invalid optional EnumParam display orders when loading forms."""
        def validate_param(param):
            if param.get('paramClass') == 'EnumParam' and 'order' in param:
                order = param['order']
                choices = param.get('choices')
                if not isinstance(order, list) or not all(
                        isinstance(value, str) for value in order):
                    raise ValueError(
                        f"Invalid 'order' for EnumParam '{param.get('name', '<unnamed>')}' "
                        f"in {form_file}: expected a list of choice keys.")
                if len(order) != len(set(order)):
                    raise ValueError(
                        f"Invalid 'order' for EnumParam '{param.get('name', '<unnamed>')}' "
                        f"in {form_file}: duplicate choice keys are not allowed.")

                choice_keys = (set(choices) if isinstance(choices, dict)
                               else set(choices) if isinstance(choices, list)
                               else set())
                unknown = [value for value in order if value not in choice_keys]
                if unknown:
                    raise ValueError(
                        f"Invalid 'order' for EnumParam '{param.get('name', '<unnamed>')}' "
                        f"in {form_file}: unknown choice key(s): "
                        f"{', '.join(unknown)}.")

            if param.get('paramClass') != 'TableParam':
                for child in param.get('params', []):
                    validate_param(child)

        for section in job_form.get('sections', []):
            for param in section.get('params', []):
                validate_param(param)

    @classmethod
    def get_workflow_file(cls, workflowId, internal=True, site=True):
        """ Return the file of a workflow: from the site workflows folder
        (a site workflow or an override of a built-in one, unless
        site=False), the built-in workflows folder or, with internal=True,
        its 'internal' sub-folder (code and tests only). Returns the path
        in the built-in workflows folder when not found. """
        fn = f'{workflowId}.json'
        if site and (site_dir := cls.get_site_workflows_dir()):
            site_file = os.path.join(site_dir, fn)
            if os.path.exists(site_file):
                return site_file
        workflowFile = os.path.join(cls.get_workflows_dir(), fn)
        if internal and not os.path.exists(workflowFile):
            internalFile = os.path.join(cls.get_internal_workflows_dir(), fn)
            if os.path.exists(internalFile):
                return internalFile
        return workflowFile

    @classmethod
    def get_workflow(cls, workflowId, internal=True, site=True):
        workflowFile = cls.get_workflow_file(workflowId, internal=internal,
                                             site=site)
        if not os.path.exists(workflowFile):
            raise Exception(f"Workflow file: {Color.red(workflowFile)} does not exists.")

        return _load_json(workflowFile)

    @classmethod
    def get_workflows_dir(cls):
        """Return the built-in workflows directory, shipped with the code."""
        return _DEFAULT_WORKFLOWS_DIR

    @classmethod
    def get_internal_workflows_dir(cls):
        """Return the folder of the internal workflows (used by the code
        and tests, e.g. spa-otf, not listed by get_workflows())."""
        return _INTERNAL_WORKFLOWS_DIR

    @classmethod
    def get_config_dir(cls):
        """Return the top-level config directory shipped with the code.
        It contains the 'emwrap.bashrc' template, plus the 'forms',
        'workflows' and 'scripts' sub-directories, and is used by
        'emh --update' to populate/refresh a local installation.
        """
        return _DEFAULT_CONFIG_DIR

    @classmethod
    def get_scripts_templates_dir(cls):
        """Return the directory with the .template scripts shipped with the
        code (used by 'emh --update' to populate the local 'scripts'
        folder). Not to be confused with get_scripts_dir(), which is the
        installed/target scripts directory (from the SCRIPTS env var).
        """
        return _DEFAULT_SCRIPTS_TEMPLATES_DIR

    @classmethod
    def get_workflows(cls):
        """Return the workflows offered to users (not the internal ones):
        id, file, title, description and category ('builtin' or 'site'),
        and 'path' (the file they are read from). A site workflow with the
        id of a built-in one overrides it ('overrides': True). Workflows
        that do not parse are listed with 'parseError'."""
        found = {}
        for category, folder in [(BUILTIN, cls.get_workflows_dir()),
                                 (SITE, cls.get_site_workflows_dir())]:
            if not folder or not os.path.isdir(folder):
                continue
            for workflow_file in sorted(w for w in os.listdir(folder)
                                         if w.endswith('.json')):
                workflow_id = os.path.splitext(workflow_file)[0]
                path = os.path.join(folder, workflow_file)
                wf = {
                    'id': workflow_id,
                    'file': workflow_file,
                    'path': path,
                    'category': category,
                    'title': workflow_id,
                    'description': '',
                }
                try:
                    workflow_def = _load_json(path)
                    wf['title'] = (workflow_def.get('title')
                                   or workflow_def.get('name', workflow_id))
                    wf['description'] = workflow_def.get('description', '')
                except Exception as e:
                    wf['parseError'] = str(e)
                if workflow_id in found:
                    wf['overrides'] = True
                found[workflow_id] = wf

        return sorted(found.values(), key=lambda wf: wf['id'])

    @classmethod
    def check_writable(cls, path):
        """ Raise if path is not inside the site config folder: the
        built-in config (and anything else) is never written. """
        site_dir = cls.get_site_dir()
        if not site_dir:
            raise Exception("There is no site config folder to write to "
                            "(EMWRAP_CONFIG must be the path of the site "
                            f"{CONFIG_FILE_NAME} file).")
        real_site = os.path.realpath(site_dir)
        real_path = os.path.realpath(path)
        if os.path.commonpath([real_site, real_path]) != real_site:
            raise Exception(f"Can not write outside the site config folder "
                            f"{site_dir}: {path}")
        return path

    @classmethod
    def save_workflow(cls, workflowId, workflowDef, overwrite=True):
        """ Save a workflow in the site workflows folder. Saving a built-in
        workflow writes a site copy with the same id, which overrides it.
        Internal workflows can not be saved. With overwrite=False, raise if
        the site file already exists. """
        if os.path.exists(os.path.join(cls.get_internal_workflows_dir(),
                                       f'{workflowId}.json')):
            raise Exception(f"Internal workflow {workflowId} can not be edited.")
        if not os.path.exists(cls.get_workflow_file(workflowId, internal=False)):
            raise Exception(f"Workflow {workflowId} does not exist.")

        site_dir = cls.get_site_workflows_dir()
        workflowFile = cls.check_writable(
            os.path.join(site_dir or '', f'{workflowId}.json'))
        if not overwrite and os.path.exists(workflowFile):
            raise Exception(f"The site workflow {workflowId} already exists: "
                            f"{workflowFile}")
        os.makedirs(site_dir, exist_ok=True)
        Path.writeJsonAtomic(workflowFile, workflowDef)

        return workflowFile

    @classmethod
    def get_emwrap_launcher(cls):
        """Return the launcher prefix for emwrap job modules.

        Uses EMWRAP_CONFIG['programs']['EMWRAP']['launcher'] when set,
        otherwise falls back to DEFAULT_EMWRAP_LAUNCHER ('emh --launch').
        """
        return (cls.get_programs().get('EMWRAP', {}).get('launcher', '')
                or cls.DEFAULT_EMWRAP_LAUNCHER)

    @classmethod
    def _launcher_program_exists(cls, program):
        if os.path.exists(program):
            return True
        if program == sys.executable:
            return True
        return bool(shutil.which(program))

    @classmethod
    def resolve_launcher(cls, launcher):
        """Expand job launcher specs that reference emwrap modules.

        If the launcher value starts with 'emwrap.' it is treated as a Python
        module path and prefixed with the EMWRAP program launcher from config
        (by default 'emh --launch').
        """
        if not launcher or not launcher.startswith('emwrap.'):
            return launcher

        return f"{cls.get_emwrap_launcher()} {launcher}"

    @classmethod
    def get_job_launcher(cls, jobtype):
        job_conf = cls.get_job_conf(jobtype)
        if not job_conf:
            return None

        launcher = job_conf.get('launcher', None)
        if launcher:
            return cls.resolve_launcher(launcher)
        return None

    @classmethod
    def print_config(cls):
        print(json.dumps(cls._get_config(), indent=4))

    @classmethod
    def get_scripts_dir(cls):
        cls.scripts_dir = os.environ.get('SCRIPTS', '')
        return cls.scripts_dir

    @classmethod
    def _display_path(cls, path):
        """ Shorter path for display: the site scripts folder as
        ${SITE_SCRIPTS} and the SCRIPTS folder as $SCRIPTS. """
        for folder, var in [(cls.get_site_scripts_dir(), '${SITE_SCRIPTS}'),
                            (cls.get_scripts_dir(), '$SCRIPTS')]:
            if folder and path.startswith(folder.rstrip(os.sep) + os.sep):
                return var + path[len(folder.rstrip(os.sep)):]
        return path

    @classmethod
    def get_launcher_info(cls, item):
        raw_launcher = item.get('launcher', '')
        launcher = raw_launcher

        if not launcher:
            return {
                'launcher': '',
                'program': '',
                'arguments': '',
                'display_program': '',
                'display': 'MISSING launcher.',
                'exists': False,
                'status': 'error',
                'status_label': 'Missing'
            }

        if launcher.startswith('emwrap.'):
            try:
                launcher = cls.resolve_launcher(launcher)
            except Exception as exc:
                return {
                    'launcher': raw_launcher,
                    'program': '',
                    'arguments': '',
                    'display_program': '',
                    'display': str(exc),
                    'exists': False,
                    'status': 'error',
                    'status_label': 'Unresolved'
                }

        parts = launcher.split()
        program = parts[0]
        arguments = ' '.join(parts[1:])
        display_program = cls._display_path(program)

        exists = cls._launcher_program_exists(program)

        return {
            'launcher': launcher,
            'program': program,
            'arguments': arguments,
            'display_program': display_program,
            'display': ' '.join(p for p in [display_program, arguments] if p),
            'exists': exists,
            'status': 'ok' if exists else 'error',
            'status_label': 'OK' if exists else 'Missing executable'
        }

    @classmethod
    def get_config_report(cls):
        conf = cls._get_config()

        if not conf:
            raise Exception("Configuration is not valid.")

        scripts_dir = cls.get_scripts_dir()
        # Forms and workflows: built-in folders shipped with the code, plus
        # the ones of the site folder (see get_job_form_file, get_workflows)
        workflows_dir = cls.get_workflows_dir()
        workflows_exists = os.path.exists(workflows_dir)
        workflows = cls.get_workflows()
        workflow_files = [wf['file'] for wf in workflows]
        workflow_rows = [
            {
                'name': wf['file'],
                'workflow_id': wf['id'],
                'category': wf['category'],
                'path': wf['path'],
                'overrides': wf.get('overrides', False),
                'parseError': wf.get('parseError'),
            }
            for wf in workflows
        ]

        # Jobs and packages are in the built-in emwrap_config.json, the
        # site file can add or override them (see _merge)
        required_keys = ['programs']
        for key in required_keys:
            if not conf.get(key, None):
                raise Exception(f"Configuration is not valid: '{key}' is required.")

        forms_dir = cls.get_forms_dir()
        forms_exists = os.path.exists(forms_dir)

        def _count_value(value):
            if isinstance(value, (dict, list, tuple, set)):
                return len(value)
            return 0

        site_file = cls.get_site_config_file()
        unresolved = cls.get_unresolved_variables()
        if site_file:
            config_value = site_file
            config_status, config_label = 'ok', 'Site file'
            config_details = (f"Unresolved variables: {', '.join(unresolved)}"
                              if unresolved else 'Reloaded when it changes.')
            if unresolved:
                config_status, config_label = 'warning', 'Unresolved variables'
        else:
            config_value = 'Inline JSON in EMWRAP_CONFIG'
            config_status, config_label = 'warning', 'Deprecated'
            config_details = (f"Set EMWRAP_CONFIG to the path of a site "
                              f"{CONFIG_FILE_NAME} file (changes to the inline "
                              f"JSON need a restart).")

        summary = [
            {
                'label': 'CONFIG',
                'value': config_value,
                'status': config_status,
                'status_label': config_label,
                'validation': f'Built-in: {_BUILTIN_CONFIG_FILE}',
                'details': config_details
            },
            {
                'label': 'SCRIPTS',
                'value': scripts_dir or 'NO SCRIPTS DIR SET',
                'status': 'ok' if scripts_dir else 'warning',
                'status_label': 'Configured' if scripts_dir else 'Unset',
                'validation': 'Displayed by check_config',
                'details': 'Used to shorten launcher paths.'
            },
            {
                'label': 'WORKFLOWS',
                'value': workflows_dir,
                'status': 'ok' if workflows_exists else 'error',
                'status_label': 'OK' if workflows_exists else 'Missing dir',
                'validation': 'Directory shipped with the code, must exist.',
                'details': f'{len(workflow_files)} workflow files found' if workflows_exists
                           else 'WORKFLOWS DIR DOES NOT EXIST'
            },
            {
                'label': 'FORMS',
                'value': forms_dir,
                'status': 'ok' if forms_exists else 'error',
                'status_label': 'OK' if forms_exists else 'Missing dir',
                'validation': 'Directory shipped with the code, must exist.',
                'details': 'Directory existence is shown for convenience.'
            },
            {
                'label': 'JOBS',
                'value': f"{_count_value(cls.get_jobs())} configured",
                'status': 'ok',
                'status_label': 'OK',
                'validation': 'Required by check_config',
                'details': 'Configured processing job types.'
            },
            {
                'label': 'PROGRAMS',
                'value': f"{_count_value(conf.get('programs', {}))} configured",
                'status': 'ok',
                'status_label': 'OK',
                'validation': 'Required by check_config',
                'details': 'Configured external program launchers.'
            }
        ]

        job_rows = []
        for job_name, job_conf in sorted(cls.get_jobs().items()):
            launcher_info = cls.get_launcher_info(job_conf)
            form_file = cls.get_job_form_file(job_name)
            job_rows.append({
                'name': job_name,
                'origin': cls.get_origin('jobs', job_name),
                'launcher': launcher_info['display'],
                'launcher_status': launcher_info['status'],
                'launcher_status_label': launcher_info['status_label'],
                'form_file': form_file,
                'form_exists': os.path.exists(form_file),
                'form_status': 'ok' if os.path.exists(form_file) else 'warning',
                'form_status_label': 'OK' if os.path.exists(form_file) else 'Missing form'
            })

        program_rows = []
        for program_name, program_conf in sorted(conf.get('programs', {}).items()):
            launcher_info = cls.get_launcher_info(program_conf)
            program_rows.append({
                'name': program_name,
                'origin': cls.get_origin('programs', program_name),
                'launcher': launcher_info['display'],
                'launcher_status': launcher_info['status'],
                'launcher_status_label': launcher_info['status_label']
            })

        return {
            'summary': summary,
            'workflow_files': workflow_files,
            'workflow_rows': workflow_rows,
            'job_rows': job_rows,
            'program_rows': program_rows,
            'queue_rows': cls.get_queue_rows(),
            'layer_rows': cls.get_layer_rows()
        }

    @classmethod
    def get_queue_rows(cls):
        """ Check the scripts of each queue (except 'None'): the template
        file exists and the programs of its submit, cancel and inspect
        commands exist. Each row: name, origin and a list of 'checks'
        (key, value, status, status_label). """
        rows = []
        for queue in cls.get_queues() or []:
            name = queue.get('name')
            if name == 'None':
                continue
            checks = []
            template = queue.get('template', '')
            if not template:
                checks.append({'key': 'template', 'value': '', 'status': 'error',
                               'status_label': 'Missing'})
            else:
                ok = os.path.isfile(template)
                checks.append({'key': 'template', 'value': cls._display_path(template),
                               'status': 'ok' if ok else 'error',
                               'status_label': 'OK' if ok else 'Missing file'})
            for key in ('submit', 'cancel', 'inspect'):
                command = queue.get(key, '')
                if not command:
                    if key != 'inspect':  # inspect is optional
                        checks.append({'key': key, 'value': '', 'status': 'error',
                                       'status_label': 'Missing'})
                    continue
                info = cls.get_launcher_info({'launcher': command})
                checks.append({'key': key, 'value': info['display'],
                               'status': info['status'],
                               'status_label': info['status_label']})
            rows.append({'name': name, 'origin': cls.get_origin('queues', name),
                         'checks': checks})
        return rows
    
    # Placeholders that every queue template can use, set by
    # ProjectManager._prepareQueueSubmission (keep in sync)
    QUEUE_PLACEHOLDERS = ('command', 'cpus', 'gpus', 'gpu_line', 'jobId',
                          'job_out', 'job_err', 'queue_name', 'working_dir')
    QUEUE_KEYS = ('name', 'label', 'template', 'submit', 'cancel', 'inspect',
                  'params', 'gpu_line', 'cores_per_gpu', 'cpu_only', 'mappings')
    GPU_LINE_PLACEHOLDERS = ('gpus', 'gpu_type', 'mig')

    @staticmethod
    def _format_fields(text):
        """ Placeholders of a format string ({name}), raises ValueError
        when it does not parse (e.g. an unmatched brace). """
        import string
        return {f.split('.')[0].split('[')[0]
                for _, f, _, _ in string.Formatter().parse(text) if f}

    @classmethod
    def check_queue(cls, queue):
        """ Check a queue entry (variables expanded) field by field, for the
        EMhub queue editor and before saving the site config. Returns:
        - issues: [{field, status ('error' refuses the save, 'warning' does
          not), message}]; fields are the queue keys, 'params.<name>' or
          'template.file';
        - placeholders of the template: [{name, source}] with source
          'builtin', 'param' or 'unknown';
        - scheduler: 'local', 'lsf', 'slurm' or 'custom';
        - scripts: {key: file name} of template/submit/cancel/inspect files
          in the site scripts folder (the editor can open them). """
        issues = []

        def issue(field, message, status='error'):
            issues.append({'field': field, 'status': status, 'message': message})

        result = {'issues': issues, 'placeholders': [], 'scripts': {},
                  'scheduler': 'custom'}
        if not isinstance(queue, dict):
            issue('name', 'A queue must be an object.')
            return result
        name = queue.get('name')
        if not name or not isinstance(name, str):
            issue('name', "A queue needs a 'name'.")
        if name == 'None':
            result['scheduler'] = 'local'
            for key in queue:
                if key != 'name':
                    issue(key, "The 'None' queue runs jobs on the machine of the "
                               "project: other keys are not used.", 'warning')
            return result

        # The commands tell the scheduler better than the file names
        for keys in (('submit', 'cancel'), ('template',)):
            text = ' '.join(str(queue.get(k, '')) for k in keys).lower()
            if re.search(r'bsub|bkill|lsf', text):
                result['scheduler'] = 'lsf'
            elif re.search(r'sbatch|scancel|slurm', text):
                result['scheduler'] = 'slurm'
            else:
                continue
            break
        for key in queue:
            if key not in cls.QUEUE_KEYS:
                issue(key, f"'{key}' is not a queue setting: it is not used.", 'warning')

        site_scripts = cls.get_site_scripts_dir()

        def script_of(key, path):
            if site_scripts and path and os.path.dirname(path) == site_scripts:
                result['scripts'][key] = os.path.basename(path)

        # Commands: required ones, their placeholder, the program exists
        for key, required, placeholder in (('submit', True, 'job_script'),
                                           ('cancel', True, 'job_id'),
                                           ('inspect', False, 'job_id')):
            command = queue.get(key)
            if command in (None, ''):
                if required:
                    issue(key, f"'{key}' is required.")
                continue
            if not isinstance(command, str):
                issue(key, f"'{key}' must be a command line.")
                continue
            try:
                fields = cls._format_fields(command)
            except ValueError as e:
                issue(key, f"Invalid placeholder: {e}.")
                continue
            if placeholder not in fields:
                issue(key, f"'{key}' must use {{{placeholder}}}.",
                      'error' if key == 'submit' else 'warning')
            if extra := fields - {placeholder}:
                issue(key, f"Unknown placeholder(s): {', '.join(sorted(extra))}.")
            info = cls.get_launcher_info({'launcher': command})
            if info['status'] != 'ok':
                issue(key, f"{info['status_label']}: {info['program']}", 'warning')
            script_of(key, info['program'])

        # Params: what the job form shows, and placeholders of the template
        params = queue.get('params', [])
        param_names = set()
        no_default = set()
        if not isinstance(params, list):
            issue('params', "'params' must be a list.")
            params = []
        for i, param in enumerate(params):
            pname = param.get('name') if isinstance(param, dict) else None
            field = f'params.{pname or i}'
            if not pname or not isinstance(pname, str):
                issue(field, f"Parameter {i + 1} needs a 'name'.")
                continue
            if not pname.isidentifier():
                issue(field, f"'{pname}' is not a valid placeholder name (letters, "
                             f"digits and _).")
            if pname in param_names:
                issue(field, f"'{pname}' appears more than once.")
            param_names.add(pname)
            if param.get('default') is None:
                no_default.add(pname)
            if pname in cls.QUEUE_PLACEHOLDERS:
                issue(field, f"'{pname}' is always set when submitting: this "
                             f"parameter is not used.", 'warning')
            choices = param.get('choices')
            if choices is not None:
                if not isinstance(choices, list) or not choices:
                    issue(field, "'choices' must be a list of values.")
                elif param.get('default') not in (None, *choices):
                    issue(field, f"The default '{param.get('default')}' is not one "
                                 f"of the choices.")

        # Template: the file, its placeholders
        template = queue.get('template')
        if not template:
            issue('template', "'template' is required.")
        elif not isinstance(template, str):
            issue('template', "'template' must be the path of a file.")
        else:
            script_of('template', template)
            if not os.path.isfile(template):
                issue('template.file', f"File not found: {template}", 'warning')
            else:
                try:
                    with open(template) as f:
                        content = f.read()
                    fields = cls._format_fields(content)
                except ValueError as e:
                    issue('template.file', f"Invalid placeholder in the template: {e} "
                                           f"(write {{{{ and }}}} for literal braces).",
                          'warning')
                    fields = set()
                except OSError as e:
                    issue('template.file', f"Can not read the template: {e}", 'warning')
                    fields = set()
                for field in sorted(fields):
                    source = ('builtin' if field in cls.QUEUE_PLACEHOLDERS else
                              'param' if field in param_names else 'unknown')
                    result['placeholders'].append({'name': field, 'source': source})
                    if field in no_default:
                        issue(f'params.{field}', f"'{field}' is in the template but has no "
                                                 f"default: jobs created without the form "
                                                 f"(API, workflows) would fail.", 'warning')
                    if source == 'unknown':
                        hint = (f" A shell variable is written ${{{{{field}}}}}."
                                if f'${{{field}}}' in content else
                                f" Add a parameter '{field}'.")
                        issue('template.file', f"Unknown placeholder {{{field}}}: jobs "
                                               f"would fail when submitted.{hint}", 'warning')

        # Other settings
        gpu_line = queue.get('gpu_line')
        if gpu_line is not None:
            try:
                extra = cls._format_fields(str(gpu_line)) - set(cls.GPU_LINE_PLACEHOLDERS)
                if extra:
                    issue('gpu_line', f"Unknown placeholder(s): {', '.join(sorted(extra))}; "
                                      f"it can use {{gpus}}, {{gpu_type}} and {{mig}}.")
            except ValueError as e:
                issue('gpu_line', f"Invalid placeholder: {e}.")
        cores = queue.get('cores_per_gpu')
        if cores is not None and (isinstance(cores, bool) or not isinstance(cores, int)
                                  or cores < 1):
            issue('cores_per_gpu', "'cores_per_gpu' must be a positive number.")
        if 'cpu_only' in queue and not isinstance(queue['cpu_only'], bool):
            issue('cpu_only', "'cpu_only' must be true or false.")
        mappings = queue.get('mappings')
        if mappings is not None and not (
                isinstance(mappings, dict)
                and all(isinstance(k, str) and isinstance(v, str)
                        for k, v in mappings.items())):
            issue('mappings', "'mappings' must map path prefixes to path prefixes.")
        return result

    @classmethod
    def get_queue_presets(cls):
        """ Starting points for a new queue (EMhub queue editor): the LSF
        and SLURM queues of the site config template, as written (with
        ${SITE_SCRIPTS}), and the script templates they use with whether the
        site scripts folder has them ('missing' can be copied there). """
        try:
            template = _load_json(os.path.join(cls.get_config_dir(),
                                               f'{CONFIG_FILE_NAME}.template'))
        except Exception:
            return []
        site_scripts = cls.get_site_scripts_dir() or ''
        presets, seen = [], set()
        for queue in template.get('queues') or []:
            check = cls.check_queue(queue)
            scheduler = check['scheduler']
            if scheduler in seen or scheduler not in ('lsf', 'slurm'):
                continue
            seen.add(scheduler)
            entry = {k: v for k, v in queue.items() if k != 'name'}
            scripts = sorted({m for v in entry.values() if isinstance(v, str)
                              for m in re.findall(r'\$\{SITE_SCRIPTS\}/([\w.-]+)', v)})
            presets.append({
                'id': scheduler, 'label': scheduler.upper(), 'entry': entry,
                'scripts': [{'name': n, 'template': f'{n}.template',
                             'exists': bool(site_scripts) and os.path.exists(
                                 os.path.join(site_scripts, n))} for n in scripts]})
        presets.append({'id': 'custom', 'label': 'Custom', 'scripts': [],
                        'entry': {'template': '', 'submit': ' {job_script}',
                                  'cancel': ' {job_id}'}})
        return presets

    # Sections of the config shown by layer (get_config_view), the site
    # ones first (programs and queues, in the site config template), then
    # the built-in ones (jobs and packages); other keys are 'settings'
    VIEW_SECTIONS = ('programs', 'queues', 'jobs', 'packages', 'settings')

    @classmethod
    def _view_rows(cls, config, layer, merged, queue_rows):
        """ Rows of each section of a layer's config (see get_config_view):
        name, value (launcher, prefixes...), details, flags, origin,
        status, status_label and find (regex of the entry in the JSON).
        The status of a site or built-in entry is the one of the merged
        entry, when there is one. """
        sections = {s: [] for s in cls.VIEW_SECTIONS}
        merged = merged or {}
        site = None if layer == BUILTIN else (cls._config or {})

        def _origin(section, name):
            if layer == BUILTIN:
                return BUILTIN
            if section == 'settings':
                in_builtin = name in (cls._builtin or {})
                in_site = name in (site or {})
                return ('builtin+site' if in_builtin and in_site
                        else SITE if in_site else BUILTIN)
            return cls.get_origin(section, name) or (
                SITE if layer == SITE else BUILTIN)

        def _key_find(name):
            return '"%s"\\s*:' % re.escape(name)

        def _name_find(name):
            return '"name"\\s*:\\s*"%s"' % re.escape(str(name))

        def _row(section, name, value, find, origin, status='ok',
                 status_label='OK', details='', flags=None):
            sections[section].append({
                'name': name, 'value': value, 'details': details,
                'flags': flags or [], 'origin': origin, 'status': status,
                'status_label': status_label, 'find': find})

        for name, conf in (config.get('jobs') or {}).items():
            if conf is None:
                _row('jobs', name, '', _key_find(name), 'removed',
                     'ok', 'Removed', 'Removed by the site config.')
                continue
            mconf = merged.get('jobs', {}).get(name) or conf
            info = (cls.get_launcher_info(mconf) if mconf.get('launcher')
                    else {'display': '', 'status': 'error',
                          'status_label': 'Missing launcher'})
            flags = []
            if not mconf.get('visible', True):
                flags.append('hidden')
            if mconf.get('package'):
                flags.append(f"package: {mconf['package']}")
            status, label = info['status'], info['status_label']
            details = conf.get('label', '')
            if layer == SITE and 'launcher' not in conf:
                details = ', '.join(f'{k}: {json.dumps(v)}' for k, v in conf.items())
            if status == 'ok' and layer != SITE:
                form = (cls.get_job_form_file(name) if layer != BUILTIN else
                        os.path.join(cls.get_forms_dir(), f'{name}.json'))
                if not os.path.exists(form):
                    status, label = 'warning', 'No form'
            # emwrap modules run through the EMWRAP program: show the module
            launcher = mconf.get('launcher', '')
            value = launcher if launcher.startswith('emwrap.') else info['display']
            _row('jobs', name, value, _key_find(name),
                 _origin('jobs', name), status, label, details, flags)

        for name, conf in (config.get('programs') or {}).items():
            info = cls.get_launcher_info(conf or {})
            extra = ', '.join(f'{k}: {v}' for k, v in (conf or {}).items()
                              if k != 'launcher')
            _row('programs', name, info['display'], _key_find(name),
                 _origin('programs', name), info['status'],
                 info['status_label'], extra)

        for queue in config.get('queues') or []:
            if not isinstance(queue, dict):
                continue
            name = queue.get('name')
            check = cls.check_queue(queue)
            status, label, details = 'ok', 'OK', ''
            issues = check['issues']
            if name == 'None':
                details = 'Jobs run on the machine of the project.'
            if issues:
                errors = [i for i in issues if i['status'] == 'error']
                status = 'error' if errors else 'warning'
                label = (f"{len(errors)} error(s)" if errors else
                         f"{len(issues)} warning(s)")
                details = '; '.join(i['message'] for i in issues[:2])
            value = ', '.join(cls._display_path(queue[k].split()[0])
                              for k in ('template', 'submit')
                              if isinstance(queue.get(k), str) and queue[k].strip())
            _row('queues', name, value, _name_find(name),
                 _origin('queues', name), status, label, details)
            sections['queues'][-1]['queue'] = check

        for package in config.get('packages') or []:
            name = package.get('name')
            _row('packages', name, ', '.join(package.get('prefixes') or []),
                 _name_find(name), _origin('packages', name))

        unresolved = cls._unresolved if layer != BUILTIN else set()
        for key, value in config.items():
            if key in cls.VIEW_SECTIONS:
                continue
            text = value if isinstance(value, str) else json.dumps(value)
            status, label, details = 'ok', 'OK', ''
            if names := sorted(n for n in unresolved
                               if re.search(r'\$\{?%s\b' % re.escape(n), text)):
                status, label = 'warning', 'Unresolved'
                details = f"Not defined: {', '.join(names)}"
            _row('settings', key, text, _key_find(key), _origin('settings', key),
                 status, label, details)
        return sections

    @classmethod
    def get_environment_rows(cls):
        """ Rows of the environment the config depends on, fixed when EMhub
        starts (label, value, status, status_label, details):
        EMWRAP_CONFIG, EMH_HOME and SCRIPTS. """
        site_file = cls.get_site_config_file()
        inline = cls.is_inline_config()
        return [
            {'label': 'EMWRAP_CONFIG',
             'value': site_file or ('Inline JSON (legacy)' if inline else 'Not set'),
             'status': 'ok' if site_file else 'warning',
             'status_label': 'Site file' if site_file else ('Legacy' if inline else 'Unset'),
             'details': ('Read when EMhub starts; the file itself is reloaded '
                         'when it changes.' if site_file else
                         'Changes need a restart: create a site config file '
                         'from it.' if inline else
                         'Only the built-in config is used.')},
            {'label': 'EMH_HOME', 'value': os.environ.get('EMH_HOME', ''),
             'status': 'ok', 'status_label': 'Set' if os.environ.get('EMH_HOME') else 'Unset',
             'details': 'Installation folder (emh script, emwrap.bashrc).'},
            {'label': 'SCRIPTS', 'value': cls.get_scripts_dir() or '',
             'status': 'ok' if cls.get_scripts_dir() else 'warning',
             'status_label': 'Set' if cls.get_scripts_dir() else 'Unset',
             'details': 'Scripts folder of the installation.'},
        ]

    FILE_KINDS = ('form', 'workflow', 'script')

    @classmethod
    def _file_folders(cls):
        """ Folders of the files of each layer and kind (see _file_rows). """
        return {(BUILTIN, 'form'): cls.get_forms_dir(),
                (BUILTIN, 'workflow'): cls.get_workflows_dir(),
                (BUILTIN, 'script'): os.path.join(cls.get_config_dir(), 'scripts'),
                (SITE, 'form'): cls.get_site_forms_dir(),
                (SITE, 'workflow'): cls.get_site_workflows_dir(),
                (SITE, 'script'): cls.get_site_scripts_dir()}

    @staticmethod
    def _list_files(folder, kind):
        if not folder or not os.path.isdir(folder):
            return []
        return sorted(f for f in os.listdir(folder)
                      if not f.startswith('.')
                      and os.path.isfile(os.path.join(folder, f))
                      and (kind == 'script' or f.endswith('.json')))

    @staticmethod
    def _script_users(name, merged):
        """ Config entries that use the script name (its path is in their
        values): 'programs: WARP', 'queues: lsf'... """
        pattern = re.compile('/' + re.escape(name) + r'(?![\w.-])')
        users = []
        for section in ('programs', 'jobs'):
            for key, conf in (merged.get(section) or {}).items():
                if conf and pattern.search(json.dumps(conf)):
                    users.append(f'{section}: {key}')
        for queue in merged.get('queues') or []:
            if pattern.search(json.dumps(queue)):
                users.append(f"queues: {queue.get('name')}")
        return users

    @classmethod
    def _file_rows(cls, layer, merged):
        """ Rows of the files of a layer (the 'files' section of
        get_config_view): the forms, workflows and scripts of the built-in
        or the site folders. For the effective layer, the ones used: a site
        form or workflow overrides the built-in one with the same name, and
        the scripts are the site ones (the built-in ones are templates to
        copy there). Same keys as the rows of _view_rows (find is None),
        plus kind ('form', 'workflow' or 'script'), category (the layer of
        the file) and workflow_id. merged: the merged config (None if it
        does not load), a form needs its job and a script shows the
        entries that use it. """
        folders = cls._file_folders()
        found = {}
        for kind in cls.FILE_KINDS:
            if layer != 'effective':
                layers = [layer]
            else:
                layers = [SITE] if kind == 'script' else [BUILTIN, SITE]
            for category in layers:
                folder = folders[(category, kind)]
                for fn in cls._list_files(folder, kind):
                    origin = category
                    if (kind != 'script' and category == SITE and os.path.exists(
                            os.path.join(folders[(BUILTIN, kind)], fn))):
                        origin = 'builtin+site'
                    found[(kind, fn)] = (category, origin, os.path.join(folder, fn))

        jobs = None if merged is None else (merged.get('jobs') or {})
        rows = []
        for (kind, fn), (category, origin, path) in sorted(found.items()):
            row = {'name': fn, 'value': path, 'details': '', 'flags': [kind],
                   'origin': origin, 'status': 'ok', 'status_label': 'OK',
                   'find': None, 'kind': kind, 'category': category,
                   'workflow_id': fn[:-5] if kind == 'workflow' else None}
            rows.append(row)
            if kind == 'script':
                cls._script_row(row, folders, merged)
                continue
            try:
                data = _load_json(path)
            except Exception as e:
                row.update(status='error', status_label='Invalid JSON', details=str(e))
                continue
            name = fn[:-5]
            if kind == 'workflow':
                row['details'] = data.get('title') or data.get('name', '')
            elif jobs is not None and name not in jobs:
                if category == SITE:
                    row.update(status='error', status_label='Error',
                               details=f"Site form {fn}: no job with id {name}")
                else:
                    # Shipped with the code, nothing for the site to fix
                    row.update(status='unused', status_label='Not used',
                               details=f"No job with id {name}")
            else:
                row['details'] = f"Form of the job {name}"
        return rows

    @classmethod
    def _script_row(cls, row, folders, merged):
        """ Details of a script row: a built-in template (copied to the
        site or not) or a site script (from a template, changed, not
        executable, the config entries that use it). """
        fn, path = row['name'], row['value']
        site_dir = folders[(SITE, 'script')]
        if row['category'] == BUILTIN:
            copy = fn[:-len('.template')] if fn.endswith('.template') else fn
            if site_dir and os.path.exists(os.path.join(site_dir, copy)):
                row['details'] = f"Template, copied to the site scripts as {copy}"
            else:
                row.update(status='unused', status_label='Not copied',
                           details=f"Template of {copy}, not in the site scripts")
            return
        template = os.path.join(folders[(BUILTIN, 'script')], fn + '.template')
        if os.path.exists(template):
            same = filecmp.cmp(template, path, shallow=False)
            row['flags'].append('template' if same else 'changed')
        users = cls._script_users(fn, merged) if merged else []
        row['details'] = ('Used by ' + ', '.join(users) if users else
                          'Not referenced in the config')
        if fn.endswith('.sh') and not os.access(path, os.X_OK):
            row.update(status='warning', status_label='Not executable')

    @classmethod
    def read_layer_file(cls, kind, category, name):
        """ Text of a file listed in the 'files' section of get_config_view:
        kind ('form', 'workflow' or 'script'), category (builtin or site)
        and name (the file name, e.g. emw-import-ts.json). Only files of
        those folders are read. Returns {'path', 'text'}. """
        folder = cls._file_folders().get((category, kind))
        if not folder:
            raise Exception(f"No {category} folder for {kind} files")
        name = str(name or '')
        if (name != os.path.basename(name) or name.startswith('.')
                or (kind != 'script' and not name.endswith('.json'))):
            raise Exception(f"Invalid file name: {name}")
        path = os.path.join(folder, name)
        if os.path.getsize(path) > 2 * 1024 * 1024:
            raise Exception(f"File too large to show: {path}")
        from .config_edit import SiteConfigEditor, file_sig
        with open(path, errors='replace') as f:
            return {'path': path, 'text': f.read(), 'sig': file_sig(path),
                    'has_backup': (category == SITE
                                   and SiteConfigEditor.has_backup(path))}

    @classmethod
    def get_config_view(cls):
        """ The config by layers, for the EMhub configuration page. Returns
        'environment' (rows: label, value, status, status_label, details)
        and 'layers': effective (merged), builtin and site, each with id,
        file, text (the JSON as written, the merged one for effective),
        error (and error_line), inline (legacy EMWRAP_CONFIG) and the rows
        of each section (see _view_rows), plus 'files' (see _file_rows:
        forms, workflows and scripts).
        It does not raise: a site config
        that does not parse gives its error and no effective layer. """
        site_file = cls.get_site_config_file()
        inline = cls.is_inline_config()
        env_value = os.environ.get('EMWRAP_CONFIG', '').strip()
        environment = cls.get_environment_rows()

        def _text(path):
            try:
                with open(path) as f:
                    return f.read()
            except OSError:
                return ''

        def _mtime(path):
            try:
                return os.path.getmtime(path)
            except OSError:
                return None

        def _error_line(error):
            m = re.search(r'line (\d+) column (\d+)', error or '')
            return int(m.group(1)) if m else None

        builtin = {'id': BUILTIN, 'file': _BUILTIN_CONFIG_FILE,
                   'text': _text(_BUILTIN_CONFIG_FILE),
                   'mtime': _mtime(_BUILTIN_CONFIG_FILE), 'error': None}
        site = {'id': SITE, 'file': site_file, 'inline': inline, 'error': None,
                'mtime': _mtime(site_file) if site_file else None,
                'text': (_text(site_file) if site_file else
                         json.dumps(json.loads(env_value), indent=4)
                         if inline and cls._is_json(env_value) else env_value)}
        effective = {'id': 'effective', 'file': None, 'error': None, 'text': ''}

        merged = None
        try:
            builtin_conf = cls._load_builtin()
        except Exception as e:
            builtin_conf, builtin['error'] = {}, str(e)
        try:
            site_conf = cls._load_site()
            merged = cls._get_config()
        except Exception as e:
            site_conf, site['error'] = {}, str(e)
            effective['error'] = ("The site config has an error, fix it to see "
                                  "the merged config.")
        for layer in (builtin, site):
            layer['error_line'] = _error_line(layer['error'])

        queue_rows = {}
        if merged is not None:
            try:
                queue_rows = {r['name']: r for r in cls.get_queue_rows()}
            except Exception:
                pass
            # In the order of the sections: site ones first, then built-in
            order = [k for k in cls.VIEW_SECTIONS if k in merged]
            ordered = {k: merged[k] for k in order + [k for k in merged if k not in order]}
            effective['text'] = json.dumps(ordered, indent=4)
            effective['sections'] = cls._view_rows(merged, 'effective', merged, queue_rows)
        else:
            effective['sections'] = {s: [] for s in cls.VIEW_SECTIONS}
        builtin['sections'] = cls._view_rows(builtin_conf, BUILTIN, merged, queue_rows)
        site['sections'] = cls._view_rows(site_conf, SITE, merged, queue_rows)
        # The files of each layer: forms and workflows
        for layer, lid in ((effective, 'effective'), (builtin, BUILTIN), (site, SITE)):
            try:
                rows = [] if layer['error'] and lid == 'effective' else cls._file_rows(lid, merged)
            except Exception as e:
                rows = [{'name': 'files', 'value': '', 'details': str(e), 'flags': [],
                         'origin': lid, 'status': 'error', 'status_label': 'Error',
                         'find': None, 'kind': None, 'category': lid, 'workflow_id': None}]
            layer['sections']['files'] = rows

        # What the editor needs (EMhub, admins): the signature of the site
        # file to save it back, and the site scripts used by each entry
        from .config_edit import SiteConfigEditor, file_sig
        site['sig'] = file_sig(site_file) if site_file else None
        site['has_backup'] = SiteConfigEditor.has_backup(site_file)
        if merged is not None:
            uses = {}
            folder = cls.get_site_scripts_dir()
            for fn in cls._list_files(folder, 'script'):
                for user in cls._script_users(fn, merged):
                    uses.setdefault(user, []).append(fn)
            for layer in (effective, site):
                for section in ('programs', 'jobs', 'queues'):
                    for row in layer['sections'].get(section, []):
                        row['scripts'] = uses.get(f"{section}: {row['name']}", [])
        site['unresolved'] = sorted(cls._unresolved) if merged is not None else []

        return {'environment': environment,
                'layers': [effective, builtin, site]}

    @staticmethod
    def _is_json(text):
        try:
            json.loads(text)
            return True
        except Exception:
            return False

    @classmethod
    def check_config(cls):
        """ Check if the current configuration is valid. """
        conf = cls._get_config()

        if not conf:
            raise Exception("Configuration is not valid.")

        report = cls.get_config_report()
        summary = {row['label']: row for row in report['summary']}

        errors = cls.check_layers()

        if scripts_dir := cls.get_scripts_dir():
            print(f"\n{Color.cyan('SCRIPTS')}={Color.bold(scripts_dir)}")
        else:
            print(f"\n{Color.cyan('SCRIPTS')}={Color.red(summary['SCRIPTS']['value'])}")

        print(f"\n{Color.cyan('WORKFLOWS')}")
        for wf in cls.get_workflows():
            line = f"  {Color.blue(wf['file'])} ({wf['category']})"
            if wf.get('overrides'):
                line += ' overrides built-in'
            if err := wf.get('parseError'):
                line += f" {Color.red(err)}"
                errors.append(err)
            print(line)

        cls.check_job_launchers(conf)
        cls.check_programs(conf)
        cls.check_queues(report['queue_rows'])

        if errors:
            sys.stdout.flush()  # The tables above, before the error
            raise Exception(f"Configuration is not valid, {len(errors)} "
                            f"error(s):\n  " + '\n  '.join(errors))

    @classmethod
    def get_layer_rows(cls):
        """ Rows describing the config layers, for the reports: kind
        ('layer', 'entry', 'form' or 'variable'), section, name, value,
        status ('ok', 'warning' or 'error'), status_label and details.
        Entries and forms are the site ones (additions or overrides of
        built-in ones); site forms that do not parse or have no job are
        errors, with the message in details. """
        cls._get_config()
        rows = []
        for layer in cls.get_layers():
            row = {'kind': 'layer', 'section': 'layer', 'name': layer['layer'],
                   'value': layer['file'], 'status': 'ok',
                   'status_label': 'File',
                   'details': ', '.join(f"{k}: {layer[k]}"
                                        for k in ('forms', 'workflows', 'scripts')
                                        if layer.get(k))}
            if not layer['file']:
                row['status'] = 'warning'
                if layer.get('inline'):
                    row.update(value='Inline JSON in EMWRAP_CONFIG',
                               status_label='Deprecated',
                               details='Use the path of a site file '
                                       f'({CONFIG_FILE_NAME}).')
                else:
                    row.update(value='EMWRAP_CONFIG is not set',
                               status_label='Unset', details='')
            rows.append(row)

        for section, names in sorted(cls._origins.items()):
            for name, origin in sorted(names.items()):
                if origin != BUILTIN:
                    rows.append({'kind': 'entry', 'section': section,
                                 'name': name, 'value': origin, 'status': 'ok',
                                 'status_label': ('Overrides built-in'
                                                  if origin != SITE else 'Site'),
                                 'details': ''})

        forms_dir = cls.get_site_forms_dir()
        if forms_dir and os.path.isdir(forms_dir):
            for fn in sorted(f for f in os.listdir(forms_dir) if f.endswith('.json')):
                path = os.path.join(forms_dir, fn)
                overrides = os.path.exists(os.path.join(cls.get_forms_dir(), fn))
                row = {'kind': 'form', 'section': 'forms', 'name': fn,
                       'value': path, 'status': 'ok',
                       'status_label': 'Overrides built-in' if overrides else 'Site',
                       'details': ''}
                error = None
                if fn[:-5] not in cls.get_jobs():
                    error = f"Site form {fn}: no job with id {fn[:-5]}"
                try:
                    _load_json(path)
                except Exception as e:
                    error = str(e)
                if error:
                    row.update(status='error', status_label='Error', details=error)
                rows.append(row)

        for var in cls.get_unresolved_variables():
            rows.append({'kind': 'variable', 'section': 'variables', 'name': var,
                         'value': '', 'status': 'warning',
                         'status_label': 'Unresolved',
                         'details': 'Not defined, left as written in the site config.'})
        return rows

    @classmethod
    def check_layers(cls):
        """ Print the config layers, the site entries (additions or
        overrides of built-in ones), the site forms and the unresolved
        variables of the site file (see get_layer_rows). Return the list
        of errors (site forms that do not parse or have no job). """
        rows = cls.get_layer_rows()
        by_kind = {}
        for row in rows:
            by_kind.setdefault(row['kind'], []).append(row)

        print(f"\n>>> {Color.warn('CONFIG LAYERS')}\n")
        for row in by_kind.get('layer', []):
            value = row['value']
            if row['status'] != 'ok':
                value = Color.red(f"{value} ({row['status_label']}) {row['details']}")
            else:
                value = Color.bold(value)
            print(f"{Color.cyan(row['name'].upper()):<20} {value}")

        if entries := by_kind.get('entry'):
            print(f"\n{Color.cyan('SITE ENTRIES')}")
            for row in entries:
                print(f"  {row['section']:<10} {row['name']:<35} "
                      f"{row['status_label'].lower()}")

        if forms := by_kind.get('form'):
            print(f"\n{Color.cyan('SITE FORMS')}")
            for row in forms:
                note = (Color.red(row['details']) if row['status'] == 'error'
                        else row['status_label'].lower())
                print(f"  {row['name']:<46} {note}")

        if variables := by_kind.get('variable'):
            print(f"\n{Color.red('UNRESOLVED VARIABLES')} (left as written): "
                  f"{', '.join(r['name'] for r in variables)}")

        return [r['details'] for r in rows if r['status'] == 'error']

    @classmethod
    def _check_launcher(cls, item):
        launcher_info = cls.get_launcher_info(item)

        if launcher_info['launcher']:
            color = Color.green if launcher_info['exists'] else Color.red
            launcher_line = ' '.join(
                p for p in [
                    color(launcher_info['display_program']),
                    launcher_info['arguments']
                ] if p
            )
        else:
            launcher_line = Color.red(f"MISSING launcher.")

        return launcher_line

    @classmethod
    def check_job_launchers(cls, conf):
        print(f"\n>>> {Color.warn('JOB LAUNCHERS')}")


        headers = ["JOB", "LAUNCHER", "FORM"]
        format_str = u'{:<30}{:<70}{:<40}'
        print('\n' + format_str.format(*headers))

        # Merged jobs: built-in emwrap_config.json plus the site ones
        for jobName, jobConf in cls.get_jobs().items():
            launcher_line = cls._check_launcher(jobConf)
            formFile = cls.get_job_form_file(jobName)
            if not os.path.exists(formFile):
                form = Color.red('missing')
            elif formFile.startswith(cls.get_forms_dir() + os.sep):
                form = BUILTIN
            else:
                form = SITE
            print(format_str.format(jobName, launcher_line, form))

    @classmethod
    def check_queues(cls, queue_rows):
        print(f"\n>>> {Color.warn('QUEUES')}")
        format_str = u'{:<20}{:<10}{:<70}{}'
        print('\n' + format_str.format('QUEUE', 'SCRIPT', 'VALUE', 'STATUS'))
        for row in queue_rows:
            for i, check in enumerate(row['checks']):
                color = Color.green if check['status'] == 'ok' else Color.red
                print(format_str.format(row['name'] if i == 0 else '', check['key'],
                                        check['value'] or '-',
                                        color(check['status_label'])))

    @classmethod
    def check_programs(cls, conf):
        print(f"\n>>> {Color.warn('PROGRAMS')}")

        headers = ["PROGRAM", "LAUNCHER"]
        format_str = u'{:<30}{:<70}'
        print('\n' + format_str.format(*headers))
        for programName, programConf in conf.get('programs', {}).items():
            launcher_line = cls._check_launcher(programConf)    
            print(format_str.format(programName, launcher_line))
