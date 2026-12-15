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
import json
import shutil
import sys
from pprint import pprint

from emtools.utils import Pretty, Color

# Location of this file: <code_root>/emwrap/base/config.py
# Forms and workflows now ship with the code itself (no longer configurable
# via EMWRAP_CONFIG), so their default directories are resolved relative to
# it: <code_root>/config/forms and <code_root>/config/workflows.
_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
_CODE_DIR = os.path.dirname(os.path.dirname(_BASE_DIR))
_DEFAULT_CONFIG_DIR = os.path.join(_CODE_DIR, 'config')
_DEFAULT_FORMS_DIR = os.path.join(_DEFAULT_CONFIG_DIR, 'forms')
_DEFAULT_WORKFLOWS_DIR = os.path.join(_DEFAULT_CONFIG_DIR, 'workflows')
# Workflows used by the code (OTF: spa-otf, tomo-otf) and the tests, not
# offered to users: get_workflows() does not list them
_INTERNAL_WORKFLOWS_DIR = os.path.join(_DEFAULT_WORKFLOWS_DIR, 'internal')
_DEFAULT_SCRIPTS_TEMPLATES_DIR = os.path.join(_DEFAULT_CONFIG_DIR, 'scripts')


class ProcessingConfig:
    # Default prefix for running emwrap job modules (see emh-tomo --launch).
    DEFAULT_EMWRAP_LAUNCHER = 'emh-tomo --launch'

    _config = None
    _forms_dict = {}
    # AVAILABLE JOBS in EMWRAP
    _jobs = {
        "emw-import-ts": {
            "launcher": "emwrap.base.import_ts",
            "label": "EMwrap Import TS",
            "output": "EMwrap"
        },
        "emw-subset-ts": {
            "launcher": "emwrap.base.subset_ts",
            "label": "EMwrap Subset TS",
            "output": "EMwrap"
        },
        "emw-subset-particles": {
            "launcher": "emwrap.base.subset_particles",
            "label": "EMwrap Subset Particles",
            "output": "EMwrap"
        },
        "emw-tilt-analyze": {
            "launcher": "emwrap.base.tilt_analyze",
            "label": "EMwrap Tilt Analyze",
            "output": "EMwrap"
        },
        "emw-tilt-curation": {
            "launcher": "emwrap.base.tilt_curation",
            "label": "EMwrap Tilt Curation",
            "output": "EMwrap"
        },
        "emw-subset-classes": {
            "launcher": "emwrap.base.subset_classes",
            "label": "EMwrap Subset Classes",
            "output": "EMwrap"
        },
        "emw-merge-sets": {
            "launcher": "emwrap.base.merge_sets",
            "label": "EMwrap Merge Sets",
            "output": "EMwrap"
        },
        "emw-coordinates-compare": {
            "launcher": "emwrap.base.coordinates_compare",
            "label": "EMwrap Coordinates Compare",
            "output": "EMwrap"
        },
        "emw-apply-mask": {
            "launcher": "emwrap.base.apply_mask",
            "label": "EMwrap Apply Mask",
            "output": "EMwrap"
        },
        "emw-maskseg": {
            "launcher": "emwrap.maskseg.maskseg",
            "label": "EMwrap Mask Segmentation",
            "output": "EMwrap"
        },
        "emw-mask-draw": {
            "launcher": "emwrap.base.mask_draw",
            "label": "EMwrap Mask Draw",
            "output": "EMwrap"
        },
        "emw-manual-pick": {
            "launcher": "emwrap.base.manual_pick",
            "label": "EMwrap Manual Picking",
            "output": "ManualPick"
        },
        "emw-geometry-mask": {
            "launcher": "emwrap.base.geometry_mask",
            "label": "EMwrap Geometry Mask",
            "output": "GeometryMask"
        },
        "emw-align-volumes": {
            "launcher": "emwrap.base.align_volumes",
            "label": "EMwrap Align Volumes",
            "output": "EMwrap"
        },
        "emw-warp-mctf": {
            "launcher": "emwrap.warp.warp_mctf",
            "label": "Warp Motion and CTF",
            "output": "WarpMctf"
        },
        "emw-warp-tsalign": {
            "launcher": "emwrap.warp.warp_tsalign",
            "label": "Warp Tilt Series Alignment",
            "output": "WarpTsAlign"
        },
        "emw-missalignment": {
            "launcher": "emwrap.missalignment.miss_alignment",
            "label": "MissAlignment",
            "output": "MissAlignment"
        },
        "emw-warp-reconstruct": {
            "launcher": "emwrap.warp.warp_reconstruct",
            "label": "Warp Reconstruction",
            "output": "WarpReconstruct"
        },
        "emw-warp-otf": {
            "launcher": "emwrap.warp.warp_otf",
            "label": "Warp OTF Preprocessing",
            "output": "WarpOtf"
        }, 
        "emw-pytom-create_template": {
            "launcher": "emwrap.pytom.pytom_create_template",
            "label": "PyTom Create Template",
            "output": "PyTom"
        },
        "emw-pytom": {
            "launcher": "emwrap.pytom.pytom_pipeline",
            "label": "PyTom Template Matching",
            "output": "PyTom"
        },
        "emw-pytme": {
            "launcher": "emwrap.pytme.pytme_pipeline",
            "label": "pyTME Template Matching",
            "output": "PyTME"
        },
        "emw-warp-export_particles": {
            "launcher": "emwrap.warp.warp_export_particles",
            "label": "Warp Export Particles",
            "output": "WarpExportParticles"
        },
        "emw-relion-symmetrize_volume": {"launcher": "emwrap.relion.symmetrize_volume"},
        "emw-relion-mask_create": {"launcher": "emwrap.relion.mask_create"},
        "emw-relion-transform_volume": {
            "launcher": "emwrap.relion.transform_volume",
            "label": "Relion Transform Volume",
            "output": "TransformVolume"
        },
        "emw-warp-mtools_create": {
            "launcher": "emwrap.warp.warp_mtools_create",
            "label": "Warp M Create Population",
            "output": "WarpMCreatePopulation"
        },
        "emw-warp-mtools_add_species": {
            "launcher": "emwrap.warp.warp_mtools_add_species",
            "label": "Warp M Add Species",
            "output": "WarpMAddSpecies"
        },
        "emw-warp-mcore": {
            "launcher": "emwrap.warp.warp_mcore",
            "label": "Warp MCore Refine",
            "output": "WarpMCore"
        },
        "emw-warp-estimate_weights": {
            "launcher": "emwrap.warp.warp_estimate_weights",
            "label": "Warp Estimate Weights",
            "output": "WarpEstimateWeights"
        },
        "emw-warp-mtools_resample": {
            "launcher": "emwrap.warp.warp_mtools_resample",
            "label": "Warp M Resample",
            "output": "WarpMResample"
        },
        "emw-warp-mtools_subset": {
            "launcher": "emwrap.warp.warp_mtools_subset",
            "label": "Warp M Subset Species",
            "output": "WarpMSubset"
        },
        "relion.motioncorr.tomo": {
            "launcher": "emwrap.relion.native",
            "label": "Relion Motion Correction",
            "output": "TiltSeries"
        },
        "relion.ctffind.tomo": {
            "launcher": "emwrap.relion.native",
            "label": "Relion CTF Estimation",
            "output": "TiltSeries"
        },
        "relion.reconstructtomograms": {
            "launcher": "emwrap.relion.native",
            "label": "Relion Reconstruct Tomograms",
            "output": "Tomograms"
        },
        "relion.pseudosubtomo": {
            "launcher": "emwrap.relion.native",
            "label": "Relion Extract Subtomograms",
            "output": "Extract",
            "tomo": True
        },
        "relion.reconstructparticletomo": {
            "launcher": "emwrap.relion.native",
            "label": "Relion Tomo Reconstruct Particles",
            "output": "Reconstruct",
            "tomo": True
        },
        "relion.initialmodel.tomo": {
            "launcher": "emwrap.relion.native",
            "label": "Relion Tomo Initial Volume",
            "output": "InitialModel",
            "tomo": True
        },
        "relion.class3d.tomo": {
            "launcher": "emwrap.relion.native",
            "label": "Relion Tomo 3D Classification",
            "output": "Class3D",
            "tomo": True
        },
        "relion.refine3d.tomo": {
            "launcher": "emwrap.relion.native",
            "label": "Relion Tomo Refine",
            "output": "Refine3D",
            "tomo": True
        },
        "emw-aretomo3": { 
            "launcher": "emwrap.aretomo.aretomo3_pipeline",
            "label": "Aretomo3",
            "output": "Aretomo3"
        },
        "emw-aretomo3-align": {
            "launcher": "emwrap.aretomo.aretomo3_align",
            "label": "Aretomo3 Align",
            "output": "Aretomo3Align"
        },
        "emw-aretomo3-reconstruct": {
            "launcher": "emwrap.aretomo.aretomo3_reconstruct",
            "label": "Aretomo3 Reconstruct",
            "output": "Aretomo3Reconstruct"
        },
        "emw-denoiset": {
            "launcher": "emwrap.aretomo.denoiset",
            "label": "DenoisET",
            "output": "DenoisET"
        }
    }

    # AVAILABLE SINGLE-PARTICLE (SPA) JOBS, kept apart from the tomography ones.
    # They are used by the SPA OTF workflow (see config/workflows/internal/spa-otf.json)
    _spa_jobs = {
        "emw-import-movies": {
            "launcher": "emwrap.base.import_movies",
            "label": "Import Movies",
            "output": "Import"
        },
        "emw-preprocessing": {
            "launcher": "emwrap.mix.preprocessing_pipeline",
            "label": "SPA Preprocessing",
            "output": "Preprocess"
        },
        "emw-rln2d": {
            "launcher": "emwrap.relion.classify2d_pipeline",
            "label": "Relion 2D Classification (batches)",
            "output": "Class2D"
        }
    }

    # JOB TYPES MERGED INTO ANOTHER ONE: {old type: type that replaces it}.
    # The jobs saved with the old type keep it and their folder, and are
    # handled as jobs of the new type (label, form and launcher). The old
    # type is not offered any more: new jobs are created with the new one.
    _job_aliases = {
        "emw-warp-ctfrec": "emw-warp-reconstruct"
    }

    # PACKAGES to group the jobs depending on their prefixes
    _packages = [
        { "name": "emwrap"},
        { "name": "warp", "prefixes": ["emw-warp"] },
        { "name": "relion", "prefixes": ["emw-relion", "relion."] },
        { "name": "pytom", "prefixes": ["emw-pytom"] },
        { "name": "pytme", "prefixes": ["emw-pytme"] },
        { "name": "aretomo", "prefixes": ["emw-aretomo", "emw-denoiset"] },
        { "name": "spa", "prefixes": ["emw-import-movies", "emw-preprocessing", "emw-rln2d"] }
    ]

    @classmethod
    def _get_config(cls, key='', default=None):
        if cls._config is None:
            cls._config = json.loads(os.environ.get('EMWRAP_CONFIG', '{}'))

        return cls._config.get(key, default or {}) if key else cls._config

    @classmethod
    def get_jobs(cls):
        return {**cls._jobs, **cls._spa_jobs}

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
        return cls._packages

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
    def get_job_type(cls, jobtype):
        """ Return the job type that handles this one: the same type or,
        for a type that was merged into another one, that other type. """
        return cls._job_aliases.get(jobtype, jobtype)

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
        """Return the forms directory, shipped alongside the code."""
        return _DEFAULT_FORMS_DIR

    @classmethod
    def get_job_form_file(cls, jobtype):
        return os.path.join(cls.get_forms_dir(),
                            f'{cls.get_job_type(jobtype)}.json')

    @classmethod
    def get_job_form(cls, jobtype):
        if cls.get_job_type(jobtype) in cls.get_jobs():
            jsonFile = cls.get_job_form_file(jobtype)
            if os.path.exists(jsonFile):
                with open(jsonFile) as f:
                    job_form = json.load(f)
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
    def get_workflow_file(cls, workflowId, internal=True):
        """ Return the file of a workflow: from the workflows folder or,
        with internal=True, from its 'internal' sub-folder (code and tests
        only). Returns the path in the workflows folder when not found. """
        fn = f'{workflowId}.json'
        workflowFile = os.path.join(cls.get_workflows_dir(), fn)
        if internal and not os.path.exists(workflowFile):
            internalFile = os.path.join(cls.get_internal_workflows_dir(), fn)
            if os.path.exists(internalFile):
                return internalFile
        return workflowFile

    @classmethod
    def get_workflow(cls, workflowId, internal=True):
        workflowFile = cls.get_workflow_file(workflowId, internal=internal)
        if not os.path.exists(workflowFile):
            raise Exception(f"Workflow file: {Color.red(workflowFile)} does not exists.")
            
        with open(workflowFile) as f:
            return json.load(f)

    @classmethod
    def get_workflows_dir(cls):
        """Return the workflows directory, shipped alongside the code."""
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
        'emh-tomo --update' to populate/refresh a local installation.
        """
        return _DEFAULT_CONFIG_DIR

    @classmethod
    def get_scripts_templates_dir(cls):
        """Return the directory with the .template scripts shipped with the
        code (used by 'emh-tomo --update' to populate the local 'scripts'
        folder). Not to be confused with get_scripts_dir(), which is the
        installed/target scripts directory (from the SCRIPTS env var).
        """
        return _DEFAULT_SCRIPTS_TEMPLATES_DIR

    @classmethod
    def get_workflows(cls):
        """Return title and description metadata for each workflow offered
        to users (the internal ones are not listed)."""
        workflows_dir = cls.get_workflows_dir()
        if not workflows_dir or not os.path.exists(workflows_dir):
            return []

        workflows = []
        for workflow_file in sorted(w for w in os.listdir(workflows_dir)
                                     if w.endswith('.json')):
            workflow_id = os.path.splitext(workflow_file)[0]
            try:
                workflow_def = cls.get_workflow(workflow_id)
                title = workflow_def.get('title') or workflow_def.get('name', workflow_id)
                description = workflow_def.get('description', '')
            except Exception:
                title = workflow_id
                description = ''

            workflows.append({
                'id': workflow_id,
                'file': workflow_file,
                'title': title,
                'description': description,
            })

        return workflows

    @classmethod
    def save_workflow(cls, workflowId, workflowDef):
        workflowFile = cls.get_workflow_file(workflowId)

        if not os.path.exists(workflowFile):
            raise Exception(f"Workflow file: {Color.red(workflowFile)} does not exists.")

        with open(workflowFile, 'w') as f:
            json.dump(workflowDef, f, indent=4)
            f.write('\n')

        return workflowFile

    @classmethod
    def get_emwrap_launcher(cls):
        """Return the launcher prefix for emwrap job modules.

        Uses EMWRAP_CONFIG['programs']['EMWRAP']['launcher'] when set,
        otherwise falls back to DEFAULT_EMWRAP_LAUNCHER ('emh-tomo --launch').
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
        (by default 'emh-tomo --launch').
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
        display_program = program
        scripts_dir = cls.get_scripts_dir()

        if scripts_dir and program.startswith(scripts_dir):
            display_program = program.replace(scripts_dir, '$SCRIPTS')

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
        # 'forms' and 'workflows' are no longer part of EMWRAP_CONFIG; both
        # ship with the code, at fixed locations (see get_forms_dir() and
        # get_workflows_dir()).
        workflows_dir = cls.get_workflows_dir()
        workflows_exists = os.path.exists(workflows_dir)
        workflow_files = []
        workflow_rows = []

        if workflows_exists:
            workflow_files = sorted(w for w in os.listdir(workflows_dir)
                                    if w.endswith('.json'))
            workflow_rows = [
                {
                    'name': workflow_file,
                    'workflow_id': os.path.splitext(workflow_file)[0]
                }
                for workflow_file in workflow_files
            ]

        # NOTE: 'jobs' is no longer part of EMWRAP_CONFIG either; the
        # available job types are defined in ProcessingConfig._jobs
        # (see get_jobs()).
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

        summary = [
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
                'launcher': launcher_info['display'],
                'launcher_status': launcher_info['status'],
                'launcher_status_label': launcher_info['status_label']
            })

        return {
            'summary': summary,
            'workflow_files': workflow_files,
            'workflow_rows': workflow_rows,
            'job_rows': job_rows,
            'program_rows': program_rows
        }
    
    @classmethod
    def check_config(cls):
        """ Check if the current configuration is valid. """
        conf = cls._get_config()

        if not conf:
            raise Exception("Configuration is not valid.")

        report = cls.get_config_report()
        summary = {row['label']: row for row in report['summary']}

        if scripts_dir := cls.get_scripts_dir():
            print(f"\n{Color.cyan('SCRIPTS')}={Color.bold(scripts_dir)}")
        else:
            print(f"\n{Color.cyan('SCRIPTS')}={Color.red(summary['SCRIPTS']['value'])}")

        workflows_dir = cls.get_workflows_dir()
        if os.path.exists(workflows_dir):
            print(f"\n{Color.cyan('WORKFLOWS')}={Color.bold(workflows_dir)}")
            for workflow in report['workflow_files']:
                print(f"  {Color.blue(workflow)}")
        else:
            print(f"\n{Color.cyan('WORKFLOWS')}={Color.red('WORKFLOWS DIR DOES NOT EXIST')}: {workflows_dir}")

        cls.check_job_launchers(conf)
        cls.check_programs(conf)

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

        # 'jobs' are defined in ProcessingConfig._jobs, not in EMWRAP_CONFIG
        for jobName, jobConf in cls.get_jobs().items():
            launcher_line = cls._check_launcher(jobConf)
            print(format_str.format(jobName, launcher_line, ''))

    @classmethod
    def check_programs(cls, conf):
        print(f"\n>>> {Color.warn('PROGRAMS')}")

        headers = ["PROGRAM", "LAUNCHER"]
        format_str = u'{:<30}{:<70}'
        print('\n' + format_str.format(*headers))
        for programName, programConf in conf.get('programs', {}).items():
            launcher_line = cls._check_launcher(programConf)    
            print(format_str.format(programName, launcher_line))
