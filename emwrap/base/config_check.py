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
""" Checks of config entries (launchers, queues), used by the config view
(EMhub configuration page and 'emh --config check') and before saving the
site config (config_edit). Jobs do not need them: see config.py. """

import os
import re
import shutil
import string
import sys

from .config import ProcessingConfig, CONFIG_FILE_NAME, _load_json

# Placeholders that every queue template can use, set by
# ProjectManager._prepareQueueSubmission (keep in sync)
QUEUE_PLACEHOLDERS = ('command', 'cpus', 'gpus', 'gpu_line', 'jobId',
                      'job_out', 'job_err', 'queue_name', 'working_dir')
QUEUE_KEYS = ('name', 'label', 'template', 'submit', 'cancel', 'inspect',
              'params', 'gpu_line', 'cores_per_gpu', 'cpu_only', 'mappings')
GPU_LINE_PLACEHOLDERS = ('gpus', 'gpu_type', 'mig')


def format_fields(text):
    """ Placeholders of a format string ({name}), raises ValueError when it
    does not parse (e.g. an unmatched brace). """
    return {f.split('.')[0].split('[')[0]
            for _, f, _, _ in string.Formatter().parse(text) if f}


def display_path(path):
    """ Shorter path for display: the site scripts folder as
    ${SITE_SCRIPTS} and the SCRIPTS folder as $SCRIPTS. """
    for folder, var in [(ProcessingConfig.get_site_scripts_dir(), '${SITE_SCRIPTS}'),
                        (ProcessingConfig.get_scripts_dir(), '$SCRIPTS')]:
        if folder and path.startswith(folder.rstrip(os.sep) + os.sep):
            return var + path[len(folder.rstrip(os.sep)):]
    return path


def program_exists(program):
    return (os.path.exists(program) or program == sys.executable
            or bool(shutil.which(program)))


def launcher_info(item):
    """ The program of an entry's 'launcher' (emwrap modules resolved with
    the EMWRAP program) and whether it exists: launcher, program,
    arguments, display_program, display, exists, status, status_label. """
    raw_launcher = item.get('launcher', '')
    launcher = raw_launcher

    if not launcher:
        return {'launcher': '', 'program': '', 'arguments': '',
                'display_program': '', 'display': 'MISSING launcher.',
                'exists': False, 'status': 'error', 'status_label': 'Missing'}

    if launcher.startswith('emwrap.'):
        try:
            launcher = ProcessingConfig.resolve_launcher(launcher)
        except Exception as exc:
            return {'launcher': raw_launcher, 'program': '', 'arguments': '',
                    'display_program': '', 'display': str(exc), 'exists': False,
                    'status': 'error', 'status_label': 'Unresolved'}

    parts = launcher.split()
    program = parts[0]
    arguments = ' '.join(parts[1:])
    display_program = display_path(program)
    exists = program_exists(program)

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


def check_queue(queue):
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
        if key not in QUEUE_KEYS:
            issue(key, f"'{key}' is not a queue setting: it is not used.", 'warning')

    site_scripts = ProcessingConfig.get_site_scripts_dir()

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
            fields = format_fields(command)
        except ValueError as e:
            issue(key, f"Invalid placeholder: {e}.")
            continue
        if placeholder not in fields:
            issue(key, f"'{key}' must use {{{placeholder}}}.",
                  'error' if key == 'submit' else 'warning')
        if extra := fields - {placeholder}:
            issue(key, f"Unknown placeholder(s): {', '.join(sorted(extra))}.")
        info = launcher_info({'launcher': command})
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
        if pname in QUEUE_PLACEHOLDERS:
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
                fields = format_fields(content)
            except ValueError as e:
                issue('template.file', f"Invalid placeholder in the template: {e} "
                                       f"(write {{{{ and }}}} for literal braces).",
                      'warning')
                fields = set()
            except OSError as e:
                issue('template.file', f"Can not read the template: {e}", 'warning')
                fields = set()
            for field in sorted(fields):
                source = ('builtin' if field in QUEUE_PLACEHOLDERS else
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
            extra = format_fields(str(gpu_line)) - set(GPU_LINE_PLACEHOLDERS)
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


def get_queue_presets():
    """ Starting points for a new queue (EMhub queue editor): the LSF and
    SLURM queues of the site config template, as written (with
    ${SITE_SCRIPTS}), and the script templates they use with whether the
    site scripts folder has them ('missing' can be copied there). """
    try:
        template = _load_json(os.path.join(ProcessingConfig.get_config_dir(),
                                           f'{CONFIG_FILE_NAME}.template'))
    except Exception:
        return []
    site_scripts = ProcessingConfig.get_site_scripts_dir() or ''
    presets, seen = [], set()
    for queue in template.get('queues') or []:
        scheduler = check_queue(queue)['scheduler']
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
