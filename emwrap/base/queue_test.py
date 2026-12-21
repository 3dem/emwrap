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
""" Queue tests, for the EMhub queue editor and 'emh --config test-queue'.
The dry run renders the job script and the submit command of a test job for
a queue, as a submission would, and checks the script with 'bash -n'.
Nothing is written to the site or submitted. """

import json
import os
import shutil
import subprocess
import tempfile

from .config import ProcessingConfig
from .config_check import check_queue

QUEUE_TESTS_DIR = '.queue-tests'
TEST_JOB_TYPE = 'emw-test-queue'
TEST_JOB_ID = 'Test001'


def get_queue_tests_dir():
    """ Folder of the queue test projects: the 'queue_tests_dir' key of the
    config or <site folder>/.queue-tests (the compute nodes need write
    access there). None without a site folder. """
    folder = ProcessingConfig.get_merged_config().get('queue_tests_dir')
    if folder:
        return os.path.expanduser(folder)
    site_dir = ProcessingConfig.get_site_dir()
    return os.path.join(site_dir, QUEUE_TESTS_DIR) if site_dir else None


def find_queue(name, text=None):
    """ The queue entry (variables expanded) named name: from a site
    config text not saved yet (the EMhub queue editor) or from the loaded
    config. Raises if there is no such queue. """
    if text is not None:
        from .config_edit import SiteConfigEditor
        try:
            raw = json.loads(text)
        except json.JSONDecodeError as e:
            raise Exception(f"Invalid JSON: {e}")
        queues = SiteConfigEditor.expand(raw)[1].get('queues') or []
    else:
        queues = ProcessingConfig.get_queues() or []
    for queue in queues:
        if isinstance(queue, dict) and queue.get('name') == name:
            return queue
    raise Exception(f"Queue '{name}' not found in the config.")


def _job_params(queue, cpus, gpus, qparams):
    """ The params of the test job: queue, CPUs, GPUs and queue params
    (unset ones take the queue defaults, as for jobs created without the
    form). """
    params = {'queue.name': queue['name'], 'cpus': str(cpus or ''),
              'gpus': str(gpus) if gpus else ''}
    for k, v in (qparams or {}).items():
        params[f"queue.param.{queue['name']}.{k}"] = v
    return params


def _bash_check(script):
    """ 'bash -n' on a script text: (ok, output). ok is None without bash. """
    bash = shutil.which('bash')
    if not bash:
        return None, 'bash not found: the syntax of the script is not checked.'
    with tempfile.NamedTemporaryFile('w', suffix='.sh', delete=False) as f:
        f.write(script)
    try:
        p = subprocess.run([bash, '-n', f.name], capture_output=True, text=True,
                           timeout=10)
        output = (p.stdout + p.stderr).replace(f.name, 'job.script').strip()
        return p.returncode == 0, output
    finally:
        os.remove(f.name)


def dry_run(queue, cpus=1, gpus=0, qparams=None):
    """ Dry run of a queue entry (variables expanded) for a test job with
    cpus, gpus and the queue params qparams ({name: value}). Returns:
    - ok: False when a step failed (the next steps are not run);
    - steps: [{id, label, status ('ok', 'warning', 'error' or 'skipped'),
      message, output}] for 'checks', 'render' and 'syntax';
    - script, submit_cmd, script_file: the rendered job script, the
      submit command and where the test job script would be written. """
    from .project_manager import ProjectManager

    result = {'ok': False, 'steps': [], 'script': None, 'submit_cmd': None,
              'script_file': None}
    labels = {'checks': 'Queue settings', 'render': 'Job script',
              'syntax': 'Script syntax'}
    steps = result['steps']

    def step(sid, label, status, message, output=''):
        steps.append({'id': sid, 'label': label, 'status': status,
                      'message': message, 'output': output})
        return status != 'error'

    def skip(*ids):
        for sid in ids:
            step(sid, labels[sid], 'skipped', 'Not run: a previous step failed.')
        return result

    name = queue.get('name') if isinstance(queue, dict) else None
    if name == 'None':
        step('checks', labels['checks'], 'ok',
             "The 'None' queue runs jobs on the machine of the project: "
             "nothing is submitted.")
        result['ok'] = True
        return result

    # 1. Static checks: errors stop here
    check = check_queue(queue)
    errors = [i for i in check['issues'] if i['status'] == 'error']
    warnings = [i for i in check['issues'] if i['status'] != 'error']
    issues = '\n'.join(f"{i['field']}: {i['message']}" for i in errors + warnings)
    if errors:
        step('checks', labels['checks'], 'error',
             f"{len(errors)} error(s) to fix before a job can be submitted.", issues)
        return skip('render', 'syntax')
    step('checks', labels['checks'], 'warning' if warnings else 'ok',
         f"{len(warnings)} warning(s)." if warnings else 'No issues.', issues)

    # 2. The job script and the submit command, as a submission would
    tests_dir = get_queue_tests_dir() or tempfile.gettempdir()
    project = os.path.join(tests_dir, f"{name}-dry-run")
    folder = os.path.join(project, TEST_JOB_ID)
    launcher = ProcessingConfig.get_job_launcher(TEST_JOB_TYPE) or TEST_JOB_TYPE
    job_star = os.path.join(TEST_JOB_ID, 'job.star')
    cmd = f"{launcher} -i {job_star} -o {TEST_JOB_ID}"
    try:
        sub = ProjectManager.renderQueueSubmission(
            queue, cmd, _job_params(queue, cpus, gpus, qparams), folder,
            project, job_id=TEST_JOB_ID)
    except Exception as e:
        step('render', labels['render'], 'error', str(e))
        return skip('syntax')
    result.update(script=sub['script_content'], submit_cmd=sub['submit_cmd'],
                  script_file=sub['script_file'])
    step('render', labels['render'], 'ok',
         f"Rendered for {TEST_JOB_ID} with {cpus or 0} CPU(s) and "
         f"{gpus or 0} GPU(s).", sub['submit_cmd'])

    # 3. The syntax of the rendered script
    ok, output = _bash_check(sub['script_content'])
    if ok is False:
        step('syntax', labels['syntax'], 'error',
             "bash -n finds errors in the job script.", output)
        return result
    step('syntax', labels['syntax'], 'warning' if ok is None else 'ok',
         output if ok is None else 'bash -n: no syntax errors.',
         '' if ok is None else output)
    result['ok'] = True
    return result
