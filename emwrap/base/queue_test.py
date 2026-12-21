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

- Dry run (dry_run): renders the job script and the submit command of a
  test job for a queue, as a submission would, and checks the script with
  'bash -n'. Nothing is written or submitted.
- Test job (submit_test, test_status, list_tests, delete_tests): submits
  the hidden emw-test-queue job (this module, run on the node) in a small
  test project of the queue tests folder, with the queue's own submit
  command. The job writes what the node sees (host, CPUs, GPUs, emwrap,
  EMWRAP_CONFIG, program launchers) to its folder.
"""

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time

from .config import ProcessingConfig
from .config_check import check_queue

QUEUE_TESTS_DIR = '.queue-tests'
TEST_JOB_TYPE = 'emw-test-queue'
TEST_JOB_ID = 'Test001'
TEST_FILE = 'test.json'      # In the test project: the submission
RESULT_FILE = 'result.json'  # In the test job folder: what the node saw
_TEST_ID_RE = re.compile(r'^[\w.-]+-\d{8}-\d{6}(-\d+)?$')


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


# ------------------------- Test job (server side) -------------------------

def _read_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _write_json(path, data):
    tmp = f'{path}.tmp'
    with open(tmp, 'w') as f:
        json.dump(data, f, indent=4)
    os.replace(tmp, path)


def _tail(path, head=150, tail=60):
    """ The text of a job output file: its first and last lines when long
    (the scheduler may add a long report at the end, e.g. LSF). """
    try:
        with open(path, errors='replace') as f:
            lines = f.readlines()
    except OSError:
        return None
    if len(lines) > head + tail:
        lines = lines[:head] + [f'... ({len(lines) - head - tail} lines)\n'] + lines[-tail:]
    return ''.join(lines)


def _same_path(a, b):
    return bool(a and b) and os.path.realpath(a) == os.path.realpath(b)


def _inspect_summary(r):
    """ A line for the output of a queue 'inspect' command: the state of
    the job (and the verdict) for the JSON of lsf_inspect_job.sh. """
    data = r.get('data') if r.get('format') == 'json' else None
    if isinstance(data, dict) and isinstance(data.get('job'), dict):
        job = data['job']
        line = str(job.get('status') or '?')
        if job.get('exec_host'):
            line += f" on {job['exec_host']}"
        verdict = (data.get('verdict') or {}).get('summary')
        return f"{line}: {verdict}" if verdict else line
    return r.get('command') or ''



def _tests_dir(create=False):
    folder = get_queue_tests_dir()
    if not folder:
        raise Exception("There is no site config folder for the queue tests: "
                        "set EMWRAP_CONFIG to a site file, or 'queue_tests_dir'.")
    if create:
        os.makedirs(folder, exist_ok=True)
    return folder


def _test_path(test_id):
    """ The folder of a test run, checked to be one in the tests folder. """
    if not test_id or not _TEST_ID_RE.match(str(test_id)):
        raise Exception(f"Invalid queue test id: {test_id!r}")
    path = os.path.join(_tests_dir(), test_id)
    if not os.path.exists(os.path.join(path, TEST_FILE)):
        raise Exception(f"Queue test not found: {test_id}")
    return path


def submit_test(queue, cpus=1, gpus=0, qparams=None):
    """ Submit the test job of a queue entry (variables expanded) with its
    own submit command, in a new test project of the queue tests folder.
    Errors of the queue settings refuse it. Returns test_status. """
    from .project_manager import ProjectManager

    name = queue.get('name') if isinstance(queue, dict) else None
    if not name or name == 'None':
        raise Exception("Only a cluster queue can be tested with a job: the "
                        "'None' queue runs jobs on the machine of the project.")
    errors = [f"{i['field']}: {i['message']}" for i in check_queue(queue)['issues']
              if i['status'] == 'error']
    if errors:
        raise Exception("Fix the queue settings first: " + '; '.join(errors))
    launcher = ProcessingConfig.get_job_launcher(TEST_JOB_TYPE)
    if not launcher:
        raise Exception(f"No launcher for the {TEST_JOB_TYPE} job in the config.")

    tests_dir = _tests_dir(create=True)
    safe = re.sub(r'[^\w.-]', '_', name)
    base = f"{safe}-{time.strftime('%Y%m%d-%H%M%S')}"
    test_id, n = base, 1
    while os.path.exists(os.path.join(tests_dir, test_id)):
        n += 1
        test_id = f'{base}-{n}'
    project = os.path.join(tests_dir, test_id)
    folder = os.path.join(project, TEST_JOB_ID)
    os.makedirs(folder)

    record = {'id': test_id, 'queue': name, 'cpus': cpus, 'gpus': gpus,
              'params': qparams or {}, 'submitted': time.time(),
              'queue_entry': queue, 'job_id': None}
    try:
        sub = ProjectManager.renderQueueSubmission(
            queue, f"{launcher} -o {TEST_JOB_ID}",
            _job_params(queue, cpus, gpus, qparams), folder, project,
            job_id=TEST_JOB_ID)
        with open(sub['script_file'], 'w') as f:
            f.write(sub['script_content'])
        record.update(script_file=sub['script_file'], submit_cmd=sub['submit_cmd'])
        # As ProjectManager._executeQueueSubmission runs it
        p = subprocess.run(shlex.split(sub['submit_cmd']), capture_output=True,
                           text=True, timeout=120)
        record['submit'] = {'returncode': p.returncode, 'stdout': p.stdout,
                            'stderr': p.stderr}
        if p.returncode == 0:
            record['job_id'] = ProjectManager.parseSubmitOutput(p.stdout)
    except Exception as e:
        record['submit'] = {'returncode': None, 'stdout': '', 'stderr': '',
                            'error': str(e)}
    if record['job_id']:
        with open(os.path.join(folder, ProjectManager.JOB_CLUSTER_ID_FILE), 'w') as f:
            f.write(record['job_id'])
    _write_json(os.path.join(project, TEST_FILE), record)
    return test_status(test_id)


def _state(record, folder):
    if not record.get('job_id'):
        return 'failed'
    if os.path.exists(os.path.join(folder, RESULT_FILE)):
        return 'done'
    if os.path.exists(os.path.join(folder, 'run.out')) or \
            os.path.exists(os.path.join(folder, 'run.err')):
        return 'running'
    return 'waiting'


def test_status(test_id, inspect=True):
    """ The status of a test run: its submission (raw output and job id),
    the scheduler state from the queue 'inspect' command (with inspect),
    run.out / run.err and what the node saw. 'state': failed (not
    submitted), waiting, running or done; 'steps' as in dry_run. """
    from emtools.hpc import ClusterJob

    project = _test_path(test_id)
    folder = os.path.join(project, TEST_JOB_ID)
    record = _read_json(os.path.join(project, TEST_FILE)) or {}
    queue = record.get('queue_entry') or {}
    job_id = record.get('job_id')
    sub = record.get('submit') or {}
    state = _state(record, folder)
    result = _read_json(os.path.join(folder, RESULT_FILE))
    status = {'id': test_id, 'queue': record.get('queue'), 'job_id': job_id,
              'submitted': record.get('submitted'), 'state': state,
              'cpus': record.get('cpus'), 'gpus': record.get('gpus'),
              'submit_cmd': record.get('submit_cmd'), 'submit': sub,
              'script_file': record.get('script_file'), 'folder': folder,
              'run_out': _tail(os.path.join(folder, 'run.out')),
              'run_err': _tail(os.path.join(folder, 'run.err')),
              'inspect': None, 'result': result, 'steps': []}
    steps = status['steps']

    def step(sid, label, st, message, output=''):
        steps.append({'id': sid, 'label': label, 'status': st,
                      'message': message, 'output': output})

    # 1. Submission: the raw output and the job id parsed from it
    raw = '\n'.join(t for t in (sub.get('stdout', '').strip(),
                                sub.get('stderr', '').strip(),
                                sub.get('error', '')) if t)
    if job_id:
        step('submit', 'Submission', 'ok', f"Submitted, cluster job id {job_id}.", raw)
    elif sub.get('error'):
        step('submit', 'Submission', 'error', f"Not submitted: {sub['error']}")
    elif sub.get('returncode'):
        step('submit', 'Submission', 'error',
             f"The submit command failed (exit {sub['returncode']}).", raw)
    else:
        step('submit', 'Submission', 'error',
             "The submit command printed no job id (only digits are expected "
             "on its output, see lsf_submit.sh / slurm_submit.sh).", raw)

    # 2. The scheduler, with the inspect command of the queue
    if not job_id:
        step('scheduler', 'Scheduler', 'skipped', 'Not submitted.')
    elif not queue.get('inspect'):
        step('scheduler', 'Scheduler', 'skipped', "The queue has no 'inspect' command.")
    elif inspect and state != 'done':
        try:
            r = ClusterJob.inspect(queue['inspect'], job_id, timeout=30)
            text = r.get('text') if r.get('format') == 'text' else json.dumps(r.get('data'), indent=2)
            status['inspect'] = text
            step('scheduler', 'Scheduler', 'ok', _inspect_summary(r), text or '')
        except Exception as e:
            step('scheduler', 'Scheduler', 'warning', f"Inspect failed: {e}")
    else:
        step('scheduler', 'Scheduler', 'skipped',
             'The job ran.' if state == 'done' else 'Not checked.')

    # 3. The job on the node
    err = (status['run_err'] or '').strip()
    if state == 'done':
        step('run', 'Job', 'warning' if err else 'ok',
             f"Ran on {result.get('host')}." + (' It wrote to run.err.' if err else ''),
             err)
    elif state in ('waiting', 'running'):
        step('run', 'Job', 'pending',
             'Running: no result yet.' if state == 'running' else
             'Waiting for the scheduler to start the job.', err)
    else:
        step('run', 'Job', 'skipped', 'Not submitted.')

    # 4. What the node saw: the same emwrap and config, the programs
    if result:
        notes, st = [], 'ok'
        if result.get('error'):
            notes.append(f"The config can not be loaded on the node: {result['error']}")
            st = 'error'
        from emwrap import __version__
        if result.get('emwrap') and result['emwrap'] != __version__:
            notes.append(f"emwrap {result['emwrap']} on the node, {__version__} here.")
            st = st if st == 'error' else 'warning'
        site_file = ProcessingConfig.get_site_config_file()
        if site_file and not _same_path(result.get('site_file'), site_file):
            notes.append(f"EMWRAP_CONFIG on the node: {result.get('emwrap_config') or 'not set'}.")
            st = st if st == 'error' else 'warning'
        missing = [p['name'] for p in result.get('programs', []) if p['status'] != 'ok']
        if missing:
            notes.append("Programs not found on the node: " + ', '.join(missing))
            st = st if st == 'error' else 'warning'
        env = result.get('env') or {}
        node = env.get('node') or {}
        ngpus = len(node.get('gpus') or [])
        gpus = env.get('gpus') or 0
        step('node', 'Node', st,
             f"{env.get('host') or result.get('host')}: {env.get('cpus')} of "
             f"{node.get('cpus')} CPUs, {gpus} of {ngpus} GPU(s)"
             + (f" ({env['gpu_type']})" if gpus and env.get('gpu_type') else '')
             + f", CUDA_VISIBLE_DEVICES={env.get('cuda_visible_devices') or '-'}.",
             '\n'.join(notes))
    return status


def list_tests(queue=None):
    """ The test runs (newest first), of one queue or all: id, queue,
    submitted, job_id and state (without asking the scheduler). """
    folder = get_queue_tests_dir()
    if not folder or not os.path.isdir(folder):
        return []
    tests = []
    for name in os.listdir(folder):
        record = _read_json(os.path.join(folder, name, TEST_FILE)) if \
            _TEST_ID_RE.match(name) else None
        if not record or (queue and record.get('queue') != queue):
            continue
        tests.append({'id': name, 'queue': record.get('queue'),
                      'submitted': record.get('submitted'),
                      'job_id': record.get('job_id'),
                      'state': _state(record, os.path.join(folder, name, TEST_JOB_ID))})
    return sorted(tests, key=lambda t: t['submitted'] or 0, reverse=True)


def delete_tests(queue=None, test_id=None):
    """ Delete one test run (test_id) or all of a queue (or all), cancelling
    with the queue 'cancel' command the jobs that did not run. Returns the
    number of test runs deleted. """
    from emtools.hpc import ClusterJob

    ids = [test_id] if test_id else [t['id'] for t in list_tests(queue)]
    for tid in ids:
        path = _test_path(tid)
        record = _read_json(os.path.join(path, TEST_FILE)) or {}
        cancel = (record.get('queue_entry') or {}).get('cancel')
        if cancel and record.get('job_id') and \
                _state(record, os.path.join(path, TEST_JOB_ID)) != 'done':
            try:
                ClusterJob.run(cancel, record['job_id'])
            except Exception:
                pass  # Already finished or not known to the scheduler
        shutil.rmtree(path)
    return len(ids)


# ------------------------- Test job (on the node) -------------------------

def node_report():
    """ What a job sees where it runs: host, CPUs, GPUs (ComputingEnv),
    emwrap version, Python, EMWRAP_CONFIG and the program launchers of the
    config. It never fails: a config error is reported in 'error'. """
    import getpass
    from emtools.hpc import ComputingEnv
    from emwrap import __version__
    from .config_check import launcher_info

    report = {'time': time.time(), 'host': None, 'emwrap': __version__,
              'python': sys.executable, 'cwd': os.getcwd(),
              'emwrap_config': os.environ.get('EMWRAP_CONFIG', '')[:300],
              'site_file': None, 'programs': [], 'error': None}
    try:
        report['user'] = getpass.getuser()
    except Exception:
        report['user'] = None
    # The CPUs given by the scheduler (it may not pin them to the job)
    cpus = next((int(os.environ[v]) for v in ('LSB_DJOB_NUMPROC', 'SLURM_CPUS_PER_TASK')
                 if str(os.environ.get(v, '')).isdigit()), None)
    if cpus is None:
        cpus = (len(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity')
                else os.cpu_count())
    # The GPUs given by the scheduler: the visible ones (CUDA ids)
    visible = [v for v in os.environ.get('CUDA_VISIBLE_DEVICES', '').split(',') if v.strip()]
    env = ComputingEnv.collect(gpu_ids=range(len(visible)), cpus=cpus)
    report.update(env=env, host=env.get('host'))
    try:
        report['site_file'] = ProcessingConfig.get_site_config_file()
        for name, conf in sorted((ProcessingConfig.get_programs() or {}).items()):
            info = launcher_info(conf if isinstance(conf, dict) else {'launcher': conf})
            report['programs'].append({'name': name, 'program': info.get('program'),
                                       'status': info['status'],
                                       'status_label': info['status_label']})
    except Exception as e:
        report['error'] = str(e)
    return report


def main():
    """ emw-test-queue: write the node report to the job folder (-o). """
    import argparse
    from emtools.hpc import ComputingEnv

    p = argparse.ArgumentParser(prog=TEST_JOB_TYPE)
    p.add_argument('-i', '--input', help='job.star (not used)')
    p.add_argument('-o', '--output', required=True, help='Job folder')
    args, _ = p.parse_known_args()
    os.makedirs(args.output, exist_ok=True)
    report = node_report()
    print('\n'.join(ComputingEnv.lines(report['env'])))
    print(f"emwrap {report['emwrap']}, Python {report['python']}")
    print(f"EMWRAP_CONFIG: {report['site_file'] or report['emwrap_config'] or 'not set'}")
    if report['error']:
        print(f"ERROR loading the config: {report['error']}", file=sys.stderr)
    for prog in report['programs']:
        print(f"  {prog['name']:<20} {prog['status_label']:<20} {prog['program'] or ''}")
    _write_json(os.path.join(args.output, RESULT_FILE), report)


if __name__ == '__main__':
    main()
