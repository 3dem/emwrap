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
""" Printing of 'emh --config list' and 'emh --config check'. The check
prints the same view (and checks) as the EMhub configuration page, see
config_view. """

import json
import sys

from emtools.utils import Color

from .config import ProcessingConfig, SITE
from .config_view import get_config_view

_ORIGINS = {'site': 'site', 'builtin+site': 'overrides built-in',
            'removed': 'removed', 'builtin': 'built-in'}


def print_config():
    """ The merged config, as JSON. """
    print(json.dumps(ProcessingConfig.get_merged_config(), indent=4))


def _status(row):
    color = {'ok': Color.green, 'error': Color.red}.get(row['status'], Color.warn)
    return color(row['status_label'])


def _table(title, headers, rows):
    """ Print the rows (tuples of str) under the headers, each column as
    wide as its longest value (the last one is not padded). """
    print(f"\n>>> {Color.warn(title)}\n")
    rows = [[str(v) for v in row] for row in rows]
    widths = [max(len(r[i]) for r in [headers] + rows) + 2
              for i in range(len(headers) - 1)]
    fmt = ''.join(f'{{:<{w}}}' for w in widths) + '{}'
    print(fmt.format(*headers))
    for row in rows:
        print(fmt.format(*row))


def check_config():
    """ Print the config by layers with the checks of each entry and file,
    and raise when there are errors: a layer that does not load, forms or
    workflows that do not parse, site forms without a job and queues that
    can not submit (the ones a site config save refuses). Missing programs
    are shown but are not errors: they depend on the machine. """
    view = get_config_view()
    effective, builtin, site = view['layers']
    for layer in (builtin, site):
        if layer['error']:
            raise Exception(f"Configuration is not valid: {layer['error']}")
    sections = effective['sections']
    errors = []

    print(f"\n>>> {Color.warn('CONFIG LAYERS')}\n")
    print(f"{Color.cyan('BUILTIN'):<20} {Color.bold(builtin['file'])}")
    if site['file']:
        print(f"{Color.cyan('SITE'):<20} {Color.bold(site['file'])}")
    elif site['inline']:
        print(f"{Color.cyan('SITE'):<20} " + Color.red(
            "Inline JSON in EMWRAP_CONFIG (Deprecated) Use the path of a site file."))
    else:
        print(f"{Color.cyan('SITE'):<20} {Color.red('EMWRAP_CONFIG is not set')}")
    for row in view['environment'][1:]:  # EMH_HOME, SCRIPTS
        value = Color.bold(row['value']) if row['value'] else Color.red(row['status_label'])
        print(f"{Color.cyan(row['label']):<20} {value}")
    if site['unresolved']:
        print(f"\n{Color.red('UNRESOLVED VARIABLES')} (left as written): "
              f"{', '.join(site['unresolved'])}")

    entries = [(s, r) for s, rows in site['sections'].items() if s != 'files'
               for r in rows if s == 'settings' or r['origin'] != 'builtin']
    if entries:
        print(f"\n{Color.cyan('SITE ENTRIES')}")
        for section, row in entries:
            print(f"  {section:<10} {str(row['name']):<35} "
                  f"{_ORIGINS.get(row['origin'], row['origin'])}")

    # Files: the workflows, and the site forms and scripts (the built-in
    # forms only when they have a problem)
    files = [r for r in sections.get('files', [])
             if r['kind'] == 'workflow' or r['category'] == SITE
             or r['status'] in ('error', 'warning')]
    _table('FILES', ['KIND', 'NAME', 'LAYER', 'STATUS'],
           [(r['kind'], r['name'], _ORIGINS.get(r['origin'], r['origin']),
             _status(r) + (f" {r['details']}" if r['status'] != 'ok' else ''))
            for r in files])
    errors += [f"{r['name']}: {r['details']}" for r in files if r['status'] == 'error']

    _table('JOBS', ['JOB', 'LAUNCHER', 'STATUS'],
           [(r['name'], r['value'], _status(r)) for r in sections.get('jobs', [])])
    _table('PROGRAMS', ['PROGRAM', 'LAUNCHER', 'STATUS'],
           [(r['name'], r['value'], _status(r)) for r in sections.get('programs', [])])

    # Each queue with its issues under it
    queues = sections.get('queues', [])
    print(f"\n>>> {Color.warn('QUEUES')}\n")
    fmt = '{:<%d}{:<%d}{}' % (max([5] + [len(str(r['name'])) for r in queues]) + 2,
                              max([16] + [len(r['value'] or r['details']) for r in queues]) + 2)
    print(fmt.format('QUEUE', 'TEMPLATE, SUBMIT', 'STATUS'))
    for row in queues:
        print(fmt.format(str(row['name']), row['value'] or row['details'], _status(row)))
        for issue in row['queue']['issues']:
            color = Color.red if issue['status'] == 'error' else Color.warn
            print(f"    {issue['field']}: {color(issue['message'])}")
            if issue['status'] == 'error':
                errors.append(f"queues: {row['name']}: {issue['message']}")

    if errors:
        sys.stdout.flush()  # The tables above, before the error
        raise Exception(f"Configuration is not valid, {len(errors)} "
                        f"error(s):\n  " + '\n  '.join(errors))


def test_queue(name, cpus=1, gpus=0):
    """ Print the dry run of a queue (emwrap.base.queue_test.dry_run): each
    step with its output, the submit command and the job script. Raises
    when a step fails. """
    from .queue_test import dry_run, find_queue

    result = dry_run(find_queue(name), cpus=cpus, gpus=gpus)
    colors = {'ok': Color.green, 'error': Color.red, 'skipped': str}
    print(f"\n>>> {Color.warn('DRY RUN')} of queue {Color.bold(name)}\n")
    for s in result['steps']:
        status = colors.get(s['status'], Color.warn)(s['status'].upper())
        print(f"{s['label']:<18}{status}  {s['message']}")
        for line in (s['output'] or '').splitlines():
            print(f"    {line}")
    if result['script'] is not None:
        print(f"\n>>> {Color.warn('SUBMIT')}\n\n{result['submit_cmd']}")
        print(f"\n>>> {Color.warn('JOB SCRIPT')} ({result['script_file']})\n")
        print(result['script'])
    if not result['ok']:
        sys.stdout.flush()
        raise Exception(f"The dry run of queue '{name}' failed.")
