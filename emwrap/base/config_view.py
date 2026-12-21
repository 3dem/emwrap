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
""" The config by layers (built-in, site and the merged one) with the
checks of each entry and file: the data of the EMhub configuration page,
also printed by 'emh --config check' (config_cli). """

import filecmp
import json
import os
import re

from .config import ProcessingConfig, BUILTIN, SITE, _BUILTIN_CONFIG_FILE, _load_json
from .config_check import check_queue, display_path, launcher_info

# Sections of the config shown by layer, the site ones first (programs and
# queues, in the site config template), then the built-in ones (jobs and
# packages); other keys are 'settings'
VIEW_SECTIONS = ('programs', 'queues', 'jobs', 'packages', 'settings')
FILE_KINDS = ('form', 'workflow', 'script')


def get_environment_rows():
    """ Rows of the environment the config depends on, fixed when EMhub
    starts (label, value, status, status_label, details): EMWRAP_CONFIG,
    EMH_HOME and SCRIPTS. """
    site_file = ProcessingConfig.get_site_config_file()
    inline = ProcessingConfig.is_inline_config()
    scripts = ProcessingConfig.get_scripts_dir()
    # ${SCRIPTS} in a site file is always its own scripts folder: an
    # exported SCRIPTS pointing elsewhere is confusing
    site_scripts = ProcessingConfig.get_site_scripts_dir() if site_file else None
    other = bool(scripts and site_scripts and
                 os.path.realpath(scripts) != os.path.realpath(site_scripts))
    if other:
        scripts_row = ('warning', 'Differs', f"Not the scripts folder of the site "
                       f"config: ${{SCRIPTS}} in it is {site_scripts}.")
    elif site_scripts:
        scripts_row = ('ok', 'Set' if scripts else 'Unset',
                       "${SCRIPTS} in the site config is its scripts folder.")
    else:
        scripts_row = ('ok' if scripts else 'warning', 'Set' if scripts else 'Unset',
                       'Scripts folder of the installation.')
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
        {'label': 'SCRIPTS', 'value': scripts or '',
         'status': scripts_row[0], 'status_label': scripts_row[1],
         'details': scripts_row[2]},
    ]


def get_config_view():
    """ The config by layers, for the EMhub configuration page. Returns
    'environment' (rows: label, value, status, status_label, details) and
    'layers': effective (merged), builtin and site, each with id, file,
    text (the JSON as written, the merged one for effective), error (and
    error_line), inline (legacy EMWRAP_CONFIG) and the rows of each section
    (see _view_rows), plus 'files' (see _file_rows: forms, workflows and
    scripts).
    It does not raise: a site config that does not parse gives its error
    and no effective layer. """
    site_file = ProcessingConfig.get_site_config_file()
    inline = ProcessingConfig.is_inline_config()
    env_value = os.environ.get('EMWRAP_CONFIG', '').strip()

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
                     if inline and _is_json(env_value) else env_value)}
    effective = {'id': 'effective', 'file': None, 'error': None, 'text': ''}

    merged = None
    try:
        builtin_conf = ProcessingConfig.get_builtin_config()
    except Exception as e:
        builtin_conf, builtin['error'] = {}, str(e)
    try:
        site_conf = ProcessingConfig.get_site_config()
        merged = ProcessingConfig.get_merged_config()
    except Exception as e:
        site_conf, site['error'] = {}, str(e)
        effective['error'] = ("The site config has an error, fix it to see "
                              "the merged config.")
    for layer in (builtin, site):
        layer['error_line'] = _error_line(layer['error'])

    unresolved = (set(ProcessingConfig.get_unresolved_variables())
                  if merged is not None else set())
    layers = (builtin_conf, site_conf, merged, unresolved)
    if merged is not None:
        # In the order of the sections: site ones first, then built-in
        order = [k for k in VIEW_SECTIONS if k in merged]
        ordered = {k: merged[k] for k in order + [k for k in merged if k not in order]}
        effective['text'] = json.dumps(ordered, indent=4)
        effective['sections'] = _view_rows(merged, 'effective', layers)
    else:
        effective['sections'] = {s: [] for s in VIEW_SECTIONS}
    builtin['sections'] = _view_rows(builtin_conf, BUILTIN, layers)
    site['sections'] = _view_rows(site_conf, SITE, layers)
    # The files of each layer: forms, workflows and scripts
    for layer, lid in ((effective, 'effective'), (builtin, BUILTIN), (site, SITE)):
        try:
            rows = [] if layer['error'] and lid == 'effective' else _file_rows(lid, merged)
        except Exception as e:
            rows = [{'name': 'files', 'value': '', 'details': str(e), 'flags': [],
                     'origin': lid, 'status': 'error', 'status_label': 'Error',
                     'find': None, 'kind': None, 'category': lid, 'workflow_id': None}]
        layer['sections']['files'] = rows

    # What the editor needs (EMhub, admins): the signature of the site file
    # to save it back, and the site scripts used by each entry
    from .config_edit import SiteConfigEditor, file_sig
    site['sig'] = file_sig(site_file) if site_file else None
    site['has_backup'] = SiteConfigEditor.has_backup(site_file)
    if merged is not None:
        uses = {}
        for fn in list_files(ProcessingConfig.get_site_scripts_dir(), 'script'):
            for user in script_users(fn, merged):
                uses.setdefault(user, []).append(fn)
        for layer in (effective, site):
            for section in ('programs', 'jobs', 'queues'):
                for row in layer['sections'].get(section, []):
                    row['scripts'] = uses.get(f"{section}: {row['name']}", [])
    site['unresolved'] = sorted(unresolved)

    return {'environment': get_environment_rows(),
            'layers': [effective, builtin, site]}


def _view_rows(config, layer, layers):
    """ Rows of each section of a layer's config (see get_config_view):
    name, value (launcher, prefixes...), details, flags, origin, status,
    status_label and find (regex of the entry in the JSON). The status of a
    site or built-in entry is the one of the merged entry, when there is
    one. layers: (builtin, site, merged, unresolved variables). """
    builtin_conf, site_conf, merged, unresolved = layers
    sections = {s: [] for s in VIEW_SECTIONS}
    merged = merged or {}

    def _origin(section, name):
        if layer == BUILTIN:
            return BUILTIN
        if section == 'settings':
            in_builtin = name in (builtin_conf or {})
            in_site = name in (site_conf or {})
            return ('builtin+site' if in_builtin and in_site
                    else SITE if in_site else BUILTIN)
        return ProcessingConfig.get_origin(section, name) or (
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
        info = (launcher_info(mconf) if mconf.get('launcher')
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
        # Hidden jobs (e.g. emw-test-queue) are not created from a form
        if status == 'ok' and layer != SITE and mconf.get('visible', True):
            form = (ProcessingConfig.get_job_form_file(name) if layer != BUILTIN else
                    os.path.join(ProcessingConfig.get_forms_dir(), f'{name}.json'))
            if not os.path.exists(form):
                status, label = 'warning', 'No form'
        # emwrap modules run through the EMWRAP program: show the module
        launcher = mconf.get('launcher', '')
        value = launcher if launcher.startswith('emwrap.') else info['display']
        _row('jobs', name, value, _key_find(name),
             _origin('jobs', name), status, label, details, flags)

    for name, conf in (config.get('programs') or {}).items():
        info = launcher_info(conf or {})
        extra = ', '.join(f'{k}: {v}' for k, v in (conf or {}).items()
                          if k != 'launcher')
        _row('programs', name, info['display'], _key_find(name),
             _origin('programs', name), info['status'],
             info['status_label'], extra)

    for queue in config.get('queues') or []:
        if not isinstance(queue, dict):
            continue
        name = queue.get('name')
        check = check_queue(queue)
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
        value = ', '.join(display_path(queue[k].split()[0])
                          for k in ('template', 'submit')
                          if isinstance(queue.get(k), str) and queue[k].strip())
        _row('queues', name, value, _name_find(name),
             _origin('queues', name), status, label, details)
        sections['queues'][-1]['queue'] = check

    for package in config.get('packages') or []:
        name = package.get('name')
        _row('packages', name, ', '.join(package.get('prefixes') or []),
             _name_find(name), _origin('packages', name))

    unresolved = unresolved if layer != BUILTIN else set()
    for key, value in config.items():
        if key in VIEW_SECTIONS:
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


def file_folders():
    """ Folders of the files of each layer and kind: {(layer, kind): path}. """
    pc = ProcessingConfig
    return {(BUILTIN, 'form'): pc.get_forms_dir(),
            (BUILTIN, 'workflow'): pc.get_workflows_dir(),
            (BUILTIN, 'script'): os.path.join(pc.get_config_dir(), 'scripts'),
            (SITE, 'form'): pc.get_site_forms_dir(),
            (SITE, 'workflow'): pc.get_site_workflows_dir(),
            (SITE, 'script'): pc.get_site_scripts_dir()}


def list_files(folder, kind):
    if not folder or not os.path.isdir(folder):
        return []
    return sorted(f for f in os.listdir(folder)
                  if not f.startswith('.')
                  and os.path.isfile(os.path.join(folder, f))
                  and (kind == 'script' or f.endswith('.json')))


def script_users(name, merged):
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


def _file_rows(layer, merged):
    """ Rows of the files of a layer (the 'files' section of
    get_config_view): the forms, workflows and scripts of the built-in or
    the site folders. For the effective layer, the ones used: a site form
    or workflow overrides the built-in one with the same name, and the
    scripts are the site ones (the built-in ones are templates to copy
    there). Same keys as the rows of _view_rows (find is None), plus kind
    ('form', 'workflow' or 'script'), category (the layer of the file) and
    workflow_id. merged: the merged config (None if it does not load), a
    form needs its job and a script shows the entries that use it. """
    folders = file_folders()
    found = {}
    for kind in FILE_KINDS:
        if layer != 'effective':
            layers = [layer]
        else:
            layers = [SITE] if kind == 'script' else [BUILTIN, SITE]
        for category in layers:
            folder = folders[(category, kind)]
            for fn in list_files(folder, kind):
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
            _script_row(row, folders, merged)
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


def _script_row(row, folders, merged):
    """ Details of a script row: a built-in template (copied to the site or
    not) or a site script (from a template, changed, not executable, the
    config entries that use it). """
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
    users = script_users(fn, merged) if merged else []
    row['details'] = ('Used by ' + ', '.join(users) if users else
                      'Not referenced in the config')
    if fn.endswith('.sh') and not os.access(path, os.X_OK):
        row.update(status='warning', status_label='Not executable')


def read_layer_file(kind, category, name):
    """ Text of a file listed in the 'files' section of get_config_view:
    kind ('form', 'workflow' or 'script'), category (builtin or site) and
    name (the file name, e.g. emw-import-ts.json). Only files of those
    folders are read. Returns {'path', 'text', 'sig', 'has_backup'}. """
    folder = file_folders().get((category, kind))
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


def _is_json(text):
    try:
        json.loads(text)
        return True
    except Exception:
        return False
