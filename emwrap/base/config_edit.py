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
Editing the site layer of the emwrap config (EMhub Configuration > EMwrap,
admins only): the site emwrap_config.json, one of its entries, and the
files of its forms, workflows and scripts folders.

Every write:
- is checked first and never leaves an invalid site config (it is applied
  at once, and a syntax error stops loading everything);
- is refused if the file changed since it was read (signature given back
  by the client, see file_sig);
- goes only inside the site folder (ProcessingConfig.check_writable);
- is atomic, with the previous version in <site>/.history/ (undo_last_save
  restores it).
The built-in layer is never written.
"""

import datetime as dt
import json
import os
import shutil
import stat
import subprocess

from emtools.utils import Path

from .config import ProcessingConfig, BUILTIN, SITE, CONFIG_FILE_NAME
from .config_check import check_queue, launcher_info
from .config_view import file_folders

HISTORY_DIR = '.history'
HISTORY_KEEP = 20  # backups kept per file

# Sections of the site config: dicts by name, lists of dicts with a name,
# other keys (settings) are top-level values
DICT_SECTIONS = ('jobs', 'programs')
LIST_SECTIONS = ('queues', 'packages')


def file_sig(path):
    """ Signature of a file as a string (inode:size:mtime_ns), None if it
    does not exist. The client sends it back when saving. """
    sig = Path.signature(path) if path else None
    return None if sig is None else ':'.join(str(v) for v in sig)


class SiteConfigEditor:
    """ Writes of the site config layer, see the module docstring. """

    # ------------------------------------------------------------ helpers
    @classmethod
    def _site_file(cls):
        site_file = ProcessingConfig.get_site_config_file()
        if not site_file:
            raise Exception("There is no site config file to edit "
                            "(EMWRAP_CONFIG is not the path of a file).")
        return site_file

    @classmethod
    def _check_sig(cls, path, signature):
        """ Refuse to write if the file changed since the client read it
        (signature None: the file must not exist yet). """
        current = file_sig(path)
        if current != (signature or None):
            if signature and current is None:
                raise Exception(f"{os.path.basename(path)} was deleted since "
                                f"it was loaded: reload the page.")
            if not signature:
                raise Exception(f"{os.path.basename(path)} already exists.")
            raise Exception(f"{os.path.basename(path)} was changed since it "
                            f"was loaded (by someone else?): reload the page "
                            f"to see the current version.")

    @classmethod
    def _history_path(cls, path):
        site_dir = ProcessingConfig.get_site_dir()
        rel = os.path.relpath(path, site_dir)
        return os.path.join(site_dir, HISTORY_DIR, rel)

    @classmethod
    def _backups(cls, path):
        """ Backups of a file, newest first. """
        base = cls._history_path(path)
        folder, name = os.path.split(base)
        if not os.path.isdir(folder):
            return []
        return sorted((os.path.join(folder, f) for f in os.listdir(folder)
                       if f.startswith(name + '.') and f.endswith('.bak')),
                      reverse=True)

    @classmethod
    def has_backup(cls, path):
        try:
            return bool(path) and bool(cls._backups(path))
        except Exception:
            return False

    @classmethod
    def _backup(cls, path):
        """ Copy the current file to the history folder (if it exists). """
        if not os.path.exists(path):
            return None
        base = cls._history_path(path)
        ProcessingConfig.check_writable(base)
        os.makedirs(os.path.dirname(base), exist_ok=True)
        stamp = dt.datetime.now().strftime('%Y%m%d-%H%M%S-%f')
        backup = f'{base}.{stamp}.bak'
        shutil.copy2(path, backup)
        for old in cls._backups(path)[HISTORY_KEEP:]:
            os.remove(old)
        return backup

    @classmethod
    def _write(cls, path, text, signature, mode=None):
        """ Checked, backed up and atomic write of a site file. """
        ProcessingConfig.check_writable(path)
        cls._check_sig(path, signature)
        old_mode = os.stat(path).st_mode if os.path.exists(path) else None
        cls._backup(path)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        Path.writeTextAtomic(path, text if text.endswith('\n') else text + '\n')
        # The atomic write makes a new file: keep the mode of the old one
        new_mode = old_mode if old_mode is not None else mode
        if new_mode is not None:
            os.chmod(path, stat.S_IMODE(new_mode))
        return file_sig(path)

    # -------------------------------------------------------- validation
    @classmethod
    def _structure_errors(cls, raw, builtin):
        """ Errors in the shape of a site config (what would break the
        merge or the jobs). """
        if not isinstance(raw, dict):
            return ["The site config must be a JSON object ({...})."]
        errors = []
        for section in DICT_SECTIONS:
            value = raw.get(section)
            if value is None:
                continue
            if not isinstance(value, dict):
                errors.append(f"'{section}' must be an object of entries by name.")
                continue
            for name, conf in value.items():
                if conf is None:
                    if section == 'programs':
                        errors.append(f"programs: {name} is null (a program can "
                                      f"not be removed, delete its entry).")
                    continue
                if not isinstance(conf, dict):
                    errors.append(f"{section}: {name} must be an object.")
                elif section == 'programs' and not isinstance(conf.get('launcher'), str):
                    errors.append(f"programs: {name} needs a 'launcher'.")
                elif (section == 'jobs' and name not in (builtin.get('jobs') or {})
                      and not conf.get('launcher')):
                    errors.append(f"jobs: {name} is a new job and needs a 'launcher'.")
        for section in LIST_SECTIONS:
            value = raw.get(section)
            if value is None:
                continue
            if not isinstance(value, list):
                errors.append(f"'{section}' must be a list.")
                continue
            names = set()
            for i, item in enumerate(value):
                name = item.get('name') if isinstance(item, dict) else None
                if not name:
                    errors.append(f"{section}: item {i + 1} needs a 'name'.")
                elif name in names:
                    errors.append(f"{section}: '{name}' appears more than once.")
                names.add(name)
        return errors

    @staticmethod
    def _entries(raw):
        """ {(section, name): value} of a site config, for the changes. """
        entries = {}
        if not isinstance(raw, dict):
            return entries
        for key, value in raw.items():
            if key in DICT_SECTIONS and isinstance(value, dict):
                for name, conf in value.items():
                    entries[(key, name)] = conf
            elif key in LIST_SECTIONS and isinstance(value, list):
                for item in value:
                    if isinstance(item, dict):
                        entries[(key, item.get('name'))] = item
            else:
                entries[('settings', key)] = value
        return entries

    @classmethod
    def _changes(cls, old_raw, new_raw):
        old, new = cls._entries(old_raw), cls._entries(new_raw)
        changes = []
        for key in sorted(set(old) | set(new), key=lambda k: (k[0], str(k[1]))):
            if key not in old:
                kind = 'added'
            elif key not in new:
                kind = 'deleted'
            elif old[key] != new[key]:
                kind = 'changed'
            else:
                continue
            changes.append({'section': key[0], 'name': key[1], 'change': kind})
        return changes

    @classmethod
    def expand(cls, raw, builtin=None):
        """ A site config (as written) with its variables expanded and
        merged with the built-in one, as loading would, without touching
        the state of the loaded config (unresolved variables, origins).
        Returns (expanded, merged, unresolved variable names). """
        if builtin is None:
            builtin = ProcessingConfig.get_builtin_config()
        site_dir = ProcessingConfig.get_site_dir() or ''
        saved = (ProcessingConfig._unresolved, ProcessingConfig._origins)
        ProcessingConfig._unresolved = set()
        try:
            expanded = ProcessingConfig._expand(
                raw, {'CONFIG_DIR': site_dir,
                      'SITE_SCRIPTS': os.path.join(site_dir, 'scripts')})
            merged = ProcessingConfig._merge(builtin, expanded)
            return expanded, merged, sorted(ProcessingConfig._unresolved)
        finally:
            ProcessingConfig._unresolved, ProcessingConfig._origins = saved

    @classmethod
    def validate_text(cls, text):
        """ Check a site config text without writing it: errors (with the
        line of a JSON error) refuse the save; warnings (launchers not
        found, variables not defined) do not. Also the entries that
        change from the current file. """
        result = {'ok': False, 'error': None, 'error_line': None,
                  'errors': [], 'warnings': [], 'changes': []}
        try:
            raw = json.loads(text)
        except json.JSONDecodeError as e:
            result.update(error=f"Invalid JSON: {e}", error_line=e.lineno)
            return result

        builtin = ProcessingConfig.get_builtin_config()
        result['errors'] = cls._structure_errors(raw, builtin)
        if result['errors']:
            result['error'] = result['errors'][0]
            return result

        try:
            expanded, merged, unresolved = cls.expand(raw, builtin)
        except Exception as e:
            result['error'] = f"The site config can not be merged: {e}"
            return result

        warnings = result['warnings']
        # Queues, field by field (config_check.check_queue): errors
        # refuse the save, warnings (files, programs) do not
        result['queues'] = {}
        for queue in expanded.get('queues') or []:
            qname = queue.get('name')
            check = check_queue(queue)
            result['queues'][qname] = check
            for i in check['issues']:
                msg = f"queues: {qname}: {i['message']}"
                (result['errors'] if i['status'] == 'error' else warnings).append(msg)
        if result['errors']:
            result['error'] = result['errors'][0]
            return result
        for section in DICT_SECTIONS:
            for name, conf in (expanded.get(section) or {}).items():
                mconf = merged.get(section, {}).get(name)
                if not mconf or not mconf.get('launcher'):
                    continue
                launcher = mconf['launcher']
                if launcher.startswith('emwrap.'):
                    continue  # resolved with the programs, at run time
                info = launcher_info(mconf)
                if info['status'] != 'ok':
                    warnings.append(f"{section}: {name}: {info['status_label']} "
                                    f"({info['program'] or launcher})")
        if unresolved:
            warnings.append("Variables not defined: " + ', '.join(unresolved))

        try:
            with open(cls._site_file()) as f:
                old_raw = json.load(f)
        except Exception:
            old_raw = {}
        result['changes'] = cls._changes(old_raw, raw)
        result['ok'] = True
        return result

    # ------------------------------------------------------- site config
    @classmethod
    def save_text(cls, text, signature):
        """ Save the whole site config file (checked, see validate_text).
        Returns the validation result with the new signature. """
        site_file = cls._site_file()
        result = cls.validate_text(text)
        if not result['ok']:
            raise Exception(f"Not saved, {result['error']}")
        result['sig'] = cls._write(site_file, text, signature)
        return result

    @classmethod
    def _raw_site(cls):
        """ The site config as written (variables not expanded). """
        site_file = cls._site_file()
        with open(site_file) as f:
            text = f.read()
        try:
            return json.loads(text) if text.strip() else {}
        except json.JSONDecodeError as e:
            raise Exception(f"The site config does not parse ({e}): fix it "
                            f"by editing the whole file.")

    @classmethod
    def update_entry(cls, section, name, value, signature, delete=False):
        """ Set (or delete) one entry of the site config and save it:
        section 'jobs', 'programs', 'queues', 'packages' or 'settings'
        (a top-level key), name and value (as written in the file, None is
        null: removes a built-in job). Deleting the site entry of a built-in
        one reverts it to the built-in. The file is written back with 4
        spaces of indentation. """
        if not name:
            raise Exception("Missing the name of the entry")
        raw = cls._raw_site()
        if section in DICT_SECTIONS:
            entries = raw.setdefault(section, {})
            if delete:
                if name not in entries:
                    raise Exception(f"{section}: {name} is not in the site config")
                del entries[name]
                if not entries:
                    del raw[section]
            else:
                entries[name] = value
        elif section in LIST_SECTIONS:
            items = raw.setdefault(section, [])
            index = next((i for i, item in enumerate(items)
                          if isinstance(item, dict) and item.get('name') == name), None)
            if delete:
                if index is None:
                    raise Exception(f"{section}: {name} is not in the site config")
                items.pop(index)
                if not items:
                    del raw[section]
            else:
                if not isinstance(value, dict):
                    raise Exception(f"{section}: {name} must be an object")
                value = dict(value, name=name)
                if index is None:
                    items.append(value)
                else:
                    items[index] = value
        elif section == 'settings':
            if name in DICT_SECTIONS + LIST_SECTIONS:
                raise Exception(f"'{name}' is a section, edit its entries")
            if delete:
                if name not in raw:
                    raise Exception(f"{name} is not in the site config")
                del raw[name]
            else:
                raw[name] = value
        else:
            raise Exception(f"Unknown section: {section}")
        return cls.save_text(json.dumps(raw, indent=4), signature)

    @classmethod
    def create_site_config(cls):
        """ Create $EMH_HOME/emwrap_config.json: from the inline JSON of
        EMWRAP_CONFIG (legacy) or else from the template. Each process
        reads EMWRAP_CONFIG when it starts: returns the line to set in
        emwrap.bashrc (one restart, none after). """
        if ProcessingConfig.get_site_config_file():
            raise Exception("There is already a site config file.")
        home = os.environ.get('EMH_HOME', '')
        if not home or not os.path.isdir(home):
            raise Exception("EMH_HOME is not set to the installation folder.")
        path = os.path.join(home, CONFIG_FILE_NAME)
        if ProcessingConfig.is_inline_config():
            ProcessingConfig.export_inline_config(path)
        else:
            if os.path.exists(path):
                raise Exception(f"File already exists: {path}")
            template = os.path.join(ProcessingConfig.get_config_dir(),
                                    f'{CONFIG_FILE_NAME}.template')
            shutil.copy(template, path)
        return {'path': path,
                'line': f'export EMWRAP_CONFIG=$ROOT/{CONFIG_FILE_NAME}'}

    # ------------------------------------------------------------- files
    @classmethod
    def _site_file_path(cls, kind, name):
        """ Path of a site form, workflow or script (checked name). """
        folder = file_folders().get((SITE, kind))
        if not folder:
            raise Exception(f"No site folder for {kind} files "
                            f"(EMWRAP_CONFIG must be the path of a file).")
        name = str(name or '').strip()
        if (not name or name != os.path.basename(name) or name.startswith('.')
                or (kind != 'script' and not name.endswith('.json'))):
            raise Exception(f"Invalid file name: {name!r}"
                            + ('' if kind == 'script' else " (a .json file)"))
        return os.path.join(folder, name)

    @classmethod
    def _bash_check(cls, path):
        """ bash -n of a .sh script: the problem found, or None. """
        if not path.endswith('.sh'):
            return None
        try:
            p = subprocess.run(['bash', '-n', path], capture_output=True,
                               text=True, timeout=10)
        except Exception as e:
            return f"bash -n could not run: {e}"
        if p.returncode:
            return (p.stderr or p.stdout).strip() or 'bash -n failed'
        return None

    @classmethod
    def save_file(cls, kind, name, text, signature):
        """ Save a site form, workflow (refused if not valid JSON: it would
        break its job or workflow) or script (always saved; a .sh is
        checked with bash -n after saving and the problem returned as a
        warning). A new .sh script is made executable. signature None
        creates the file (refused if it exists). """
        path = cls._site_file_path(kind, name)
        if kind != 'script':
            try:
                json.loads(text)
            except json.JSONDecodeError as e:
                raise Exception(f"Not saved, invalid JSON: {e}")
        mode = 0o755 if kind == 'script' and name.endswith('.sh') else None
        sig = cls._write(path, text, signature, mode=mode)
        warning = cls._bash_check(path) if kind == 'script' else None
        return {'path': path, 'sig': sig, 'warning': warning}

    @classmethod
    def copy_to_site(cls, kind, name, overwrite=False):
        """ Copy a built-in file to the site folder: a script template
        (without .template; .sh made executable) or a form or workflow (a
        site copy, used instead of the built-in one). """
        src = os.path.join(file_folders()[(BUILTIN, kind)],
                           os.path.basename(str(name or '')))
        if not os.path.isfile(src):
            raise Exception(f"Built-in file not found: {name}")
        target = name[:-len('.template')] if (
            kind == 'script' and name.endswith('.template')) else name
        path = cls._site_file_path(kind, target)
        if os.path.exists(path) and not overwrite:
            raise Exception(f"{target} is already in the site folder.")
        with open(src) as f:
            text = f.read()
        mode = 0o755 if target.endswith('.sh') else None
        sig = cls._write(path, text, file_sig(path), mode=mode)
        if mode is not None:
            os.chmod(path, mode)
        return {'path': path, 'name': target, 'sig': sig}

    @classmethod
    def delete_file(cls, kind, name, signature):
        """ Delete a site file (backed up first): a form or workflow with a
        built-in one reverts to it. """
        path = cls._site_file_path(kind, name)
        ProcessingConfig.check_writable(path)
        cls._check_sig(path, signature)
        backup = cls._backup(path)
        os.remove(path)
        return {'path': path, 'backup': backup}

    @classmethod
    def undo_last_save(cls, kind, name=None):
        """ Restore the latest backup of the site config (kind 'config') or
        of a site file; the current version is backed up first, so an undo
        can be undone. """
        path = (cls._site_file() if kind == 'config'
                else cls._site_file_path(kind, name))
        backups = cls._backups(path)
        if not backups:
            raise Exception(f"There is no previous version of {os.path.basename(path)}.")
        latest = backups[0]
        with open(latest) as f:
            text = f.read()
        if kind == 'config':
            result = cls.validate_text(text)
            if not result['ok']:
                raise Exception(f"The previous version is not valid: {result['error']}")
        ProcessingConfig.check_writable(path)
        mode = os.stat(latest).st_mode
        current = os.path.exists(path)
        if current:
            cls._backup(path)
        Path.writeTextAtomic(path, text)
        os.chmod(path, stat.S_IMODE(mode))
        os.remove(latest)
        return {'path': path, 'sig': file_sig(path), 'restored': latest}
