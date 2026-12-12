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
Jobs shared between projects as links.

A new project can be created from some jobs of another one (see
ProjectManager.exportJobs). The job folders are not copied: the new
project (target) has a link to each job folder of the source, with the
same job id, and these jobs are read-only there (imported jobs).

Each project keeps the record of these links in its .emhub folder:

- imports.json (target): {'imports': [{id, source, jobs, created, user}]}
  where source is the project that has the real job folders.
- exports.json (source): {'exports': [{id, target, jobs, created, user}]}

While a target still links to them, the exported jobs of the source can
not be changed or deleted (locked). An export record is live while the
target folder exists, its imports.json has the same record id and its
link of the job still resolves to the job folder of the source. The
records that are not live anymore (e.g. the target project was deleted)
are pruned when checking the locks, so the jobs are unlocked without any
action. A live export can also be released (ProjectManager.releaseExport).
"""

import os
import json
import uuid
from datetime import datetime

from .project_lock import atomic_write_json


IMPORTS_JSON = os.path.join('.emhub', 'imports.json')
EXPORTS_JSON = os.path.join('.emhub', 'exports.json')


def _read_json(path, key):
    """ Return the list data[key] of a JSON file ([] if missing). """
    try:
        with open(path) as f:
            data = json.load(f)
    except FileNotFoundError:
        return []
    except (OSError, ValueError) as e:
        raise Exception(f"Can not read {path}: {e}")
    items = data.get(key, []) if isinstance(data, dict) else []
    return [i for i in items if isinstance(i, dict)]


def _write_json(path, key, items):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    atomic_write_json(path, {key: items}, indent=2)


def new_record(path_key, path, jobs, user='', record_id=None):
    """ Return an import (path_key='source') or export (path_key='target')
    record. """
    return {
        'id': record_id or uuid.uuid4().hex[:12],
        path_key: path,
        'jobs': list(jobs),
        'created': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'user': user or '',
    }


def same_path(path1, path2):
    """ True if both paths are the same file or folder (also when one of
    them is a link to the other). """
    try:
        return os.path.realpath(path1) == os.path.realpath(path2)
    except OSError:
        return False


class ProjectLinks:
    """ Read and write the imports/exports records of a project. """

    def __init__(self, projectPath):
        self.path = os.path.abspath(projectPath)

    def join(self, *p):
        return os.path.join(self.path, *p)

    # ---------------------------- Imports ----------------------------------
    def getImports(self):
        """ Return the import records of this project. """
        return _read_json(self.join(IMPORTS_JSON), 'imports')

    def setImports(self, imports):
        _write_json(self.join(IMPORTS_JSON), 'imports', imports)

    def importedJobs(self):
        """ Return {job_id: import_record} of the imported jobs. """
        return {j: r for r in self.getImports() for j in r.get('jobs', [])}

    def removeImportedJobs(self, jobIds):
        """ Remove jobs from the import records (e.g. after deleting their
        links), dropping the records without jobs. """
        jobIds = set(jobIds)
        imports = []
        for r in self.getImports():
            r['jobs'] = [j for j in r.get('jobs', []) if j not in jobIds]
            if r['jobs']:
                imports.append(r)
        self.setImports(imports)

    # ---------------------------- Exports ----------------------------------
    def getExports(self):
        """ Return the export records of this project (also not live ones,
        see liveExports). """
        return _read_json(self.join(EXPORTS_JSON), 'exports')

    def setExports(self, exports):
        _write_json(self.join(EXPORTS_JSON), 'exports', exports)

    def addExport(self, record):
        self.setExports(self.getExports() + [record])

    def removeExport(self, exportId):
        """ Remove the export record with that id, return it (or None). """
        exports = self.getExports()
        removed = next((r for r in exports if r.get('id') == exportId), None)
        if removed is not None:
            self.setExports([r for r in exports if r is not removed])
        return removed

    def liveJobs(self, record):
        """ Return the jobs of an export record still linked by its target
        (see the module doc). If the target can not be read, all the jobs
        are considered live, to not unlock jobs that might be in use, and
        also if neither the target nor its parent folder exist (maybe not
        mounted here). """
        target = record.get('target', '')
        jobs = record.get('jobs', [])
        try:
            if not target:
                return []
            if not os.path.isdir(target):
                # Deleted, unless its parent is missing too: then it might
                # be in a file system that is not mounted here
                parent = os.path.dirname(os.path.abspath(target))
                return [] if os.path.isdir(parent) else list(jobs)
            targetLinks = ProjectLinks(target)
            imp = next((r for r in targetLinks.getImports()
                        if r.get('id') == record.get('id')), None)
        except PermissionError:
            return list(jobs)
        except Exception:
            # e.g. an imports.json that can not be read
            return list(jobs)
        if imp is None:
            return []
        imported = set(imp.get('jobs', []))
        return [j for j in jobs
                if j in imported and same_path(targetLinks.join(j), self.join(j))]

    def liveExports(self, prune=False):
        """ Return the live export records, with only their live jobs. With
        prune, the records file is updated with them (the caller must hold
        the project lock). """
        exports = self.getExports()
        live = []
        for r in exports:
            if jobs := self.liveJobs(r):
                live.append(dict(r, jobs=jobs))
        if prune and live != exports:
            self.setExports(live)
        return live

    def exportedJobs(self, prune=False):
        """ Return {job_id: [live export records]} of the locked jobs. """
        result = {}
        for r in self.liveExports(prune=prune):
            for j in r['jobs']:
                result.setdefault(j, []).append(r)
        return result
