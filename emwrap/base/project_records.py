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
Records of a processing project kept in its .emhub folder, as JSON files
that other processes might be reading (written atomically):

- ProjectLabels: labels of the project and the jobs (labels.json).
- ProjectLinks: jobs shared with other projects as links (imports.json,
  exports.json), see below.

These classes do not lock; callers (ProjectManager) must hold the project
lock for write operations.

Jobs shared with other projects (ProjectLinks)
----------------------------------------------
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

from emtools.utils import Path


EMHUB_DIR = '.emhub'


class _ProjectRecords:
    """ Read/write of the JSON records files. """

    @staticmethod
    def _readJson(path, strict=True):
        """ Return the dict in a JSON file ({} if missing or not a dict).
        If the file can not be read or parsed, raise an exception if strict,
        or return {}. """
        try:
            with open(path) as f:
                data = json.load(f)
        except FileNotFoundError:
            return {}
        except (OSError, ValueError) as e:
            if strict:
                raise Exception(f"Can not read {path}: {e}")
            return {}
        return data if isinstance(data, dict) else {}

    @staticmethod
    def _writeJson(path, data, indent=4):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        Path.writeJsonAtomic(path, data, indent=indent)


class ProjectLabels(_ProjectRecords):
    """ Project labels (shown as "tags" in the workflow GUI).

    Labels are stored in a JSON file inside the project (usually
    .emhub/labels.json) with the following structure:

        {
            "labels": [{"id": "...", "title": "...", "color": "...", "description": "..."}],
            "jobs": {"Import/job001": ["<label_id>", ...]}
        }

    The file is always read fresh from disk, so long-lived instances never
    overwrite changes made by other processes. This class does not lock;
    callers (ProjectManager) must hold the project lock for write operations.
    """
    def __init__(self, path):
        self._path = path

    @property
    def path(self):
        return self._path

    def exists(self):
        return os.path.exists(self._path)

    # ---------------------------- Read -------------------------------------
    def load(self):
        """ Return the labels data from disk (empty if missing or invalid). """
        data = self._readJson(self._path, strict=False)
        labels = data.get('labels')
        jobs = data.get('jobs')
        return {
            'labels': labels if isinstance(labels, list) else [],
            'jobs': jobs if isinstance(jobs, dict) else {}
        }

    def getLabels(self):
        """ Return the list of label definitions. """
        return self.load()['labels']

    def getJobLabels(self, jobId=None):
        """ Return the label ids of a job, or the full job -> label ids map. """
        jobs = self.load()['jobs']
        if jobId is None:
            return jobs
        return jobs.get(Path.rmslash(str(jobId)), [])

    # ---------------------------- Write ------------------------------------
    def _save(self, data):
        self._writeJson(self._path, data, indent=4)

    def saveLabel(self, label):
        """ Create (no id) or update (existing id) a label definition. """
        if not isinstance(label, dict):
            raise Exception("Label should be a dictionary.")
        label = dict(label)
        if not label.get('id'):
            label['id'] = str(uuid.uuid4())
        label['id'] = str(label['id'])

        data = self.load()
        labels = data['labels']
        for i, other in enumerate(labels):
            if other.get('id') == label['id']:
                labels[i] = label
                break
        else:
            labels.append(label)
        self._save(data)
        return label

    def deleteLabel(self, labelId):
        """ Remove a label definition and unassign it from all jobs. """
        labelId = str(labelId)
        data = self.load()
        n = len(data['labels'])
        data['labels'] = [l for l in data['labels'] if l.get('id') != labelId]
        if len(data['labels']) == n:
            return False
        for jobId in list(data['jobs']):
            ids = [i for i in data['jobs'][jobId] if i != labelId]
            if ids:
                data['jobs'][jobId] = ids
            else:
                del data['jobs'][jobId]
        self._save(data)
        return True

    def setJobLabels(self, jobId, labelIds):
        """ Set the labels of a job. Unknown label ids are ignored.
        Return the list of label ids assigned to the job.
        """
        jobId = Path.rmslash(str(jobId))
        data = self.load()
        known = {l.get('id') for l in data['labels']}
        ids = []
        for i in labelIds or []:
            i = str(i)
            if i in known and i not in ids:
                ids.append(i)
        if ids:
            data['jobs'][jobId] = ids
        else:
            data['jobs'].pop(jobId, None)
        self._save(data)
        return ids

    def removeJobs(self, jobIds):
        """ Remove label assignments of the given jobs (e.g. deleted jobs). """
        if not self.exists():
            return False
        data = self.load()
        changed = False
        for jobId in jobIds:
            if data['jobs'].pop(Path.rmslash(str(jobId)), None) is not None:
                changed = True
        if changed:
            self._save(data)
        return changed

    def clearJobs(self):
        """ Remove all job assignments, keeping the label definitions. """
        if not self.exists():
            return
        data = self.load()
        if data['jobs']:
            data['jobs'] = {}
            self._save(data)

    def importLabels(self, labels, jobs, validJobIds=None):
        """ Initialize the labels file from existing data (e.g. migration
        from the EMhub database). Does nothing if the file already exists.
        Return True if the file was written.
        """
        if self.exists():
            return False
        labels = [dict(l) for l in (labels or []) if isinstance(l, dict) and l.get('id')]
        known = {str(l['id']) for l in labels}
        newJobs = {}
        for jobId, ids in (jobs or {}).items():
            jobId = Path.rmslash(str(jobId))
            if validJobIds is not None and jobId not in validJobIds:
                continue
            ids = [str(i) for i in (ids or []) if str(i) in known]
            if ids:
                newJobs[jobId] = ids
        self._save({'labels': labels, 'jobs': newJobs})
        return True


class ProjectLinks(_ProjectRecords):
    """ Read and write the imports/exports records of a project (jobs shared
    with other projects as links, see the module doc). """
    IMPORTS_JSON = os.path.join(EMHUB_DIR, 'imports.json')
    EXPORTS_JSON = os.path.join(EMHUB_DIR, 'exports.json')

    def __init__(self, projectPath):
        self.path = os.path.abspath(projectPath)

    def join(self, *p):
        return os.path.join(self.path, *p)

    @staticmethod
    def newRecord(pathKey, path, jobs, user='', recordId=None):
        """ Return an import (pathKey='source') or export (pathKey='target')
        record. """
        return {
            'id': recordId or uuid.uuid4().hex[:12],
            pathKey: path,
            'jobs': list(jobs),
            'created': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'user': user or '',
        }

    def _readItems(self, fileName, key):
        """ Return the list data[key] of a records file ([] if missing). """
        items = self._readJson(self.join(fileName), strict=True).get(key, [])
        return [i for i in items if isinstance(i, dict)] if isinstance(items, list) else []

    def _writeItems(self, fileName, key, items):
        self._writeJson(self.join(fileName), {key: items}, indent=2)

    # ---------------------------- Imports ----------------------------------
    def getImports(self):
        """ Return the import records of this project. """
        return self._readItems(self.IMPORTS_JSON, 'imports')

    def setImports(self, imports):
        self._writeItems(self.IMPORTS_JSON, 'imports', imports)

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
        return self._readItems(self.EXPORTS_JSON, 'exports')

    def setExports(self, exports):
        self._writeItems(self.EXPORTS_JSON, 'exports', exports)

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
                if j in imported and Path.samePath(targetLinks.join(j), self.join(j))]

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
