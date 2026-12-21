# **************************************************************************
# *
# * Authors:      Daniel Marchan Torres (danielmarchan3@gmail.com)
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

""" Score maps of the template matching jobs (emw-pytom, emw-pytme).

A picking job keeps, for each tomogram, the score map of the matching
(Coordinates/<tsName>_scores.mrc with <tsName>_job.json of PyTom,
Coordinates/<tsName>_match.pickle of pyTME). The particles are the peaks of
that map above a cut-off, so other sets of coordinates can be made from it
without repeating the matching (emw-extract-coordinates). The coordinates of
a subset of that job (emw-subset-particles: some of its tomograms or of its
particles) are still coordinates of its score maps (PickingJob.jobChain).

This module reads those maps with numpy only (no PyTom or pyTME needed, so
it also runs in the EMhub server) to answer, without running the programs,
how many particles a cut-off gives:

    PickingJob: a picking job, its program, extraction params and tomograms.
    candidates(): the peaks of one tomogram down to a low score (the floor),
        found as the program finds them. The particles of any cut-off above
        the floor are the first ones of that list (count, select), because
        both programs take the peaks from the highest score down and a peak
        only depends on the higher ones.
    cutoff_from_false_positives(): the cut-off of a number of accepted false
        positives (Rickgauer et al. 2017), as both programs compute it.

The peaks:
    PyTom (pytom_extract_candidates.py): the scores outside of the tomogram
        mask and closer than the particle radius to the edges are left out;
        the highest score is a particle and the box around it (the particle
        radius to each side) is removed; and so on while the score is above
        the cut-off. The statistics are those of the job json.
    pyTME (postprocess, PeakCallerMaximumFilter): the scores are multiplied
        by the tomogram mask and those closer than the boundary distance to
        the edges are left out; the peaks are the local maxima (in a box of
        the minimum distance), taken from the highest one, without those
        closer than the minimum distance (+ 1 voxel: pyTME compares whole
        numbers) to a peak already taken. The standard deviation is the one
        stored by the matching.

The list of a tomogram is kept in <project>/.emhub/score_maps (it takes
seconds to compute: the map of a tomogram is 2 GB or more), by the files
and settings it comes from.
"""

import hashlib
import json
import math
import os
import pickle
import pickletools
import threading

import numpy as np

from emtools.metadata import StarFile, RelionStar

from .job_star import read_job_params, job_star_path

PYTOM = 'pytom'
PYTME = 'pytme'
PROGRAMS = {'emw-pytom': PYTOM, 'emw-pytme': PYTME}
LABELS = {PYTOM: 'PyTom', PYTME: 'pyTME'}
# The job that extracts coordinates again from the score maps of those jobs
EXTRACT_JOBTYPE = 'emw-extract-coordinates'
# The jobs with some of the coordinates of their input set (a subset of its
# tomograms or of its particles), and the param with that set
SUBSET_JOBTYPES = {'emw-subset-particles': 'input_set',
                   'emw-apply-mask': 'input_set'}
# The param with the coordinates a job took its own from
SOURCE_PARAMS = dict(SUBSET_JOBTYPES, **{EXTRACT_JOBTYPE: 'input_coordinates'})

# The candidates go down to the cut-off of this number of false positives
# (the default cut-off is the one of 1)...
FLOOR_FALSE_POSITIVES = 10000
# ... unless the tomogram has more voxels above it, or more peaks: then the
# floor is the score where the list stops
MAX_VOXELS = 3000000
MAX_CANDIDATES = 50000

CACHE_DIR = os.path.join('.emhub', 'score_maps')
CACHE_VERSION = 1


class ScoreMapError(Exception):
    """ The score map of a tomogram can not be read or used. """


# --------------------------------------------------------------------------
# Cut-off and false positives
# --------------------------------------------------------------------------
def erfcinv(y):
    """ Inverse of the complementary error function, for 0 < y < 2 (as
    scipy.special.erfcinv; by bisection, the values here are down to 1e-16
    where the series are not precise). """
    if not 0 < y < 2:
        raise ValueError(f"erfcinv is defined for 0 < y < 2, got {y}")
    lo, hi = -6.0, 27.0
    for _ in range(200):
        mid = (lo + hi) / 2
        if math.erfc(mid) > y:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def cutoff_from_false_positives(falsePositives, searchSpace, sigma):
    """ The score cut-off that accepts this number of false positives in a
    search of searchSpace correlations (voxels x rotations) whose scores
    have this standard deviation (Rickgauer et al. 2017):
    1 / N = erfc(cutoff / (sigma sqrt(2))) / 2. """
    fp = float(falsePositives)
    if not fp > 0 or not searchSpace > 0:
        raise ValueError("The number of false positives should be positive.")
    y = 2 * fp / searchSpace
    if y >= 1:
        return 0.0
    return max(0.0, erfcinv(y) * math.sqrt(2) * sigma)


def false_positives_from_cutoff(cutoff, searchSpace, sigma):
    """ The number of false positives accepted by a score cut-off (the
    inverse of cutoff_from_false_positives). """
    if not sigma > 0:
        return 0.0
    return searchSpace * math.erfc(cutoff / (sigma * math.sqrt(2))) / 2


def settings_cutoff(program, settings, searchSpace, sigma):
    """ The score cut-off of the settings (ExtractSettings: the false
    positives and / or the score given) in a tomogram whose scores have
    this search space and standard deviation, as its program takes them. """
    fp, score = settings.false_positives, settings.min_score
    if program == PYTOM:
        # -c overrides the false positives
        if score is not None:
            return score
        return cutoff_from_false_positives(fp or 1.0, searchSpace, sigma)
    cut = 0.0
    if fp is not None:
        # pyTME takes less than 1 false positive as 1
        cut = cutoff_from_false_positives(max(fp, 1.0), searchSpace, sigma)
    return max(cut, score or 0.0)


# --------------------------------------------------------------------------
# The picking job
# --------------------------------------------------------------------------
def _float(value, default=None):
    try:
        return default if value is None or str(value).strip() == '' else float(value)
    except (TypeError, ValueError):
        return default


def _bool(value):
    return str(value).strip().lower() in ('yes', 'true', '1')


def choice_bool(value):
    """ The value of a yes / no select with 'As the picking job' (None). """
    value = str('' if value is None else value).strip().lower()
    return None if value in ('', 'job', 'none') else _bool(value)


def mrc_dims(path):
    """ (X, Y, Z) of an MRC file, from its header. """
    import mrcfile
    with mrcfile.open(path, header_only=True, permissive=True) as mrc:
        h = mrc.header
        return int(h.nx), int(h.ny), int(h.nz)


def job_dir_of(project, path):
    """ The job folder (relative to the project) of a file of a job. """
    jobDir = os.path.dirname(os.path.normpath(str(path)))
    if os.path.isabs(jobDir):
        jobDir = os.path.relpath(os.path.realpath(jobDir),
                                 os.path.realpath(project.join('')))
    return jobDir


def job_tomograms(project, jobDir):
    """ The tomograms of a job with coordinates (a picking job, an
    emw-extract-coordinates one or a subset), in the order of its
    tomograms.star:
    [{name, tomogram (project path), mask (or None), angpix, picks}]. """
    from .apply_mask import MASK_COLUMN, NO_MASK
    star = project.join(jobDir, 'tomograms.star')
    if not os.path.exists(star):
        raise ScoreMapError(f"{jobDir} has no tomograms.star: "
                            "it has not picked any tomogram.")
    rows = []
    for row in StarFile.getTableFromFile('global', star, guessType=False):
        if row is None:
            continue
        mask = getattr(row, MASK_COLUMN, None)
        rows.append({
            'name': row.rlnTomoName,
            'tomogram': RelionStar.getTomogram(row._asdict()),
            'mask': None if mask in (NO_MASK, '', None) else mask,
            'angpix': _float(RelionStar.getTomoPixelSize(row)),
            'picks': int(_float(getattr(row, 'rlnParticleNumber', 0), 0)),
        })
    return rows


def job_particle_scores(project, jobDir):
    """ {tsName: scores (decreasing)} of the particles a job wrote
    (particles.star, rlnLCCmax). """
    star = project.join(jobDir, 'particles.star')
    result = {}
    if not os.path.exists(star):
        return result
    for row in StarFile.getTableFromFile('particles', star):
        if row is not None:
            result.setdefault(row.rlnTomoName, []).append(float(row.rlnLCCmax))
    return {k: np.sort(np.asarray(v, dtype=np.float32))[::-1] for k, v in result.items()}


class PickingJob:
    """ A template matching job (emw-pytom or emw-pytme) of a project: its
    program, the extraction params it ran with and the score map files of
    its tomograms.

    project: the ProjectManager (or a FolderManager of the project folder),
    jobDir: the job folder, relative to the project (e.g. 'PyTom/job022').
    """
    CUTOFF_KEYS = ('false_positives', 'min_score')

    def __init__(self, project, jobDir):
        self.project = project
        self.jobDir = str(jobDir).rstrip('/')
        path = self.join(self.jobDir)
        if not os.path.isdir(path):
            raise ScoreMapError(f"Job folder not found: {self.jobDir}")
        try:
            self.params = dict(read_job_params(path))
            self.jobType = self._jobType(path)
        except Exception as e:
            raise ScoreMapError(f"Could not read the job.star of {self.jobDir}: {e}")
        self.program = PROGRAMS.get(self.jobType)
        if self.program is None:
            raise ScoreMapError(
                f"{self.jobDir} is a {self.jobType or 'job of unknown type'}: the "
                "score maps are those of the template matching jobs "
                f"({', '.join(PROGRAMS)}).")
        self._tomograms = None

    @staticmethod
    def _jobType(path):
        """ The job type (rlnJobTypeLabel) of the job.star of the folder. """
        rows = StarFile.getTableFromFile('job', job_star_path(path), guessType=False)
        row = rows[0] if len(rows) else None
        return getattr(row, 'rlnJobTypeLabel', None)

    @classmethod
    def fromCoordinates(cls, project, coordinates):
        """ The picking job whose output is this coordinates set (its
        optimisation_set.star, particles.star or tomograms.star). The
        coordinates of an emw-extract-coordinates job, or of a subset of
        them, are those of the picking job they were extracted from. """
        if not coordinates:
            raise ScoreMapError("Select the coordinates of a template matching job.")
        return cls(project, cls.matchingJobDir(project, job_dir_of(project, coordinates)))

    @classmethod
    def jobChain(cls, project, jobDir):
        """ [(job folder, job type)] from jobDir back to the job its
        coordinates come from: through the emw-extract-coordinates jobs
        and the subsets (SOURCE_PARAMS) to the first job that is not one
        of them (the picking job, with the score maps). The type is None
        for a folder that is not found or can not be read. """
        chain, seen = [], set()
        while True:
            path = project.join(jobDir)
            jobType = source = None
            if jobDir not in seen and os.path.isdir(path):
                try:
                    jobType = cls._jobType(path)
                    if param := SOURCE_PARAMS.get(jobType):
                        source = read_job_params(path).get(param)
                except Exception:
                    source = None
            seen.add(jobDir)
            chain.append((jobDir, jobType))
            if not source:
                return chain
            jobDir = job_dir_of(project, source)

    @classmethod
    def matchingJobDir(cls, project, jobDir):
        """ The job with the score maps: jobDir, or the picking job that an
        emw-extract-coordinates job or a subset (maybe a chain of them)
        took its coordinates from. """
        return cls.jobChain(project, jobDir)[-1][0]

    @classmethod
    def extractionJobDir(cls, project, jobDir):
        """ The job that extracted the coordinates of jobDir: itself (a
        picking job or an emw-extract-coordinates one) or, for a subset,
        the job its particles come from. """
        for folder, jobType in cls.jobChain(project, jobDir):
            if jobType not in SUBSET_JOBTYPES:
                return folder
        return jobDir

    def join(self, *paths):
        path = os.path.join(*paths)
        return path if os.path.isabs(path) else self.project.join(path)

    @property
    def label(self):
        return LABELS[self.program]

    def coordsFile(self, tsName, suffix):
        """ A file of the tomogram in Coordinates (project path). """
        return os.path.join(self.jobDir, 'Coordinates', f'{tsName}_{suffix}')

    def scoreFile(self, tsName):
        """ The score map file of the tomogram (project path). """
        return self.coordsFile(tsName, 'scores.mrc' if self.program == PYTOM
                               else 'match.pickle')

    def hasScores(self, tsName):
        files = [self.scoreFile(tsName)]
        if self.program == PYTOM:
            files.append(self.coordsFile(tsName, 'job.json'))
        return all(os.path.exists(self.join(f)) for f in files)

    def tomograms(self):
        """ The picked tomograms, in the order of the job's tomograms.star
        (see job_tomograms). """
        if self._tomograms is None:
            self._tomograms = job_tomograms(self.project, self.jobDir)
        return self._tomograms

    def tomogram(self, tsName):
        for t in self.tomograms():
            if t['name'] == tsName:
                return t
        raise ScoreMapError(f"Tomogram {tsName} is not in {self.jobDir}/tomograms.star.")

    @property
    def applyMask(self):
        """ The job searched only inside the masks of its tomograms. """
        return _bool(self.params.get('apply_mask', False))

    def settings(self, overrides=None):
        """ The extraction settings: those the job ran with, and over them
        the values given (None or '' values are those of the job). See
        ExtractSettings. """
        p = self.params
        if self.program == PYTOM:
            values = {
                'diameter': _float(p.get('pytom_extract.particle-diameter')),
                'max_particles': _float(p.get('pytom_extract.n')),
                'false_positives': _float(
                    p.get('pytom_extract.number-of-false-positives'), 1.0),
                'min_score': _float(p.get('pytom_extract.cut-off')),
            }
        else:
            q = 'pytme_postprocess.'
            values = {
                'diameter': _float(p.get(q + 'particle-diameter')),
                'max_particles': _float(p.get(q + 'num-peaks')),
                'false_positives': _float(p.get(q + 'n-false-positives')),
                'min_score': _float(p.get(q + 'min-score')),
                'min_distance': _float(p.get(q + 'min-distance')),
                'boundary_distance': _float(p.get(q + 'min-boundary-distance')),
                'mask_edges': _bool(p.get(q + 'mask-edges', True)),
            }
        values['apply_mask'] = self.applyMask
        given = {k: v for k, v in (overrides or {}).items()
                 if v is not None and str(v).strip() != ''}
        # A cut-off given replaces the cut-off of the job (both values)
        if any(k in given for k in self.CUTOFF_KEYS):
            for k in self.CUTOFF_KEYS:
                values[k] = None
        values.update(given)
        return ExtractSettings(self.program, values)

    def settingsOf(self, jobDir):
        """ The extraction settings of a job with coordinates from these
        score maps: this job, or an emw-extract-coordinates job (its own
        values over those of this job, as its pipeline takes them); for a
        subset, those of the job its particles come from. """
        jobDir = self.extractionJobDir(self.project, jobDir)
        if jobDir == self.jobDir:
            return self.settings()
        p = dict(read_job_params(self.join(jobDir)))
        return self.settings({
            'diameter': p.get('particle_diameter'),
            'max_particles': p.get('max_particles'),
            'false_positives': p.get('false_positives'),
            'min_score': p.get('min_score'),
            'min_distance': p.get('pytme.min_distance'),
            'boundary_distance': p.get('pytme.boundary_distance'),
            'mask_edges': choice_bool(p.get('pytme.mask_edges')),
        })

    def templateBox(self):
        """ The longest side of the template (px), None if not found. """
        template = self.params.get('pytme.template' if self.program == PYTME
                                   else 'pytom.template')
        try:
            return max(mrc_dims(self.join(template))) if template else None
        except Exception:
            return None


class ExtractSettings:
    """ How the particles are taken from a score map.

    Peaks (they change the list of candidates):
        diameter: particle diameter (A).
        min_distance: minimum distance between peaks (A, pyTME; by default
            the particle radius).
        boundary_distance: minimum distance to the tomogram edges (A, pyTME).
        mask_edges: without a boundary distance, half of the template box
            (pyTME).
        apply_mask: only inside the mask of the tomogram.
    Cut-off (they only choose how many of the candidates are particles):
        false_positives: number of accepted false positives.
        min_score: score cut-off. PyTom uses it instead of the false
            positives; pyTME the largest of both.
        max_particles: at most this number of particles per tomogram.
    """
    PEAK_KEYS = ('diameter', 'min_distance', 'boundary_distance', 'mask_edges',
                 'apply_mask')

    def __init__(self, program, values):
        self.program = program
        v = dict(values)
        self.diameter = _float(v.get('diameter'))
        self.min_distance = _float(v.get('min_distance'))
        self.boundary_distance = _float(v.get('boundary_distance'))
        self.mask_edges = (_bool(v['mask_edges'])
                           if v.get('mask_edges') is not None else True)
        self.apply_mask = _bool(v.get('apply_mask', False))
        self.false_positives = _float(v.get('false_positives'))
        self.min_score = _float(v.get('min_score'))
        n = _float(v.get('max_particles'))
        self.max_particles = int(n) if n else None

    def validate(self):
        errors = []
        if self.program == PYTOM and not (self.diameter and self.diameter > 0):
            errors.append("The particle diameter should be a positive number.")
        if (self.program == PYTME and not (self.min_distance and self.min_distance > 0)
                and not (self.diameter and self.diameter > 0)):
            errors.append("Give the particle diameter or the minimum distance "
                          "between peaks.")
        if self.false_positives is not None and not self.false_positives > 0:
            errors.append("The number of false positives should be positive.")
        if self.min_score is not None and self.min_score < 0:
            errors.append("The score cut-off should not be negative.")
        if self.max_particles is not None and self.max_particles < 1:
            errors.append("The maximum number of particles should be at least 1.")
        return errors

    def minDistance(self):
        """ Minimum distance between peaks (A): the particle radius unless
        given (pyTME). """
        if self.program == PYTME and self.min_distance:
            return self.min_distance
        return self.diameter / 2

    def peakKey(self):
        """ The settings the candidates depend on. """
        keys = (('diameter', 'apply_mask') if self.program == PYTOM
                else ('min_distance', 'boundary_distance', 'mask_edges', 'apply_mask'))
        values = {k: getattr(self, k) for k in keys}
        if self.program == PYTME:
            values['min_distance'] = self.minDistance()
        return values

    def cutoffText(self):
        """ The cut-off, as it is given. """
        parts = []
        if self.min_score is not None:
            parts.append(f'score {self.min_score:g}')
        # PyTom takes a score instead of the false positives
        if self.false_positives is not None and not (
                self.program == PYTOM and self.min_score is not None):
            parts.append(f'{self.false_positives:g} false positives')
        return ', '.join(parts) or 'no cut-off'

    def asDict(self):
        return {k: getattr(self, k) for k in (
            'diameter', 'min_distance', 'boundary_distance', 'mask_edges',
            'apply_mask', 'false_positives', 'min_score', 'max_particles')}


# --------------------------------------------------------------------------
# Candidates
# --------------------------------------------------------------------------
class Candidates:
    """ The peaks of the score map of a tomogram, from the highest score,
    down to 'floor': the particles of a cut-off >= floor are the first ones.

    scores: (N) float32, decreasing.
    xyz: (N, 3) the voxel of each peak in the tomogram (x, y, z).
    rank: (N) the position of each peak among the peaks before the distance
        filter (pyTME keeps at most twice the maximum number of them).
    sigma, searchSpace: of the cut-off of the false positives.
    floor: the list is complete down to this score.
    """

    def __init__(self, program, scores, xyz, rank, sigma, searchSpace, floor,
                 dims, angpix=None):
        self.program = program
        self.scores = np.asarray(scores, dtype=np.float32)
        self.xyz = np.asarray(xyz, dtype=np.int32).reshape(-1, 3)
        self.rank = np.asarray(rank, dtype=np.int64)
        self.sigma = float(sigma)
        self.searchSpace = float(searchSpace)
        self.floor = float(floor)
        self.dims = [int(d) for d in dims]
        self.angpix = angpix

    def __len__(self):
        return len(self.scores)

    def cutoff(self, settings):
        """ The score cut-off of the settings for this tomogram: of the
        false positives and / or the score given (ExtractSettings). """
        return settings_cutoff(self.program, settings, self.searchSpace, self.sigma)

    def falsePositives(self, cutoff):
        return false_positives_from_cutoff(cutoff, self.searchSpace, self.sigma)

    def count(self, cutoff, maxParticles=None):
        """ Number of particles above the cut-off (at most maxParticles).
        Below the floor the list is not complete: see below(). """
        return len(self.select(cutoff, maxParticles))

    def select(self, cutoff, maxParticles=None):
        """ The indexes of the particles above the cut-off. """
        if self.program == PYTOM:
            n = int(np.count_nonzero(self.scores > cutoff))  # lcc_max <= cut_off stops
        else:
            n = int(np.count_nonzero(self.scores >= cutoff))
        idx = np.arange(n)
        if maxParticles and n:
            if self.program == PYTME and self.rank[n - 1] + 1 > maxParticles:
                # More peaks than the maximum: only the first 2 x maximum
                # go through the distance filter
                idx = idx[self.rank[:n] < 2 * maxParticles]
            idx = idx[:maxParticles]
        return idx

    def below(self, cutoff):
        """ The cut-off is below the floor: the count is a lower bound. """
        return cutoff < self.floor - 1e-9

    def save(self, path, key):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # (unique per thread: the EMhub server may find the same peaks twice)
        tmp = f'{path}.{os.getpid()}.{threading.get_ident()}.tmp.npz'
        np.savez_compressed(
            tmp, scores=self.scores, xyz=self.xyz, rank=self.rank,
            meta=json.dumps({'program': self.program, 'sigma': self.sigma,
                             'searchSpace': self.searchSpace, 'floor': self.floor,
                             'dims': self.dims, 'angpix': self.angpix,
                             'key': key, 'version': CACHE_VERSION}))
        os.replace(tmp, path)

    @classmethod
    def load(cls, path, key):
        """ The candidates saved for this key, None if there are none. """
        try:
            with np.load(path, allow_pickle=False) as npz:
                meta = json.loads(str(npz['meta']))
                if meta.get('key') != key or meta.get('version') != CACHE_VERSION:
                    return None
                return cls(meta['program'], npz['scores'], npz['xyz'], npz['rank'],
                           meta['sigma'], meta['searchSpace'], meta['floor'],
                           meta['dims'], meta.get('angpix'))
        except Exception:
            return None


def _file_key(path):
    st = os.stat(path)
    return [os.path.basename(path), st.st_size, st.st_mtime_ns]


def _mask_data(job, tomo, shape):
    """ The mask of the tomogram (z y x, memory mapped) on its grid. """
    from .apply_mask import read_mask
    data, _ = read_mask(job.join(tomo['mask']))
    if tuple(data.shape) != tuple(shape):
        raise ScoreMapError(
            f"The mask of {tomo['name']} ({tomo['mask']}, "
            f"{' x '.join(map(str, data.shape[::-1]))}) is not on the grid of its "
            f"score map ({' x '.join(map(str, shape[::-1]))}).")
    return data


def _collect(slabs, floor):
    """ The voxels above the floor of the slabs [(z0, scores (z y x))]:
    (scores, z, y, x), raising the floor when there are more than
    MAX_VOXELS. Returns (values, zyx (N x 3), floor). """
    values, coords = [], []
    for z0, slab in slabs:
        sel = np.nonzero(slab > floor)
        if len(sel[0]):
            values.append(slab[sel])
            coords.append(np.stack([sel[0] + z0, sel[1], sel[2]], axis=1))
    if not values:
        return np.zeros(0, np.float32), np.zeros((0, 3), np.int64), floor
    values = np.concatenate(values)
    coords = np.concatenate(coords)
    if len(values) > MAX_VOXELS:
        keep = np.argpartition(-values, MAX_VOXELS)[:MAX_VOXELS]
        floor = float(values[keep].min())
        values, coords = values[keep], coords[keep]
    return values, coords, floor


def _slab_ranges(n, step=32):
    return [(i, min(i + step, n)) for i in range(0, n, step)]


def pytom_blank_box(radius):
    """ The voxels pytom_extract_candidates.py removes around a particle (a
    box of 2 x radius + 1): where its spherical mask of that radius, with a
    Gaussian edge of sigma = the radius, is not 0. With that edge it is the
    whole box. """
    box = 2 * radius + 1
    if radius <= 0:
        return np.ones((box,) * 3, dtype=bool)
    c = np.arange(box) - (box - 1) / 2
    r = np.sqrt(((c / radius) ** 2)[:, None, None] + ((c / radius) ** 2)[:, None]
                + (c / radius) ** 2).astype(np.float32)
    r[r <= 1] = 1
    smooth = box // 2
    sigma = smooth / radius
    mask = np.exp(-1 * ((r - 1) / sigma) ** 2)
    return mask > np.exp(-(3 ** 2) / 2.0)


def _pytom_candidates(job, tomo, settings):
    import mrcfile

    tsName = tomo['name']
    with open(job.join(job.coordsFile(tsName, 'job.json'))) as f:
        info = json.load(f)
    stats = info.get('job_stats') or {}
    sigma, searchSpace = stats.get('std'), stats.get('search_space')
    if not sigma or not searchSpace or math.isnan(sigma) or math.isinf(sigma):
        raise ScoreMapError(f"The PyTom job of {tsName} has no score statistics "
                            "(job_stats of its job json).")
    angpix = float(info['voxel_size'])
    radius = int((settings.diameter / 2) / angpix)
    origin = [int(info[f'search_{a}'][0]) for a in 'xyz'] if 'search_x' in info else [0, 0, 0]

    mrc = mrcfile.mmap(job.join(job.scoreFile(tsName)), mode='r', permissive=True)
    data = mrc.data  # z y x
    nz, ny, nx = data.shape
    mask = None
    if settings.apply_mask and tomo.get('mask'):
        dims = info.get('tomo_shape') or [nx, ny, nz]
        mask = _mask_data(job, tomo, tuple(dims[::-1]))
        mask = mask[origin[2]:origin[2] + nz, origin[1]:origin[1] + ny,
                    origin[0]:origin[0] + nx]

    floor = cutoff_from_false_positives(FLOOR_FALSE_POSITIVES, searchSpace, sigma)

    # The scores closer than the radius to the edges are not used
    r = radius

    def slabs():
        for z0, z1 in _slab_ranges(nz - 2 * r):
            z0, z1 = z0 + r, z1 + r
            slab = np.asarray(data[z0:z1, r:ny - r, r:nx - r], dtype=np.float32)
            if mask is not None:
                m = np.asarray(mask[z0:z1, r:ny - r, r:nx - r])
                if m.dtype == np.int8 and m.size and m.max() <= -127:
                    m = m > -128  # a mask stored as signed bytes
                slab = np.where(m > 0, slab, 0)
            yield z0, slab

    if nz <= 2 * r or ny <= 2 * r or nx <= 2 * r:
        values, coords = np.zeros(0, np.float32), np.zeros((0, 3), np.int64)
    else:
        values, coords, floor = _collect(slabs(), floor)
        coords[:, 1] += r
        coords[:, 2] += r

    # From the highest score; of equal scores, the first one in PyTom's
    # array (x, y, z)
    key = (coords[:, 2] * ny + coords[:, 1]) * nz + coords[:, 0]
    order = np.lexsort((key, -values.astype(np.float64)))
    values, coords = values[order], coords[order]

    blank = pytom_blank_box(radius).transpose(2, 1, 0)  # z y x
    box = 2 * radius + 1
    blocked = np.zeros(data.shape, dtype=bool)
    kept = []
    capped = False
    for i, (z, y, x) in enumerate(coords.tolist()):
        if blocked[z, y, x]:
            continue
        kept.append(i)
        if len(kept) >= MAX_CANDIDATES:
            capped = True
            break
        blocked[z - r:z - r + box, y - r:y - r + box, x - r:x - r + box] |= blank
    kept = np.asarray(kept, dtype=np.int64)
    scores = values[kept]
    if capped and len(scores):
        floor = max(floor, float(scores[-1]))
    xyz = coords[kept][:, ::-1] + np.asarray(origin)
    dims = info.get('tomo_shape') or [nx, ny, nz]
    return Candidates(PYTOM, scores, xyz, np.arange(len(scores)), sigma,
                      searchSpace, floor, dims, angpix)


# ---- pyTME ----------------------------------------------------------------
class _Skipped:
    """ Stands for a large block of bytes of the pickle that was not read. """

    def __init__(self, n):
        self.n = n

    def __len__(self):
        return self.n


class _PickleScanner:
    """ A file read by pickletools.genops without the large blocks (the
    arrays): their position and size are kept instead. """
    LARGE = 1 << 20

    def __init__(self, f):
        self.f = f
        self.blocks = []

    def read(self, n):
        if n > self.LARGE:
            self.blocks.append((self.f.tell(), n))
            self.f.seek(n, 1)
            return _Skipped(n)
        return self.f.read(n)

    def readline(self):
        return self.f.readline()

    def tell(self):
        return self.f.tell()


class _SafeUnpickler(pickle.Unpickler):
    """ Reads the small objects of the pyTME pickle (numbers, numpy arrays,
    the arguments of the matching): nothing else is created. """
    ALLOWED = {
        ('numpy._core.multiarray', '_reconstruct'), ('numpy.core.multiarray', '_reconstruct'),
        ('numpy._core.multiarray', 'scalar'), ('numpy.core.multiarray', 'scalar'),
        ('numpy', 'ndarray'), ('numpy', 'dtype'),
        ('argparse', 'Namespace'), ('collections', 'OrderedDict'),
        ('builtins', 'slice'), ('builtins', 'set'), ('builtins', 'frozenset'),
        ('builtins', 'complex'), ('builtins', 'range'),
    }

    def find_class(self, module, name):
        if (module, name) in self.ALLOWED:
            return super().find_class(module, name)
        raise pickle.UnpicklingError(f"{module}.{name} is not expected in a pyTME file")


def _scan_pytme_pickle(f, path):
    """ The layout of a pyTME match pickle (an open file), without reading
    its volumes: (starts, blocks, header) = where each of its pickles
    starts (and the end of the file), the (position, size) of its large
    blocks of bytes, and the opcodes of the first pickle but its bytes. """
    starts = [0]
    scanner = _PickleScanner(f)
    size = os.fstat(f.fileno()).st_size
    header = []
    f.seek(0)
    proto = f.read(2)
    if len(proto) == 2 and proto[0] == 0x80 and proto[1] > 4:
        # Arrays are stored another way (the files of pyTME 0.3 are protocol 4)
        raise ScoreMapError(
            f"{path} was written with the pickle protocol {proto[1]} (a newer "
            "pyTME or Python): its score map can only be read with pyTME.")
    try:
        f.seek(0)
        while f.tell() < size:
            for op, arg, _ in pickletools.genops(scanner):
                if len(starts) == 1 and not isinstance(arg, _Skipped):
                    header.append((op.name, arg))
            starts.append(f.tell())
    except Exception as e:
        raise ScoreMapError(f"Could not read the pyTME file {path}: {e}")
    if len(starts) - 1 < 4 or not scanner.blocks:
        raise ScoreMapError(f"{path} is not a pyTME match file "
                            f"({len(starts) - 1} objects).")
    return starts, scanner.blocks, header


def read_pytme_pickle(path):
    """ What is needed of a pyTME match pickle, without reading its two
    volumes (scores and rotations) into memory:

        scores: the score map, memory mapped (pyTME's array: x y z of the
            tomogram, read-only)
        rotations: number of rotations of the search
        variance: of the scores, stored by the matching (None if not)
        args: the arguments of the matching (a Namespace, or None)

    The file is a sequence of pickles: scores, offset, rotations, the
    rotation matrices by index, [variance,] (origin, _, sampling, args).
    """
    with open(path, 'rb') as f:
        starts, blocks, header = _scan_pytme_pickle(f, path)
        nObjects = len(starts) - 1

        # The scores: shape and type from the numpy state before its bytes
        ints, dtype, order = [], None, None
        afterDtype = False
        for name, arg in header:
            if name.startswith('BININT') and not afterDtype:
                ints.append(int(arg))
            elif name.endswith('UNICODE'):
                if arg == 'dtype':
                    afterDtype = True
                elif afterDtype and dtype is None:
                    dtype = str(arg)
                elif arg in ('<', '>', '|', '='):
                    order = arg
        # ints: [0 (of ndarray((0,))), version, *shape]
        shape = tuple(ints[2:])
        offset, nbytes = blocks[0]
        try:
            dt = np.dtype(dtype).newbyteorder(order if order in ('<', '>') else '=')
            if not shape or int(np.prod(shape)) * dt.itemsize != nbytes:
                raise ValueError(f"shape {shape}, type {dtype}, {nbytes} bytes")
        except Exception as e:
            raise ScoreMapError(f"Could not find the score map in {path}: {e}")
        scores = np.memmap(path, dtype=dt, mode='r', offset=offset, shape=shape)

        def _load(index):
            f.seek(starts[index])
            return _SafeUnpickler(f).load()

        try:
            rotations = len(_load(3))
            variance = None
            if nObjects >= 6:
                v = np.asarray(_load(4), dtype=np.float64).ravel()
                variance = float(v[0]) if len(v) == 1 else None
            last = _load(nObjects - 1)
            args = last[-1] if isinstance(last, (tuple, list)) and len(last) else None
        except Exception as e:
            raise ScoreMapError(f"Could not read the pyTME file {path}: {e}")
    return {'scores': scores, 'rotations': rotations, 'variance': variance,
            'args': args}


def pytme_pickle_args(path):
    """ The arguments of the matching stored in a pyTME match pickle (a
    Namespace: template, template_mask, target...), None if it has none. """
    with open(path, 'rb') as f:
        starts, _, _ = _scan_pytme_pickle(f, path)
        f.seek(starts[-2])
        try:
            last = _SafeUnpickler(f).load()
        except Exception as e:
            raise ScoreMapError(f"Could not read the pyTME file {path}: {e}")
    return last[-1] if isinstance(last, (tuple, list)) and len(last) else None


def rewrite_pytme_pickle(src, dst, **newArgs):
    """ Copy a pyTME match pickle with other values for some arguments of
    the matching (its last pickle), e.g. template and template_mask: pyTME's
    postprocess reads them from the paths stored when the tomogram was
    matched, in a temporary folder that might be gone. The volumes are
    copied as they are (not read into memory). """
    with open(src, 'rb') as f:
        starts, _, _ = _scan_pytme_pickle(f, src)
        f.seek(starts[-2])
        try:
            last = _SafeUnpickler(f).load()
        except Exception as e:
            raise ScoreMapError(f"Could not read the pyTME file {src}: {e}")
        if not isinstance(last, (tuple, list)) or not len(last) \
                or not hasattr(last[-1], '__dict__'):
            raise ScoreMapError(f"{src} has no matching arguments to update.")
        for k, v in newArgs.items():
            setattr(last[-1], k, v)
        f.seek(0)
        remaining = starts[-2]
        with open(dst, 'wb') as out:
            while remaining > 0:
                chunk = f.read(min(remaining, 64 << 20))
                if not chunk:
                    raise ScoreMapError(f"Unexpected end of {src}")
                out.write(chunk)
                remaining -= len(chunk)
            out.write(pickle.dumps(last, protocol=4))


def _pytme_candidates(job, tomo, settings):
    tsName = tomo['name']
    angpix = tomo.get('angpix')
    if not angpix:
        raise ScoreMapError(f"Tomogram {tsName} has no pixel size in "
                            f"{job.jobDir}/tomograms.star.")
    match = read_pytme_pickle(job.join(job.scoreFile(tsName)))
    data = match['scores']  # pyTME's array: x y z of the tomogram
    shape = data.shape

    def voxels(distance):
        return max(1, int(math.ceil(float(distance) / angpix)))

    minDistance = voxels(settings.minDistance())
    boundary = voxels(settings.boundary_distance) if settings.boundary_distance else 0
    if settings.mask_edges and boundary == 0:
        box = job.templateBox()
        if not box:
            raise ScoreMapError("The template of the job was not found, it gives "
                                "the distance to the edges (Mask edges).")
        boundary = int(math.ceil(box / 2))
    b = boundary
    if any(n <= 2 * b for n in shape):
        raise ScoreMapError(f"The distance to the edges ({b} px) leaves nothing "
                            f"of the score map of {tsName}.")

    mask = None
    if settings.apply_mask and tomo.get('mask'):
        mask = _mask_data(job, tomo, shape[::-1]).T  # x y z, a view

    def masked(i0, i1, j0, j1, k0, k1):
        """ The scores of a region as pyTME sees them: multiplied by the
        mask (0 beyond the boundary: only asked inside of it). """
        block = np.asarray(data[i0:i1, j0:j1, k0:k1], dtype=np.float32)
        if mask is not None:
            block = block * np.asarray(mask[i0:i1, j0:j1, k0:k1])
        return block

    n0, n1, n2 = shape
    crop = (n0 - 2 * b, n1 - 2 * b, n2 - 2 * b)
    searchSpace = float(crop[0]) * crop[1] * crop[2] * match['rotations']

    # Standard deviation: the one stored by the matching, else of the scores
    if match['variance'] is not None and match['variance'] > 0:
        sigma = math.sqrt(match['variance'])
    else:
        total = total2 = 0.0
        for i0, i1 in _slab_ranges(crop[0]):
            slab = masked(i0 + b, i1 + b, b, n1 - b, b, n2 - b).astype(np.float64)
            total += slab.sum()
            total2 += (slab * slab).sum()
        n = float(crop[0]) * crop[1] * crop[2]
        sigma = math.sqrt(max(total2 / n - (total / n) ** 2, 0.0))
    if not sigma > 0:
        raise ScoreMapError(f"The scores of {tsName} have no variation.")

    floor = cutoff_from_false_positives(FLOOR_FALSE_POSITIVES, searchSpace, sigma)

    def slabs():
        for i0, i1 in _slab_ranges(crop[0]):
            yield i0 + b, masked(i0 + b, i1 + b, b, n1 - b, b, n2 - b)

    values, coords, floor = _collect(slabs(), floor)
    coords[:, 1] += b
    coords[:, 2] += b
    # From the highest score; of equal scores, the first one in the array
    key = (coords[:, 0] * n1 + coords[:, 1]) * n2 + coords[:, 2]
    order = np.lexsort((key, -values.astype(np.float64)))
    values, coords = values[order], coords[order]

    # Local maxima in a box of minDistance (scipy's maximum_filter: from
    # -(size // 2) on each axis), the scores beyond the boundary being 0
    lo = minDistance // 2
    hi = minDistance - lo  # exclusive

    def is_peak(i, j, k, value):
        return masked(max(i - lo, b), min(i + hi, n0 - b),
                      max(j - lo, b), min(j + hi, n1 - b),
                      max(k - lo, b), min(k + hi, n2 - b)).max() <= value

    # ... of which those too close to a higher one are left out: pyTME
    # (find_candidate_indices, on voxels) compares the distances as whole
    # numbers, so it leaves out those closer than minDistance + 1
    reach = minDistance + 1
    reach2 = reach * reach
    cells = {}

    def near(i, j, k):
        ci, cj, ck = i // reach, j // reach, k // reach
        for a in (ci - 1, ci, ci + 1):
            for c in (cj - 1, cj, cj + 1):
                for p in cells.get((a, c), ()):
                    if (abs(p[2] // reach - ck) <= 1 and
                            (p[0] - i) ** 2 + (p[1] - j) ** 2 + (p[2] - k) ** 2 < reach2):
                        return True
        return False

    kept, ranks = [], []
    rank = 0
    capped = False
    # A voxel with a higher one in its box is not a peak: only the voxels
    # not in the reach of the box of a higher one are checked
    covered = np.zeros(shape, dtype=bool)
    for n, ((i, j, k), value) in enumerate(zip(coords.tolist(), values.tolist())):
        if covered[i, j, k]:
            continue
        # The voxels v whose box holds this one: v - lo <= this < v + hi
        covered[max(i - hi + 1, 0):i + lo + 1, max(j - hi + 1, 0):j + lo + 1,
                max(k - hi + 1, 0):k + lo + 1] = True
        if not is_peak(i, j, k, value):
            continue
        if not near(i, j, k):
            cells.setdefault((i // reach, j // reach), []).append((i, j, k))
            kept.append(n)
            ranks.append(rank)
            if len(kept) >= MAX_CANDIDATES:
                capped = True
                break
        rank += 1
    kept = np.asarray(kept, dtype=np.int64)
    scores = values[kept]
    if capped and len(scores):
        floor = max(floor, float(scores[-1]))
    return Candidates(PYTME, scores, coords[kept], ranks, sigma, searchSpace,
                      floor, list(shape), angpix)


def cache_path(job, tsName, settings):
    """ The file of the candidates of a tomogram for these peak settings
    (ExtractSettings.peakKey, e.g. another particle diameter is another
    file: the lists of the values tried are all kept). """
    key = json.dumps(settings.peakKey(), sort_keys=True)
    tag = hashlib.sha1(key.encode()).hexdigest()[:8]
    return job.join(CACHE_DIR, job.jobDir.replace(os.sep, '_'), f'{tsName}.{tag}.npz')


def _cache_key(job, tsName, settings):
    files = [job.scoreFile(tsName)]
    if job.program == PYTOM:
        files.append(job.coordsFile(tsName, 'job.json'))
    tomo = job.tomogram(tsName)
    if settings.apply_mask and tomo.get('mask'):
        files.append(tomo['mask'])
    return {'files': [_file_key(job.join(f)) for f in files],
            'peaks': settings.peakKey(),
            'limits': [FLOOR_FALSE_POSITIVES, MAX_VOXELS, MAX_CANDIDATES]}


def cached_candidates(job, tsName, settings):
    """ The candidates of the tomogram already computed for these settings
    (and files), None if there are none. """
    if not job.hasScores(tsName):
        return None
    try:
        key = _cache_key(job, tsName, settings)
    except OSError:
        return None
    return Candidates.load(cache_path(job, tsName, settings), json.loads(json.dumps(key)))


def candidates(job, tsName, settings, cache=True):
    """ The candidates of a tomogram of the job for these settings: read
    from the cache, or computed from its score map (and saved). """
    if not job.hasScores(tsName):
        raise ScoreMapError(
            f"The score map of {tsName} is not in {job.jobDir}/Coordinates "
            f"({os.path.basename(job.scoreFile(tsName))}).")
    if errors := settings.validate():
        raise ScoreMapError(' '.join(errors))
    key = json.loads(json.dumps(_cache_key(job, tsName, settings)))
    path = cache_path(job, tsName, settings)
    if cache and (found := Candidates.load(path, key)) is not None:
        return found
    tomo = job.tomogram(tsName)
    compute = _pytom_candidates if job.program == PYTOM else _pytme_candidates
    result = compute(job, tomo, settings)
    if cache:
        try:
            result.save(path, key)
        except OSError:
            pass  # e.g. a project that can not be written: computed each time
    return result


# --------------------------------------------------------------------------
# The cut-off a job ran with, from its particles
# --------------------------------------------------------------------------
# Tomograms looked at for it (those with particles, from the first)
USED_CUTOFF_TOMOGRAMS = 50


def tomogram_noise(job, tsName, settings, compute=False):
    """ (standard deviation, search space) of the scores of a tomogram,
    what its false positives are counted with, when they are known without
    reading its score map: those PyTom wrote (the job json of the
    tomogram) or, for pyTME, those of its candidates already found for
    these settings. None if they are not known. compute: for pyTME, the
    candidates not found yet are found now (its score map is read, some
    seconds, and they are kept as those of the wizard). """
    try:
        if job.program == PYTOM:
            with open(job.join(job.coordsFile(tsName, 'job.json'))) as f:
                stats = json.load(f).get('job_stats') or {}
            sigma, searchSpace = float(stats['std']), float(stats['search_space'])
        else:
            key = json.loads(json.dumps(_cache_key(job, tsName, settings)))
            # Only its header, not the peaks
            with np.load(cache_path(job, tsName, settings), allow_pickle=False) as npz:
                meta = json.loads(str(npz['meta']))
            if meta.get('key') != key or meta.get('version') != CACHE_VERSION:
                raise KeyError('other settings')
            sigma, searchSpace = float(meta['sigma']), float(meta['searchSpace'])
    except Exception:
        if not compute or job.program == PYTOM:
            return None
        try:
            found = candidates(job, tsName, settings)
            sigma, searchSpace = found.sigma, found.searchSpace
        except Exception:
            return None
    if not (math.isfinite(sigma) and sigma > 0 and searchSpace > 0):
        return None
    return sigma, searchSpace



def _round_up(value, digits=2):
    """ The value rounded up to these significant digits (a value just
    over a round one, by less than 0.1 %, is that one). """
    if not value > 0:
        return value
    step = 10 ** (math.floor(math.log10(value)) - digits + 1)
    return float(f'{math.ceil(value * (1 - 1e-3) / step) * step:.{digits}g}')


def used_cutoff(job, scores, settings, compute=False):
    """ The cut-off the particles of a job show, when it is not the one of
    its settings: a job may run with another cut-off than its params say
    (e.g. one set by the launcher of the program), and then it has
    particles under the cut-off of its params.

    scores: {tsName: scores of its particles} of the job
        (job_particle_scores); settings: of the job (PickingJob.settingsOf).

    The lowest particle of a tomogram is just over the cut-off it was
    extracted with (never under it). With a number of false positives the
    cut-off of each tomogram comes from its noise; with a score it is the
    same in all of them: the one the lowest particles follow closest is the
    answer, {'false_positives': n} (the highest number the lowest particles
    show, rounded up to 2 digits, e.g. 9.94 -> 10) or {'min_score': score}
    (the lowest score, rounded down), with 'tomograms': how many it comes
    from. None when no particle is under the cut-off of the settings, or it
    can not be told (no particles, the noise of the tomograms not known).

    Not used: the tomograms with as many particles as the maximum (their
    lowest particle is not at the cut-off).

    compute: the noise of the tomograms that is not known yet is found now
    (pyTME: their score maps are read, see tomogram_noise), so the answer
    is the same whatever was looked at before. For a job; without it only
    what is known is used (quick, for a page). """
    rows = []
    for tomo in job.tomograms():
        values = scores.get(tomo['name'])
        if values is None or not len(values):
            continue
        if settings.max_particles and len(values) >= settings.max_particles:
            continue
        noise = tomogram_noise(job, tomo['name'], settings, compute=compute)
        if noise is None:
            continue
        rows.append((float(np.min(values)),) + noise)
        if len(rows) >= USED_CUTOFF_TOMOGRAMS:
            break
    if not any(low < settings_cutoff(job.program, settings, space, sigma) - 1e-5
               for low, sigma, space in rows):
        return None

    falsePositives = max(false_positives_from_cutoff(low, space, sigma)
                         for low, sigma, space in rows)
    if not falsePositives > 0:
        return None
    falsePositives = _round_up(falsePositives)
    score = min(low for low, _, _ in rows)
    # How far the lowest particles are from each cut-off
    cuts = [cutoff_from_false_positives(falsePositives, space, sigma)
            for _, sigma, space in rows]
    asFalsePositives = float(np.median([row[0] - cut for row, cut in zip(rows, cuts)]))
    asScore = float(np.median([low - score for low, _, _ in rows]))
    # A score only when it is clearly closer, and the tomograms tell them
    # apart: with the same noise in all of them both are the same cut-off
    apart = max(cuts) - min(cuts) > 1e-3 * max(cuts)
    if apart and asScore < 0.5 * asFalsePositives:
        return {'min_score': math.floor(score * 1e4) / 1e4, 'tomograms': len(rows)}
    return {'false_positives': falsePositives, 'tomograms': len(rows)}


def used_settings(job, jobDir, scores=None, compute=False):
    """ (the extraction settings of a job with coordinates from the score
    maps of this picking job, with the cut-off its particles show when it
    is another one; that cut-off, see used_cutoff, or None). scores: of
    its particles, read if not given. For a subset: of the job its
    particles come from (all of them, not those left). compute: see
    used_cutoff. """
    jobDir = job.extractionJobDir(job.project, jobDir)
    settings = job.settingsOf(jobDir)
    if scores is None:
        scores = job_particle_scores(job.project, jobDir)
    used = used_cutoff(job, scores, settings, compute=compute)
    if used:
        settings.false_positives = used.get('false_positives')
        settings.min_score = used.get('min_score')
    return settings, used


# --------------------------------------------------------------------------
# The score map as a volume (to look at it)
# --------------------------------------------------------------------------
# pyTME keeps its score map in a pickle: the viewers read a copy as an MRC
# file (half precision), of the last tomograms looked at
MRC_COPIES = 4
MRC_SUFFIX = '_scores.mrc'


def score_map_mrc(job, tsName, angpix=None):
    """ The score map of a tomogram as an MRC file on the grid of the
    tomogram (project path), to look at it: the scores.mrc of PyTom or, for
    pyTME, a copy of the scores of its pickle in the cache folder (written
    the first time, only those of the last MRC_COPIES tomograms are kept). """
    if not job.hasScores(tsName):
        raise ScoreMapError(
            f"The score map of {tsName} is not in {job.jobDir}/Coordinates "
            f"({os.path.basename(job.scoreFile(tsName))}).")
    src = job.scoreFile(tsName)
    if job.program == PYTOM:
        return src
    folder = os.path.join(CACHE_DIR, job.jobDir.replace(os.sep, '_'))
    dst = os.path.join(folder, f'{tsName}{MRC_SUFFIX}')
    srcPath, dstPath = job.join(src), job.join(dst)
    if os.path.exists(dstPath) and os.path.getmtime(dstPath) >= os.path.getmtime(srcPath):
        return dst

    import mrcfile
    scores = read_pytme_pickle(srcPath)['scores']  # x, y, z
    nx, ny, nz = scores.shape
    # Transposed in memory by blocks that fit in the processor cache (the
    # whole array at once, or through a mapped file, takes minutes) and
    # written at once: 1 GB for a tomogram of 1024 x 1024 x 512
    data = np.empty((nz, ny, nx), dtype=np.float16)
    block = 64
    for x0 in range(0, nx, block):
        slab = np.ascontiguousarray(scores[x0:x0 + block])
        for y0 in range(0, ny, block):
            for z0 in range(0, nz, block):
                data[z0:z0 + block, y0:y0 + block, x0:x0 + block] = (
                    slab[:, y0:y0 + block, z0:z0 + block].transpose(2, 1, 0))
    os.makedirs(job.join(folder), exist_ok=True)
    tmp = f'{dstPath}.{os.getpid()}.{threading.get_ident()}.tmp'
    try:
        with mrcfile.new(tmp, overwrite=True) as mrc:
            mrc.set_data(data)
            if angpix := (angpix or job.tomogram(tsName).get('angpix')):
                mrc.voxel_size = angpix
        os.replace(tmp, dstPath)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)
    _remove_old_copies(job.join(CACHE_DIR), keep=dstPath)
    return dst


def _remove_old_copies(cacheDir, keep):
    """ Keep the newest MRC_COPIES copies of the cache folder. """
    copies = []
    for root, _, files in os.walk(cacheDir):
        for name in files:
            if name.endswith(MRC_SUFFIX):
                path = os.path.join(root, name)
                try:
                    copies.append((os.path.getmtime(path), path))
                except OSError:
                    pass
    for _, path in sorted(copies, reverse=True)[MRC_COPIES:]:
        if path != keep:
            try:
                os.remove(path)
            except OSError:
                pass


# --------------------------------------------------------------------------
# Counts of many tomograms (the wizard, the results view)
# --------------------------------------------------------------------------
# Candidates read from the cache, kept in memory: (path, mtime) -> Candidates
_MEMORY = {}
_MEMORY_LIMIT = 400


def loaded_candidates(job, tsName, settings):
    """ The candidates of the tomogram already computed (cached_candidates),
    kept in memory between calls. None if there are none. """
    path = cache_path(job, tsName, settings)
    try:
        stamp = (path, os.stat(path).st_mtime_ns,
                 json.dumps(_cache_key(job, tsName, settings), sort_keys=True))
    except OSError:
        return None
    found = _MEMORY.get(stamp)
    if found is None:
        found = cached_candidates(job, tsName, settings)
        if found is not None:
            while len(_MEMORY) >= _MEMORY_LIMIT:
                _MEMORY.pop(next(iter(_MEMORY)))
            _MEMORY[stamp] = found
    return found


def _round(value, digits=4):
    """ A number with these significant digits (None if it is not finite). """
    value = float(value)
    return float(f'{value:.{digits}g}') if math.isfinite(value) else None


def false_positives_grid(maximum=FLOOR_FALSE_POSITIVES, minimum=0.01, perDecade=4):
    """ Numbers of false positives for a curve, evenly spaced in log. """
    n = int(round(math.log10(maximum / minimum) * perDecade))
    return [float(f'{minimum * 10 ** (i / perDecade):.3g}') for i in range(n + 1)]


def tomogram_count(cands, settings):
    """ What the settings give for a tomogram (its Candidates): {count,
    cutoff (score), sigmas (the cut-off in standard deviations),
    falsePositives (the number of false positives that cut-off accepts in
    this tomogram: both ways of giving a cut-off, side by side), below (the
    cut-off is under the floor of the candidates: the count is a lower
    bound), candidates, floor, maxScore (the highest peak)}. """
    cutoff = cands.cutoff(settings)
    return {
        'count': cands.count(cutoff, settings.max_particles),
        'cutoff': round(cutoff, 6),
        'sigmas': round(cutoff / cands.sigma, 3) if cands.sigma else None,
        'falsePositives': _round(cands.falsePositives(cutoff), 3),
        'maxScore': round(float(cands.scores[0]), 6) if len(cands) else None,
        'below': bool(cands.below(cutoff)),
        'candidates': len(cands),
        'floor': round(cands.floor, 6),
    }


def counts_curve(candidates, settings, grid=None):
    """ The total number of particles of these tomograms (a list of
    Candidates) for each number of false positives of the grid (the cut-off
    is only that number: no score), with the other settings as given
    (maximum number of particles):
    {falsePositives: [...], particles: [...], complete: [...]}; complete is
    False where the cut-off of some tomogram is below its floor. """
    # pyTME takes less than 1 false positive as 1
    grid = grid or false_positives_grid(minimum=1.0 if settings.program == PYTME else 0.01)
    particles, complete = [], []
    s = ExtractSettings(settings.program, settings.asDict())
    s.min_score = None
    for fp in grid:
        s.false_positives = fp
        total, ok = 0, True
        for c in candidates:
            cutoff = c.cutoff(s)
            total += c.count(cutoff, s.max_particles)
            ok = ok and not c.below(cutoff)
        particles.append(total)
        complete.append(ok)
    return {'falsePositives': grid, 'particles': particles, 'complete': complete}


def score_curve(candidates, settings, points=40):
    """ As counts_curve for a score cut-off, the same in every tomogram
    (no false positives): {scores: [...], particles: [...], complete:
    [...]}, from the lowest score the lists of these tomograms are complete
    down to (the highest of their floors) to their highest peak. None
    without peaks. """
    tops = [float(c.scores[0]) for c in candidates if len(c)]
    if not tops:
        return None
    low, high = max(c.floor for c in candidates), max(tops)
    if not high > low:
        low = min(c.floor for c in candidates)
    if not high > low:
        return None
    s = ExtractSettings(settings.program, settings.asDict())
    s.false_positives = None
    grid = [round(low + (high - low) * i / (points - 1), 5) for i in range(points)]
    particles, complete = [], []
    for score in grid:
        s.min_score = score
        particles.append(sum(c.count(score, s.max_particles) for c in candidates))
        complete.append(not any(c.below(score) for c in candidates))
    return {'scores': grid, 'particles': particles, 'complete': complete}
