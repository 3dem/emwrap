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

""" The score maps of the template matching jobs (emwrap.base.score_maps),
the wizard of emw-extract-coordinates (score_wizards) and the params of its
job (extract_coordinates), on small made-up jobs of PyTom and pyTME: the
peaks are compared with those found the simple way (as each program does).

    python -m unittest emwrap.tests.test_score_maps
"""

import argparse
import json
import math
import os
import pickle
import tempfile
import unittest
from unittest import mock

import mrcfile
import numpy as np

from emtools.utils import FolderManager
from emtools.metadata import StarFile, Table, RelionStar

from emwrap.base import score_maps as sm
from emwrap.base.score_wizards import ExtractCoordinatesWizard, ExtractCoordinatesAdaptor
from emwrap.base.wizards import WizardError
from emwrap.pytom.pytom import PyTom

ANGPIX = 10.0
SHAPE = (24, 40, 48)  # z y x
SIGMA = 0.05
ROTATIONS = 100


def _scores(seed):
    """ Noise with some peaks, z y x. """
    rng = np.random.default_rng(seed)
    data = np.abs(rng.normal(0, SIGMA, SHAPE)).astype(np.float32)
    for _ in range(25):
        z, y, x = (int(rng.integers(0, n)) for n in SHAPE)
        data[z, y, x] = float(rng.uniform(0.3, 0.9))
    return data


def _write_mrc(path, data):
    with mrcfile.new(path, overwrite=True) as mrc:
        mrc.set_data(data)
        mrc.voxel_size = ANGPIX


def _pytom_reference(data, radius, cutoff, mask=None):
    """ pytom_extract_candidates.py: the highest score, a box removed
    around it, and so on while it is above the cut-off. """
    vol = data.transpose(2, 1, 0).copy()  # x y z, as PyTom reads it
    if mask is not None:
        vol[mask.transpose(2, 1, 0) <= 0] = 0
    r = radius
    vol[:r], vol[-r:] = 0, 0
    vol[:, :r], vol[:, -r:] = 0, 0
    vol[:, :, :r], vol[:, :, -r:] = 0, 0
    found = []
    while True:
        i = np.unravel_index(vol.argmax(), vol.shape)
        if vol[i] <= cutoff:
            return found
        found.append((float(vol[i]), tuple(int(v) for v in i)))
        vol[max(i[0] - r, 0):i[0] + r + 1, max(i[1] - r, 0):i[1] + r + 1,
            max(i[2] - r, 0):i[2] + r + 1] = 0


def _pytme_reference(data, minDistance, boundary, cutoff):
    """ pyTME's PeakCallerMaximumFilter: the local maxima in a box of the
    minimum distance, from the highest one, without those closer than the
    minimum distance (+ 1: whole numbers) to one already taken. """
    vol = data.copy()  # x y z
    b = boundary
    inside = np.zeros(vol.shape, dtype=bool)
    inside[b:vol.shape[0] - b, b:vol.shape[1] - b, b:vol.shape[2] - b] = True
    vol[~inside] = 0
    lo, hi = minDistance // 2, minDistance - minDistance // 2
    peaks = []
    for i, j, k in np.argwhere(inside & (vol >= cutoff)).tolist():
        box = vol[max(i - lo, 0):i + hi, max(j - lo, 0):j + hi, max(k - lo, 0):k + hi]
        if box.max() <= vol[i, j, k]:
            peaks.append((float(vol[i, j, k]), (i, j, k)))
    peaks.sort(key=lambda p: (-p[0], p[1]))
    kept = []
    for score, p in peaks:
        if all(sum((a - c) ** 2 for a, c in zip(p, q)) >= (minDistance + 1) ** 2
               for _, q in kept):
            kept.append((score, p))
    return kept


class TestCutoff(unittest.TestCase):

    def test_erfcinv(self):
        self.assertAlmostEqual(sm.erfcinv(0.5), 0.4769362762, places=8)
        self.assertAlmostEqual(sm.erfcinv(1.0), 0.0, places=8)
        for y in (1e-12, 1e-6, 0.1, 1.5):
            self.assertAlmostEqual(math.erfc(sm.erfcinv(y)) / y, 1.0, places=6)

    def test_false_positives(self):
        space, sigma = 8.3e12, 0.06
        strict = sm.cutoff_from_false_positives(1, space, sigma)
        loose = sm.cutoff_from_false_positives(100, space, sigma)
        self.assertGreater(strict, loose)
        self.assertAlmostEqual(strict / sigma, 7.31, places=1)
        for fp, cut in ((1, strict), (100, loose)):
            self.assertAlmostEqual(sm.false_positives_from_cutoff(cut, space, sigma) / fp,
                                   1.0, places=5)

    def test_choice(self):
        for value in ('', 'job', None, 'None'):
            self.assertIsNone(sm.choice_bool(value))
        self.assertTrue(sm.choice_bool('yes'))
        self.assertTrue(sm.choice_bool(True))
        self.assertFalse(sm.choice_bool('no'))
        self.assertFalse(sm.choice_bool('False'))


class _Project(unittest.TestCase):
    """ A project folder with a PyTom job, a pyTME job and an extraction of
    the pyTME one: 2 tomograms each (TS_01 with a mask). """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.project = FolderManager(self.root)
        # The volumes of these small maps are found as the large ones
        self.large = sm._PickleScanner.LARGE
        sm._PickleScanner.LARGE = 1 << 16
        os.makedirs(self._p('Tomograms'))
        self.data = {}
        self.mask = np.zeros(SHAPE, np.int8)
        self.mask[:, :, :30] = 1
        _write_mrc(self._p('Tomograms/TS_01_mask.mrc'), self.mask)
        for i, name in enumerate(('TS_01', 'TS_02')):
            self.data[name] = _scores(i + 1)
            _write_mrc(self._p(f'Tomograms/{name}.mrc'), np.zeros(SHAPE, np.float32))
        _write_mrc(self._p('template.mrc'), np.zeros((8, 8, 8), np.float32))
        self._pytom('PyTom/job001')
        self._pytme('PyTME/job002')
        self._job('ExtractCoordinates/job003', sm.EXTRACT_JOBTYPE, {
            'input_coordinates': 'PyTME/job002/optimisation_set.star',
            'false_positives': '50'}, picks=(3, 4))

    def tearDown(self):
        sm._PickleScanner.LARGE = self.large
        self.tmp.cleanup()

    def _p(self, rel):
        return os.path.join(self.root, rel)

    def _job(self, jobDir, jobType, params, picks=(5, 7), names=('TS_01', 'TS_02')):
        os.makedirs(self._p(os.path.join(jobDir, 'Coordinates')), exist_ok=True)
        RelionStar.write_jobstar(jobType, params, self._p(os.path.join(jobDir, 'job.star')))
        t = Table(['rlnTomoName', 'rlnTomoTiltSeriesPixelSize', 'rlnTomoTomogramBinning',
                   'rlnTomoReconstructedTomogram', 'emwTomoMask', 'rlnParticleNumber'])
        for name, n in zip(names, picks):
            t.addRowValues(name, ANGPIX / 4, 4, f'Tomograms/{name}.mrc',
                           'Tomograms/TS_01_mask.mrc' if name == 'TS_01' else 'None', n)
        with StarFile(self._p(os.path.join(jobDir, 'tomograms.star')), 'w') as sf:
            sf.writeTable('global', t)
        with open(self._p(os.path.join(jobDir, 'optimisation_set.star')), 'w') as f:
            f.write('\n')

    def _pytom(self, jobDir):
        self._job(jobDir, 'emw-pytom', {
            'pytom_extract.particle-diameter': 60, 'pytom_extract.n': 500,
            'pytom_extract.number-of-false-positives': 1, 'pytom.template': 'template.mrc'})
        for name, data in self.data.items():
            prefix = self._p(os.path.join(jobDir, 'Coordinates', name))
            _write_mrc(f'{prefix}_scores.mrc', data)
            with open(f'{prefix}_job.json', 'w') as f:
                json.dump({'voxel_size': ANGPIX, 'tomo_id': name,
                           'tomo_shape': list(SHAPE[::-1]),
                           'search_x': [0, SHAPE[2]], 'search_y': [0, SHAPE[1]],
                           'search_z': [0, SHAPE[0]],
                           'job_stats': {'search_space': data.size * ROTATIONS,
                                         'variance': SIGMA ** 2, 'std': SIGMA}}, f)

    def _pytme(self, jobDir):
        self._job(jobDir, 'emw-pytme', {
            'pytme_postprocess.particle-diameter': 60, 'pytme_postprocess.num-peaks': 500,
            'pytme_postprocess.n-false-positives': 10,
            'pytme_postprocess.min-boundary-distance': 30,
            'pytme.template': 'template.mrc', 'launcher': 'pytme.sh'})
        for name, data in self.data.items():
            self._pickle(self._p(os.path.join(jobDir, 'Coordinates', f'{name}_match.pickle')),
                         data, template='/gone/tmp/template_pad.mrc')

    @staticmethod
    def _pickle(path, data, protocol=4, **args):
        """ As pyTME 0.3 writes it: the objects one after the other, with
        the pickle protocol 4. """
        scores = np.ascontiguousarray(data.transpose(2, 1, 0))  # x y z
        objects = [
            scores, (0, 0, 0), np.zeros(scores.shape, np.int32),
            {i: np.eye(3) for i in range(ROTATIONS)},
            np.asarray([SIGMA ** 2], np.float32),
            ((0, 0, 0), None, (ANGPIX,) * 3, argparse.Namespace(target='tomo.mrc', **args)),
        ]
        with open(path, 'wb') as f:
            for obj in objects:
                pickle.dump(obj, f, protocol=protocol)


class TestPickingJob(_Project):

    def test_jobs(self):
        job = sm.PickingJob(self.project, 'PyTom/job001')
        self.assertEqual((job.program, job.label), (sm.PYTOM, 'PyTom'))
        tomos = job.tomograms()
        self.assertEqual([t['name'] for t in tomos], ['TS_01', 'TS_02'])
        self.assertEqual(tomos[0]['mask'], 'Tomograms/TS_01_mask.mrc')
        self.assertIsNone(tomos[1]['mask'])
        self.assertAlmostEqual(tomos[0]['angpix'], ANGPIX)
        self.assertEqual(tomos[1]['picks'], 7)
        self.assertTrue(job.hasScores('TS_01'))
        os.remove(self._p('PyTom/job001/Coordinates/TS_02_job.json'))
        self.assertFalse(job.hasScores('TS_02'))

    def test_from_coordinates(self):
        # The coordinates of an extraction are those of its picking job
        job = sm.PickingJob.fromCoordinates(
            self.project, 'ExtractCoordinates/job003/optimisation_set.star')
        self.assertEqual((job.jobDir, job.program), ('PyTME/job002', sm.PYTME))
        with self.assertRaisesRegex(sm.ScoreMapError, 'template matching'):
            self._job('Other/job004', 'emw-subset-particles', {})
            sm.PickingJob.fromCoordinates(self.project, 'Other/job004/particles.star')
        with self.assertRaises(sm.ScoreMapError):
            sm.PickingJob.fromCoordinates(self.project, '')

    def test_subset(self):
        # A subset of an extraction (one of its tomograms): its coordinates
        # are still those of the picking job, extracted by that extraction
        self._job('Subset/job005', 'emw-subset-particles', {
            'input_set': 'ExtractCoordinates/job003/optimisation_set.star'},
            picks=(4,), names=('TS_02',))
        chain = sm.PickingJob.jobChain(self.project, 'Subset/job005')
        self.assertEqual(chain, [('Subset/job005', 'emw-subset-particles'),
                                 ('ExtractCoordinates/job003', sm.EXTRACT_JOBTYPE),
                                 ('PyTME/job002', 'emw-pytme')])
        job = sm.PickingJob.fromCoordinates(self.project, 'Subset/job005/optimisation_set.star')
        self.assertEqual(job.jobDir, 'PyTME/job002')
        self.assertEqual(sm.PickingJob.extractionJobDir(self.project, 'Subset/job005'),
                         'ExtractCoordinates/job003')
        self.assertEqual(sm.PickingJob.extractionJobDir(self.project, 'PyTME/job002'),
                         'PyTME/job002')
        self.assertEqual(job.settingsOf('Subset/job005').false_positives, 50.0)
        self.assertEqual([t['name'] for t in sm.job_tomograms(self.project, 'Subset/job005')],
                         ['TS_02'])
        # A job that reads itself does not hang
        self._job('Subset/job006', 'emw-subset-particles', {
            'input_set': 'Subset/job006/optimisation_set.star'})
        self.assertEqual(sm.PickingJob.matchingJobDir(self.project, 'Subset/job006'),
                         'Subset/job006')

    def test_settings(self):
        job = sm.PickingJob(self.project, 'PyTME/job002')
        s = job.settings()
        self.assertEqual((s.diameter, s.false_positives, s.min_score, s.max_particles),
                         (60.0, 10.0, None, 500))
        self.assertEqual((s.minDistance(), s.boundary_distance), (30.0, 30.0))
        # Empty values are those of the job
        s = job.settings({'diameter': '', 'max_particles': None, 'min_distance': 50})
        self.assertEqual((s.diameter, s.max_particles, s.minDistance()), (60.0, 500, 50.0))
        # A cut-off given replaces both of the job
        s = job.settings({'min_score': 0.3})
        self.assertEqual((s.false_positives, s.min_score), (None, 0.3))
        s = job.settings({'false_positives': '2'})
        self.assertEqual((s.false_positives, s.min_score), (2.0, None))
        self.assertTrue(job.settings({'false_positives': -1}).validate())
        self.assertFalse(job.settings().validate())


class TestUsedCutoff(_Project):
    """ The cut-off a job ran with, from its particles (e.g. a cut-off set
    by the launcher of the program, that is not in its params). """
    JOB = 'PyTom/job001'

    def setUp(self):
        super().setUp()
        # Another noise in TS_02: a number of false positives is then
        # another score in each tomogram
        path = self._p(f'{self.JOB}/Coordinates/TS_02_job.json')
        with open(path) as f:
            info = json.load(f)
        info['job_stats']['std'] = SIGMA * 1.2
        with open(path, 'w') as f:
            json.dump(info, f)
        self.job = sm.PickingJob(self.project, self.JOB)
        self.space = float(np.prod(SHAPE)) * ROTATIONS

    def _cut(self, name, fp):
        return sm.cutoff_from_false_positives(
            fp, self.space, SIGMA * (1.2 if name == 'TS_02' else 1))

    def _particles(self, lowest, n=5, jobDir=None):
        """ particles.star of the job: n particles per tomogram, down to
        its lowest score. """
        t = Table(['rlnTomoName', 'rlnLCCmax'])
        for name, low in lowest.items():
            for i in range(n):
                t.addRowValues(name, f'{low + 0.01 * (n - 1 - i):.7f}')
        with StarFile(self._p(os.path.join(jobDir or self.JOB, 'particles.star')), 'w') as sf:
            sf.writeTable('particles', t)

    def _used(self):
        return sm.used_settings(self.job, self.JOB)

    def test_noise(self):
        s = self.job.settings()
        self.assertEqual(sm.tomogram_noise(self.job, 'TS_01', s), (SIGMA, self.space))
        self.assertIsNone(sm.tomogram_noise(self.job, 'TS_09', s))
        # pyTME: of the candidates already found
        job = sm.PickingJob(self.project, 'PyTME/job002')
        s = job.settings()
        self.assertIsNone(sm.tomogram_noise(job, 'TS_01', s))
        c = sm.candidates(job, 'TS_01', s)
        self.assertEqual(sm.tomogram_noise(job, 'TS_01', s), (c.sigma, c.searchSpace))
        # ... or found for it when asked (a job), and then kept
        self.assertIsNone(sm.tomogram_noise(job, 'TS_02', s))
        noise = sm.tomogram_noise(job, 'TS_02', s, compute=True)
        self.assertIsNotNone(noise)
        self.assertEqual(sm.tomogram_noise(job, 'TS_02', s), noise)
        self.assertIsNone(sm.tomogram_noise(job, 'TS_09', s, compute=True))

    def test_pytme_without_the_peaks(self):
        # pyTME does not write the noise of a tomogram: it is the one of
        # its peaks. A job finds them (compute), so its cut-off does not
        # depend on the tomograms looked at before in the wizard
        job = sm.PickingJob(self.project, 'PyTME/job002')
        s = job.settings()
        lowest = {}
        for name in ('TS_01', 'TS_02'):
            c = sm.candidates(job, name, s, cache=False)
            lowest[name] = sm.cutoff_from_false_positives(200, c.searchSpace, c.sigma) + 2e-6
        self._particles(lowest, jobDir='PyTME/job002')
        self.assertIsNone(sm.used_settings(job, 'PyTME/job002')[1])
        settings, used = sm.used_settings(job, 'PyTME/job002', compute=True)
        self.assertEqual(used, {'false_positives': 200.0, 'tomograms': 2})
        self.assertEqual(settings.false_positives, 200.0)
        # Now they are known without it
        self.assertEqual(sm.used_settings(job, 'PyTME/job002')[1], used)

    def test_as_the_params(self):
        # Without particles, or with all of them over the cut-off of the params
        self.assertEqual(self._used()[1], None)
        self._particles({n: self._cut(n, 1) + 0.002 for n in ('TS_01', 'TS_02')})
        settings, used = self._used()
        self.assertIsNone(used)
        self.assertEqual((settings.false_positives, settings.min_score), (1.0, None))

    def test_false_positives(self):
        # Extracted with 100 false positives (the params say 1): the lowest
        # particles are just over that cut-off of their tomogram
        self._particles({'TS_01': self._cut('TS_01', 100) + 0.004,
                         'TS_02': self._cut('TS_02', 100) + 2e-6})
        settings, used = self._used()
        self.assertEqual(used, {'false_positives': 100.0, 'tomograms': 2})
        self.assertEqual((settings.false_positives, settings.min_score), (100.0, None))
        # Never over the lowest particle: they are all extracted again
        for name in ('TS_01', 'TS_02'):
            self.assertLessEqual(self._cut(name, used['false_positives']),
                                 self._cut(name, 100) + 2e-6)
        # A tomogram with as many particles as the maximum does not tell
        self._particles({'TS_01': self._cut('TS_01', 100) + 0.004,
                         'TS_02': self._cut('TS_02', 100) + 2e-6}, n=500)
        self.assertIsNone(self._used()[1])

    def test_round_up(self):
        self.assertEqual([sm._round_up(v) for v in (9.94, 9.99, 10.0, 10.004, 10.2, 0.0996, 123.0)],
                         [10.0, 10.0, 10.0, 10.0, 11.0, 0.1, 130.0])

    def test_score(self):
        # Extracted with a score cut-off: the same lowest score in both
        self._particles({'TS_01': 0.21003, 'TS_02': 0.2101})
        settings, used = self._used()
        self.assertEqual(used, {'min_score': 0.21, 'tomograms': 2})
        self.assertEqual((settings.false_positives, settings.min_score), (None, 0.21))

    def test_extract_job(self):
        # The settings of an emw-extract-coordinates job: its own over
        # those of the picking job
        job = sm.PickingJob(self.project, 'PyTME/job002')
        s = job.settingsOf('ExtractCoordinates/job003')
        self.assertEqual((s.false_positives, s.min_score, s.diameter), (50.0, None, 60.0))
        self.assertEqual(s.cutoffText(), '50 false positives')
        self.assertEqual(job.settingsOf('PyTME/job002').false_positives, 10.0)

    def test_wizard_starts_there(self):
        self._particles({'TS_01': self._cut('TS_01', 100) + 0.004,
                         'TS_02': self._cut('TS_02', 100) + 2e-6})
        wizard = ExtractCoordinatesWizard(self.project)
        adaptor = ExtractCoordinatesAdaptor(self.project)
        params = {'input_coordinates': f'{self.JOB}/optimisation_set.star'}
        prepared = wizard.prepare(adaptor.toWizard(params))
        self.assertEqual((prepared['inputs']['false_positives'], prepared['inputs']['min_score']),
                         (100.0, None))
        self.assertEqual(prepared['data']['jobCutoff'], {
            'false_positives': 100.0, 'min_score': None, 'max_particles': 500,
            'about': True, 'params': '1 false positives'})
        # A cut-off given in the form is the one of the wizard
        prepared = wizard.prepare(adaptor.toWizard(dict(params, min_score='0.4')))
        self.assertEqual((prepared['inputs']['false_positives'], prepared['inputs']['min_score']),
                         (None, 0.4))
        self.assertTrue(prepared['data']['jobCutoff']['about'])


class TestPyTomCandidates(_Project):

    def _candidates(self, **overrides):
        job = sm.PickingJob(self.project, 'PyTom/job001')
        settings = job.settings(overrides)
        return job, settings, sm.candidates(job, 'TS_01', settings, cache=False)

    def _check(self, cands, settings, reference):
        cutoff = cands.cutoff(settings)
        idx = cands.select(cutoff, settings.max_particles)
        self.assertEqual(len(idx), len(reference))
        self.assertEqual([tuple(p) for p in cands.xyz[idx].tolist()], [p for _, p in reference])
        np.testing.assert_allclose(cands.scores[idx], [s for s, _ in reference], rtol=1e-6)

    def test_peaks(self):
        radius = int((60 / 2) / ANGPIX)
        for fp in (1, 100, 5000):
            job, settings, cands = self._candidates(false_positives=fp)
            cutoff = sm.cutoff_from_false_positives(
                fp, self.data['TS_01'].size * ROTATIONS, SIGMA)
            self.assertAlmostEqual(cands.cutoff(settings), cutoff)
            reference = _pytom_reference(self.data['TS_01'], radius, cutoff)
            self.assertGreater(len(reference), 3)
            self._check(cands, settings, reference)
        # A score instead of the false positives, and the maximum number
        job, settings, cands = self._candidates(min_score=0.4, max_particles=4)
        self.assertEqual(cands.cutoff(settings), 0.4)
        self._check(cands, settings, _pytom_reference(self.data['TS_01'], radius, 0.4)[:4])

    def test_mask_and_diameter(self):
        job, settings, cands = self._candidates(apply_mask=True, false_positives=100)
        cutoff = cands.cutoff(settings)
        reference = _pytom_reference(self.data['TS_01'], 3, cutoff, self.mask)
        self.assertTrue(all(p[0] < 30 for _, p in reference))
        self._check(cands, settings, reference)
        job, settings, cands = self._candidates(diameter=100, false_positives=100)
        self._check(cands, settings, _pytom_reference(self.data['TS_01'], 5, cands.cutoff(settings)))

    def test_cache(self):
        job = sm.PickingJob(self.project, 'PyTom/job001')
        settings = job.settings()
        self.assertIsNone(sm.loaded_candidates(job, 'TS_01', settings))
        first = sm.candidates(job, 'TS_01', settings)
        self.assertTrue(os.path.exists(sm.cache_path(job, 'TS_01', settings)))
        again = sm.loaded_candidates(job, 'TS_01', settings)
        np.testing.assert_array_equal(first.xyz, again.xyz)
        self.assertEqual((first.sigma, first.floor), (again.sigma, again.floor))
        # The cut-off does not change the list, the peaks settings do
        self.assertIsNotNone(sm.loaded_candidates(job, 'TS_01', job.settings({'false_positives': 50})))
        other = job.settings({'diameter': 90})
        self.assertIsNone(sm.loaded_candidates(job, 'TS_01', other))
        # ... and each list is kept (e.g. the diameters tried in the wizard)
        sm.candidates(job, 'TS_01', other)
        self.assertNotEqual(sm.cache_path(job, 'TS_01', other), sm.cache_path(job, 'TS_01', settings))
        self.assertIsNotNone(sm.loaded_candidates(job, 'TS_01', other))
        self.assertIsNotNone(sm.loaded_candidates(job, 'TS_01', settings))

    def test_counts(self):
        job, settings, cands = self._candidates()
        one = sm.tomogram_count(cands, settings)
        self.assertEqual(one['count'], cands.count(cands.cutoff(settings)))
        self.assertFalse(one['below'])
        curve = sm.counts_curve([cands], settings)
        self.assertEqual(curve['particles'], sorted(curve['particles']))
        i = curve['falsePositives'].index(1.0)
        self.assertEqual(curve['particles'][i], one['count'])
        self.assertTrue(all(curve['complete']))
        low = job.settings({'min_score': cands.floor / 2})
        self.assertTrue(sm.tomogram_count(cands, low)['below'])
        # Both ways of giving the cut-off: its score and its false positives
        self.assertAlmostEqual(one['falsePositives'], 1.0, places=2)
        self.assertAlmostEqual(one['maxScore'], float(cands.scores[0]), places=5)
        byScore = sm.tomogram_count(cands, job.settings({'min_score': one['cutoff']}))
        self.assertEqual(byScore['count'], one['count'])
        self.assertAlmostEqual(byScore['falsePositives'], 1.0, places=2)
        # The curve by score: from the floor to the highest peak
        curve = sm.score_curve([cands], settings)
        self.assertAlmostEqual(curve['scores'][0], cands.floor, places=4)
        self.assertAlmostEqual(curve['scores'][-1], one['maxScore'], places=4)
        self.assertEqual(curve['particles'], sorted(curve['particles'], reverse=True))
        self.assertEqual((curve['particles'][0], curve['particles'][-1] <= 1), (len(cands), True))
        self.assertTrue(all(curve['complete']))


class TestPyTmeCandidates(_Project):

    def setUp(self):
        _Project.setUp(self)
        self.job = sm.PickingJob(self.project, 'PyTME/job002')
        self.xyz = self.data['TS_02'].transpose(2, 1, 0)

    def test_pickle(self):
        path = self._p('PyTME/job002/Coordinates/TS_02_match.pickle')
        match = sm.read_pytme_pickle(path)
        np.testing.assert_array_equal(match['scores'], self.xyz)
        self.assertEqual(match['rotations'], ROTATIONS)
        self.assertAlmostEqual(match['variance'], SIGMA ** 2, places=7)
        self.assertEqual(match['args'].template, '/gone/tmp/template_pad.mrc')
        self.assertEqual(sm.pytme_pickle_args(path).target, 'tomo.mrc')
        # A copy that points to another template: the same scores
        copy = self._p('copy.pickle')
        sm.rewrite_pytme_pickle(path, copy, template='/new/template.mrc', template_mask=None)
        again = sm.read_pytme_pickle(copy)
        np.testing.assert_array_equal(again['scores'], self.xyz)
        self.assertEqual((again['args'].template, again['args'].target),
                         ('/new/template.mrc', 'tomo.mrc'))
        self.assertEqual(again['rotations'], ROTATIONS)
        with open(copy, 'rb') as f:  # still what pyTME reads
            self.assertEqual(pickle.load(f).shape, self.xyz.shape)
        # Another protocol stores the arrays another way: said clearly
        self._pickle(copy, self.data['TS_02'], protocol=5)
        with self.assertRaisesRegex(sm.ScoreMapError, 'pickle protocol 5'):
            sm.read_pytme_pickle(copy)

    def test_peaks(self):
        for overrides, distance, boundary in (
                ({}, 3, 3), ({'min_distance': 50}, 5, 3),
                ({'boundary_distance': 60, 'false_positives': 2000}, 3, 6)):
            settings = self.job.settings(overrides)
            cands = sm.candidates(self.job, 'TS_02', settings, cache=False)
            crop = [n - 2 * boundary for n in self.xyz.shape]
            self.assertEqual(cands.searchSpace, crop[0] * crop[1] * crop[2] * ROTATIONS)
            self.assertAlmostEqual(cands.sigma, SIGMA, places=6)
            cutoff = cands.cutoff(settings)
            reference = _pytme_reference(self.xyz, distance, boundary, cutoff)
            self.assertGreater(len(reference), 3)
            idx = cands.select(cutoff, settings.max_particles)
            self.assertEqual([tuple(p) for p in cands.xyz[idx].tolist()],
                             [p for _, p in reference])

    def test_cutoff(self):
        settings = self.job.settings({'false_positives': 0.01, 'min_score': 0.5})
        cands = sm.candidates(self.job, 'TS_02', settings, cache=False)
        # Never less than one false positive; the highest of both cut-offs
        one = sm.cutoff_from_false_positives(1, cands.searchSpace, cands.sigma)
        self.assertEqual(cands.cutoff(self.job.settings({'false_positives': 0.01})), one)
        self.assertEqual(cands.cutoff(settings), max(one, 0.5))
        self.assertEqual(cands.cutoff(self.job.settings({'min_score': 0})), 0.0)

    def test_mask_edges(self):
        # Without a distance to the edges: half of the template box
        RelionStar.write_jobstar('emw-pytme', {
            'pytme_postprocess.particle-diameter': 60, 'pytme_postprocess.num-peaks': 500,
            'pytme_postprocess.n-false-positives': 10, 'pytme.template': 'template.mrc'},
            self._p('PyTME/job002/job.star'))
        job = sm.PickingJob(self.project, 'PyTME/job002')
        self.assertEqual(job.templateBox(), 8)
        settings = job.settings()
        self.assertTrue(settings.mask_edges)
        cands = sm.candidates(job, 'TS_02', settings, cache=False)
        reference = _pytme_reference(self.xyz, 3, 4, cands.cutoff(settings))
        idx = cands.select(cands.cutoff(settings), settings.max_particles)
        self.assertEqual([tuple(p) for p in cands.xyz[idx].tolist()], [p for _, p in reference])

    def test_score_map_mrc(self):
        rel = sm.score_map_mrc(self.job, 'TS_02')
        self.assertTrue(rel.startswith(sm.CACHE_DIR))
        with mrcfile.open(self._p(rel)) as mrc:
            np.testing.assert_allclose(mrc.data, self.data['TS_02'], atol=1e-3)
            self.assertAlmostEqual(float(mrc.voxel_size.x), ANGPIX, places=4)
        self.assertEqual(sm.score_map_mrc(self.job, 'TS_02'), rel)
        pytom = sm.PickingJob(self.project, 'PyTom/job001')
        self.assertEqual(sm.score_map_mrc(pytom, 'TS_01'),
                         'PyTom/job001/Coordinates/TS_01_scores.mrc')


class TestWizard(_Project):

    def _open(self, params):
        adaptor = ExtractCoordinatesAdaptor(self.project)
        wizard = ExtractCoordinatesWizard(self.project)
        return adaptor, wizard, wizard.prepare(adaptor.toWizard(params))

    def test_prepare(self):
        with self.assertRaisesRegex(WizardError, 'input coordinates'):
            self._open({})
        _, _, prepared = self._open({
            'input_coordinates': 'ExtractCoordinates/job003/optimisation_set.star',
            'false_positives': '50', 'particle_diameter': '80'})
        data = prepared['data']
        self.assertEqual((data['program'], data['job'], data['input']),
                         ('pytme', 'PyTME/job002', 'ExtractCoordinates/job003'))
        self.assertEqual(prepared['inputs'],
                         {'false_positives': 50.0, 'min_score': None, 'max_particles': 500,
                          'particle_diameter': 80.0})
        # The cut-off of the job of the input coordinates
        self.assertEqual(data['jobCutoff'], {'false_positives': 50.0, 'min_score': None,
                                             'max_particles': 500})
        self.assertEqual((data['jobDiameter'], data['peaks']['diameter'], data['distanceFixed']),
                         (60.0, 80.0, False))
        # The particles of the input set, not of the picking job
        self.assertEqual([(t['name'], t['picks'], t['scores'], t['analysed'], t['kind'])
                          for t in data['tomograms']],
                         [('TS_01', 3, True, False, 'tomogram'),
                          ('TS_02', 4, True, False, 'tomogram')])

    def test_tomograms(self):
        # Only the tomograms asked for (e.g. those selected in a table)
        params = {'input_coordinates': 'ExtractCoordinates/job003/optimisation_set.star'}
        for names in ('TS_02', ['TS_02'], ' TS_02  other '):
            _, _, prepared = self._open(dict(params, tomo_names=names))
            self.assertEqual([t['name'] for t in prepared['data']['tomograms']], ['TS_02'])
        _, _, prepared = self._open(dict(params, tomo_names=''))
        self.assertEqual(len(prepared['data']['tomograms']), 2)
        with self.assertRaisesRegex(WizardError, 'None of the tomograms'):
            self._open(dict(params, tomo_names='other'))
        # The tomograms of a subset, with the particles it has
        self._job('Subset/job005', 'emw-subset-particles', {
            'input_set': 'ExtractCoordinates/job003/optimisation_set.star'},
            picks=(4,), names=('TS_02',))
        t = Table(['rlnTomoName', 'rlnLCCmax'])
        for score in (0.5, 0.4, 0.3):
            t.addRowValues('TS_02', score)
        with StarFile(self._p('Subset/job005/particles.star'), 'w') as sf:
            sf.writeTable('particles', t)
        _, _, prepared = self._open({
            'input_coordinates': 'Subset/job005/optimisation_set.star'})
        data = prepared['data']
        self.assertEqual((data['job'], data['input']), ('PyTME/job002', 'Subset/job005'))
        self.assertEqual([(t['name'], t['picks']) for t in data['tomograms']], [('TS_02', 3)])
        # The cut-off of the extraction the subset comes from
        self.assertEqual(prepared['inputs']['false_positives'], 50.0)

    def test_no_tomogram_of_the_picking_job(self):
        # A set whose tomograms are not those of the picking job
        self._job('Subset/job007', 'emw-subset-particles', {
            'input_set': 'PyTME/job002/optimisation_set.star'},
            picks=(4,), names=('TS_09',))
        with self.assertRaisesRegex(WizardError, 'None of the tomograms of Subset/job007'):
            self._open({'input_coordinates': 'Subset/job007/optimisation_set.star'})

    def test_preview_with_a_bad_tomogram(self):
        # Whatever fails in a tomogram (e.g. a score map that can not be
        # read) is a warning: the others are counted
        params = {'input_coordinates': 'PyTom/job001/optimisation_set.star'}
        _, wizard, prepared = self._open(params)
        found = sm.candidates

        def _candidates(job, name, settings, **kwargs):
            if name == 'TS_02':
                raise ValueError('Unrecognised machine stamp')
            return found(job, name, settings, **kwargs)

        outputs = {'false_positives': 100, 'min_score': None, 'max_particles': None,
                   'analyse': ['TS_01', 'TS_02']}
        with mock.patch('emwrap.base.score_wizards.candidates', _candidates):
            result = wizard.preview(outputs, prepared)
        self.assertEqual(sorted(result['data']['counts']), ['TS_01'])
        self.assertEqual(result['warnings'], ['TS_02: Unrecognised machine stamp'])

    def test_preview_and_finalize(self):
        params = {'input_coordinates': 'PyTom/job001/optimisation_set.star'}
        adaptor, wizard, prepared = self._open(params)
        outputs = {'false_positives': 100, 'min_score': None, 'max_particles': None}
        data = wizard.preview(outputs, prepared)['data']
        self.assertEqual((data['analysed'], data['total'], data['counts']), (0, 0, {}))
        # One tomogram analysed and shown
        data = wizard.preview(dict(outputs, analyse=['TS_01'], tomogram='TS_01'), prepared)['data']
        radius = int((60 / 2) / ANGPIX)
        cutoff = sm.cutoff_from_false_positives(100, self.data['TS_01'].size * ROTATIONS, SIGMA)
        reference = _pytom_reference(self.data['TS_01'], radius, cutoff)
        self.assertEqual(data['analysed'], 1)
        self.assertEqual(data['counts']['TS_01']['count'], len(reference))
        self.assertEqual(data['total'], len(reference))
        shown = data['shown']
        self.assertEqual((shown['name'], shown['count']), ('TS_01', len(reference)))
        self.assertEqual(list(zip(shown['x'], shown['y'], shown['z']))[:len(reference)],
                         [p for _, p in reference])
        self.assertEqual((data['diameter'], shown['diameter']), (60.0, 60.0))
        # Its cut-off both ways, and the curves of the analysed tomograms
        count = data['counts']['TS_01']
        self.assertAlmostEqual(count['cutoff'], cutoff, places=5)
        self.assertAlmostEqual(count['falsePositives'], 100, delta=1)
        self.assertEqual(len(data['curve']['falsePositives']), len(data['curve']['particles']))
        self.assertEqual(data['scoreCurve']['particles'][0], count['candidates'])
        # The same cut-off as a score
        byScore = wizard.preview({'false_positives': None, 'min_score': count['cutoff'],
                                  'tomogram': 'TS_01'}, prepared)['data']
        self.assertEqual(byScore['counts']['TS_01']['count'], len(reference))

        # Another particle diameter: other peaks, analysed again
        wider = dict(outputs, particle_diameter=100, tomogram='TS_01')
        data = wizard.preview(wider, prepared)['data']
        self.assertEqual((data['analysed'], data['counts'], data['diameter']), (0, {}, 100.0))
        self.assertNotIn('shown', data)
        data = wizard.preview(dict(wider, analyse=['TS_01']), prepared)['data']
        self.assertEqual(data['counts']['TS_01']['count'],
                         len(_pytom_reference(self.data['TS_01'], 5, cutoff)))
        self.assertEqual(data['shown']['diameter'], 100.0)
        # ... and the list of the first diameter is still there
        data = wizard.preview(dict(outputs, tomogram='TS_01'), prepared)['data']
        self.assertEqual(data['counts']['TS_01']['count'], len(reference))
        with self.assertRaisesRegex(WizardError, 'diameter'):
            wizard.preview(dict(outputs, particle_diameter=-5), prepared)

        # It is kept: analysed when the wizard is opened again
        _, _, prepared = self._open(params)
        self.assertEqual([t['analysed'] for t in prepared['data']['tomograms']], [True, False])

        with self.assertRaises(WizardError):
            wizard.preview({'false_positives': -1}, prepared)
        with self.assertRaisesRegex(WizardError, 'false positives or the score'):
            wizard.finalize({'false_positives': None, 'min_score': None}, prepared)
        result = wizard.finalize({'false_positives': 100, 'min_score': None,
                                  'max_particles': 300, 'particle_diameter': 100}, prepared)
        # PyTom's extraction needs a GPU in the node: one is asked
        self.assertEqual(adaptor.fromWizard(result['outputs'], params),
                         {'false_positives': '100', 'min_score': '', 'max_particles': '300',
                          'particle_diameter': '100', 'gpus': '1'})
        self.assertNotIn('gpus', adaptor.fromWizard(result['outputs'], dict(params, gpus='2')))

    def test_pytme_has_no_gpus(self):
        params = {'input_coordinates': 'PyTME/job002/optimisation_set.star'}
        adaptor, wizard, prepared = self._open(params)
        result = wizard.finalize({'false_positives': None, 'min_score': 0}, prepared)
        self.assertEqual(adaptor.fromWizard(result['outputs'], params),
                         {'false_positives': '', 'min_score': '0', 'max_particles': '',
                          'particle_diameter': ''})


class TestExtractArgs(unittest.TestCase):

    def test_pytom(self):
        base = {'n': 500, 'particle-diameter': 120}
        self.assertEqual(PyTom.extractArgs(base), {'-n': 500, '--particle-diameter': 120})
        args = PyTom.extractArgs(dict(base, **{'number-of-false-positives': 10}))
        self.assertEqual(args['--number-of-false-positives'], 10)
        # The cut-off is used instead of the false positives
        args = PyTom.extractArgs(dict(base, **{'number-of-false-positives': 10, 'cut-off': 0.3}))
        self.assertEqual(args['--cut-off'], 0.3)
        self.assertNotIn('--number-of-false-positives', args)
        args = PyTom.extractArgs(dict(base, **{'number-of-false-positives': '', 'cut-off': ''}))
        self.assertEqual(set(args), {'-n', '--particle-diameter'})


if __name__ == '__main__':
    unittest.main()
