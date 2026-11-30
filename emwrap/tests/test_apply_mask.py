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

""" emw-apply-mask (no datasets needed):

    python -m unittest emwrap.tests.test_apply_mask
"""

import os
import tempfile
import unittest

import mrcfile
import numpy as np

from emtools.metadata import StarFile

from emwrap.base.apply_mask import (ApplyMaskPipeline, MASK_COLUMN, NO_MASK,
                                    exclude_masks, index_map, match_masks,
                                    parse_names, selection)

# Tomograms of 20 x 20 x 10 voxels of 10 A (TS pixel 1 A, binning 10)
TOMOGRAMS_STAR = """
data_global

loop_
_rlnTomoName
_rlnTomoTiltSeriesPixelSize
_rlnTomoTomogramBinning
_rlnTomoSizeX
_rlnTomoSizeY
_rlnTomoSizeZ
_rlnTomoReconstructedTomogram
TS_01 1.0 10.0 200 200 100 Input/TS_01.mrc
TS_02 1.0 10.0 200 200 100 Input/TS_02.mrc
TS_011 1.0 10.0 200 200 100 Input/TS_011.mrc
"""

OPTIMISATION_SET = """
data_optimisation_set

loop_
_rlnTomoParticlesFile
_rlnTomoTomogramsFile
Input/particles.star Input/tomograms.star
"""

# (tomo, x, y, z) A from the center: TS_01 left (x < 0) and right (x > 0)
PARTICLES = [('TS_01', -50, 0, 0), ('TS_01', -20, 30, 10), ('TS_01', 50, 0, 0),
             ('TS_02', 0, 0, 0), ('TS_011', 50, 0, 0)]


def _particles(rows):
    cols = ['rlnTomoName'] + [f'rlnCenteredCoordinate{a}Angst' for a in 'XYZ']
    return ('\ndata_particles\n\nloop_\n' + ''.join(f'_{c}\n' for c in cols)
            + '\n'.join(' '.join(map(str, r)) for r in rows) + '\n')


def _mrc(path, data, angpix):
    with mrcfile.new(path, overwrite=True) as mrc:
        mrc.set_data(np.asarray(data))
        mrc.voxel_size = angpix


def _left(dims, value=1.0):
    """ A mask (z y x) of dims (X, Y, Z) with value in the left half (x < N/2). """
    m = np.zeros(dims[::-1], dtype=np.float32)
    m[:, :, :dims[0] // 2] = value
    return m


class TestApplyMaskFunctions(unittest.TestCase):

    def test_match(self):
        files = ['rec_TS_01_mask.mrc', 'rec_TS_01_membrane_mask.mrc',
                 'rec_TS_011_mask.mrc', 'other.mrc']
        matches, ambiguous, unused = match_masks(['TS_01', 'TS_011', 'TS_02'], files)
        self.assertEqual(matches, {'TS_01': 'rec_TS_01_mask.mrc',
                                   'TS_011': 'rec_TS_011_mask.mrc'})
        self.assertEqual(ambiguous, {'TS_01': ['rec_TS_01_membrane_mask.mrc']})
        self.assertEqual(unused, ['other.mrc'])
        # The longest name owns the file (TS_01 and TS_01_b)
        matches, _, _ = match_masks(['TS_01', 'TS_01_b'], ['TS_01_b_mask.mrc'])
        self.assertEqual(matches, {'TS_01_b': 'TS_01_b_mask.mrc'})
        # Pattern
        matches, _, _ = match_masks(['TS_01'], files, 'rec_{tomo}_membrane_mask.mrc')
        self.assertEqual(matches, {'TS_01': 'rec_TS_01_membrane_mask.mrc'})
        with self.assertRaises(Exception):
            match_masks(['TS_01'], files, 'rec_{tomo}_*mask.mrc')

    def test_exclude(self):
        self.assertEqual(parse_names(' TS_01, TS_02,,TS_01\nTS_3 '), ['TS_01', 'TS_02', 'TS_3'])
        self.assertEqual(parse_names(None), [])
        masks = {'TS_01': 'M/rec_TS_01_mask.mrc', 'TS_02': 'M/TS_02.mrc',
                 'TS_011': 'M/TS_011.mrc'}
        # By tomogram name, file name, or file name without its extension
        for names in (['TS_01', 'TS_02'], ['rec_TS_01_mask.mrc', 'TS_02'],
                      ['rec_TS_01_mask', 'TS_02.mrc']):
            kept, excluded, unknown = exclude_masks(masks, names + ['TS_9'])
            self.assertEqual(kept, {'TS_011': 'M/TS_011.mrc'})
            self.assertEqual(excluded, ['TS_01', 'TS_02'])
            self.assertEqual(unknown, ['TS_9'])

    def test_index_map(self):
        # Same pixel size, mask 2 px larger: a centered crop (782 -> 784)
        self.assertEqual(index_map(782, 10, 784, 10)[[0, 781]].tolist(), [1, 782])
        # Mask 2 px smaller: the first and last voxels are not covered
        self.assertEqual(index_map(6, 10, 4, 10).tolist(), [-1, 0, 1, 2, 3, -1])
        # Mask with twice the pixel size: the centers (voxel n / 2) are the
        # same position, as RELION (ties go up; the last voxel, at the edge
        # of the mask box, is not covered)
        self.assertEqual(index_map(8, 5, 4, 10).tolist(), [0, 1, 1, 2, 2, 3, 3, -1])

    def test_selection(self):
        v = np.array([0, 0.4, 0.6, 1, np.nan])
        self.assertEqual(selection(v, 0.5, False).tolist(), [False, False, True, True, True])
        self.assertEqual(selection(v, 0.5, True).tolist(), [True, True, False, False, True])


class TestApplyMaskJob(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cwd = os.getcwd()
        os.chdir(self.tmp.name)
        for d in ('Input', 'Masks', 'Job', 'Job2', 'Job3'):
            os.makedirs(d)
        self._write('Input/tomograms.star', TOMOGRAMS_STAR)
        self._write('Input/optimisation_set.star', OPTIMISATION_SET)
        self._write('Input/particles.star', _particles(PARTICLES))
        for t in ('TS_01', 'TS_02', 'TS_011'):
            _mrc(f'Input/{t}.mrc', np.zeros((10, 20, 20), np.float32), 10)
        # TS_01: 2 px larger in X and Y, left half; TS_011: right half, soft
        _mrc('Masks/rec_TS_01_mask.mrc', _left((22, 22, 10)), 10)
        _mrc('Masks/rec_TS_01_membrane_mask.mrc', np.ones((10, 22, 22), np.float32), 10)
        m = np.zeros((10, 20, 20), np.float32)
        m[:, :, 10:] = 0.7
        _mrc('Masks/rec_TS_011_mask.mrc', m, 10)

    def tearDown(self):
        os.chdir(self.cwd)
        self.tmp.cleanup()

    @staticmethod
    def _write(path, text):
        with open(path, 'w') as f:
            f.write(text)

    def _run(self, inputSet='Input/optimisation_set.star', out='Job', **kwargs):
        args = {'input_set': inputSet, 'mask_source': '0', 'masks_folder': 'Masks'}
        args.update(kwargs)
        job = ApplyMaskPipeline(args, os.path.abspath(out))
        job.prerun()
        return job

    def _particles(self, out='Job'):
        t = StarFile.getTableFromFile('particles', f'{out}/particles.star')
        return [(r.rlnTomoName, r.rlnCenteredCoordinateXAngst) for r in t]

    def _tomos(self, out='Job'):
        t = StarFile.getTableFromFile('global', f'{out}/tomograms.star')
        return {r.rlnTomoName: getattr(r, MASK_COLUMN) for r in t}

    def test_coordinates(self):
        job = self._run()
        # TS_02 has no mask: not masked, kept unchanged (the default)
        self.assertEqual(self._particles(), [('TS_01', -50), ('TS_01', -20),
                                             ('TS_02', 0), ('TS_011', 50)])
        tomos = self._tomos()
        self.assertEqual(sorted(tomos), ['TS_01', 'TS_011', 'TS_02'])
        self.assertEqual(tomos['TS_02'], NO_MASK)
        # The selection mask on the tomogram grid (20 x 20 x 10): the 22 px
        # mask cropped (its left 11 px are the tomogram's left 10)
        with mrcfile.open(tomos['TS_01']) as mrc:
            self.assertEqual(mrc.data.shape, (10, 20, 20))
            self.assertAlmostEqual(float(mrc.voxel_size.x), 10, 3)
            self.assertEqual(mrc.data[:, :, :10].min(), 1)
            self.assertEqual(mrc.data[:, :, 10:].max(), 0)
        s = job.info['summary']
        self.assertEqual((s['particles'], s['selected'], s['without_mask']), (5, 4, 1))
        self.assertEqual(s['masks_ambiguous'], {'TS_01': ['rec_TS_01_membrane_mask.mrc']})
        # Leave them out
        self._run(no_mask='0', out='Job2')
        self.assertEqual(self._particles('Job2'), [('TS_01', -50), ('TS_01', -20),
                                                   ('TS_011', 50)])
        self.assertEqual(sorted(self._tomos('Job2')), ['TS_01', 'TS_011'])

    def test_exclude_masks(self):
        # TS_011 excluded: kept unchanged, as a tomogram without a mask
        job = self._run(exclude_masks='TS_011, nothing')
        self.assertEqual(self._particles(), [('TS_01', -50), ('TS_01', -20),
                                             ('TS_02', 0), ('TS_011', 50)])
        tomos = self._tomos()
        self.assertEqual((tomos['TS_011'], tomos['TS_02']), (NO_MASK, NO_MASK))
        s = job.info['summary']
        self.assertEqual((s['excluded_masks'], s['excluded_unknown'], s['with_mask']),
                         (['TS_011'], ['nothing'], 1))
        # Left out, by mask file name
        self._run(exclude_masks='rec_TS_01_mask.mrc', no_mask='0', out='Job2')
        self.assertEqual(self._particles('Job2'), [('TS_011', 50)])
        # 'Fail' only for the tomograms without a mask, not the excluded ones
        _mrc('Masks/rec_TS_02_mask.mrc', _left((20, 20, 10)), 10)
        self._run(no_mask='2', exclude_masks='TS_02', out='Job3')
        self.assertEqual(sorted(self._tomos('Job3')), ['TS_01', 'TS_011'])

    def test_processes(self):
        # The same output in 2 processes as in one
        self._run(cpus=1)
        self._run(cpus=2, out='Job2')
        self.assertEqual(self._particles('Job2'), self._particles())
        one, two = self._tomos(), self._tomos('Job2')
        self.assertEqual(sorted(one), sorted(two))
        for t in one:
            if one[t] != NO_MASK:
                with mrcfile.open(one[t]) as a, mrcfile.open(two[t]) as b:
                    self.assertTrue((a.data == b.data).all())
        # Errors of the workers stop the job
        with self.assertRaisesRegex(Exception, 'covers'):
            self._run(cpus=2, rescale='Yes', mask_angpix=7.84, out='Job3')

    def test_mask_column(self):
        # Masks of a folder: written even with write_masks No, so the output
        # tomograms have their masks, for tomograms and coordinates inputs
        for i, inputSet in enumerate(('Input/tomograms.star', 'Input/optimisation_set.star')):
            out = f'Job{i}'
            os.makedirs(out, exist_ok=True)
            self._run(inputSet=inputSet, out=out, write_masks='No')
            tomos = self._tomos(out)
            self.assertEqual(tomos['TS_02'], NO_MASK)
            for t in ('TS_01', 'TS_011'):
                self.assertIn(f'{out}/masks/{t}.mrc', tomos[t])
                self.assertTrue(os.path.exists(tomos[t]))
        # Masks of a tomograms set, not written: the column points to them
        os.makedirs('Job2', exist_ok=True)
        self._run(out='Job2', mask_source='1', masks_tomograms='Job0/tomograms.star',
                  masks_folder='', write_masks='No')
        self.assertEqual(self._tomos('Job2'), self._tomos('Job0'))
        self.assertFalse(os.path.exists('Job2/masks'))

    def test_invert_keep(self):
        self._run(invert='Yes')
        self.assertEqual(self._particles(), [('TS_01', 50), ('TS_02', 0)])
        self.assertEqual(self._tomos()['TS_02'], NO_MASK)
        with self.assertRaises(Exception):
            self._run(no_mask='2', out='Job2')

    def test_flip_pattern(self):
        self._run(flip_x='Yes', masks_pattern='rec_{tomo}_mask.mrc')
        self.assertEqual(self._particles(), [('TS_01', 50), ('TS_02', 0)])

    def test_pixel_size(self):
        _mrc('Masks/rec_TS_01_mask.mrc', _left((10, 10, 5)), 20)
        os.remove('Masks/rec_TS_011_mask.mrc')
        with self.assertRaisesRegex(Exception, 'Pixel size mismatch'):
            self._run()
        self._run(rescale='Yes')
        # TS_02 and TS_011 (no mask) unchanged
        self.assertEqual(self._particles(), [('TS_01', -50), ('TS_01', -20),
                                             ('TS_02', 0), ('TS_011', 50)])
        # A wrong header pixel size: the field of view does not match
        _mrc('Masks/rec_TS_01_mask.mrc', _left((22, 22, 10)), 7.84)
        with self.assertRaisesRegex(Exception, 'covers'):
            self._run(rescale='Yes', out='Job2')
        self._run(mask_angpix=10, out='Job2')
        self.assertEqual(self._particles('Job2'), [('TS_01', -50), ('TS_01', -20),
                                                   ('TS_02', 0), ('TS_011', 50)])

    def test_uncovered(self):
        # A mask smaller than the tomogram: nothing is done outside of it
        m = np.zeros((10, 10, 10), np.float32)
        _mrc('Masks/rec_TS_01_mask.mrc', m, 10)
        os.remove('Masks/rec_TS_011_mask.mrc')
        self._run(check_fov='No', no_mask='0')
        # Mask voxels 0..9 are the tomogram voxels 5..14: -50 A and -20 A are
        # outside of the mask (0), 50 A (tomogram voxel 15) is not covered
        self.assertEqual(self._particles(), [('TS_01', 50)])
        with mrcfile.open(self._tomos()['TS_01']) as mrc:
            self.assertEqual(mrc.data[5, 10, :].tolist(),
                             [1] * 5 + [0] * 10 + [1] * 5)

    def test_tomograms_and_chain(self):
        self._run(inputSet='Input/tomograms.star')
        tomos = self._tomos()
        self.assertTrue(os.path.exists(tomos['TS_011']))
        self.assertFalse(os.path.exists('Job/particles.star'))
        # The coordinates with the masks of the tomograms job
        self._run(out='Job2', mask_source='1', masks_tomograms='Job/tomograms.star',
                  masks_folder='')
        self.assertEqual(self._particles('Job2'), [('TS_01', -50), ('TS_01', -20),
                                                   ('TS_02', 0), ('TS_011', 50)])
        # Picks whose tomograms.star has the masks (e.g. emw-pytom on Job's
        # tomograms): the masks of the input set, inverted
        self._write('Input/picked_set.star', OPTIMISATION_SET.replace(
            'Input/tomograms.star', 'Job/tomograms.star'))
        os.makedirs('Job3', exist_ok=True)
        self._run(inputSet='Input/picked_set.star', out='Job3', mask_source='2',
                  masks_folder='', invert='Yes', write_masks='No')
        self.assertEqual(self._particles('Job3'), [('TS_01', 50), ('TS_02', 0)])
        self.assertEqual(self._tomos('Job3')['TS_01'], self._tomos()['TS_01'])
        # Picks with masks, masked again with other masks: the input masks
        # are replaced (TS_01), or removed when excluded (TS_011)
        os.makedirs('Job4')
        job = self._run(inputSet='Input/picked_set.star', out='Job4',
                        exclude_masks='TS_011')
        tomos = self._tomos('Job4')
        self.assertTrue(tomos['TS_01'].startswith(os.path.abspath('Job4')) or
                        tomos['TS_01'].startswith('Job4'))
        self.assertEqual(tomos['TS_011'], NO_MASK)
        s = job.info['summary']
        self.assertEqual((s['input_masks_replaced'], s['input_masks_removed']),
                         (['TS_01'], ['TS_011']))


if __name__ == '__main__':
    unittest.main()
