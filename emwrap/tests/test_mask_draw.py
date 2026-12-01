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

""" emw-mask-draw and its wizard (no datasets needed):

    python -m unittest emwrap.tests.test_mask_draw
"""

import json
import os
import tempfile
import unittest

import mrcfile
import numpy as np

from emtools.metadata import StarFile
from emtools.utils import FolderManager

from emwrap.base.apply_mask import MASK_COLUMN, NO_MASK
from emwrap.base.mask_draw import (MaskDrawPipeline, contour_sdf, draw_mask,
                                   drawing_row, format_contours, parse_contours,
                                   parse_drawing, base_sampler, format_borders,
                                   parse_borders, border_plane)
from emwrap.base.wizards import Wizards, WizardError

# Tomograms of 40 x 40 x 20 voxels of 10 A (TS pixel 1 A, binning 10);
# TS_01 has an input mask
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
_emwTomoMask
TS_01 1.0 10.0 400 400 200 Input/TS_01.mrc Input/TS_01_mask.mrc
TS_02 1.0 10.0 400 400 200 Input/TS_02.mrc None
TS_03 1.0 10.0 400 400 200 Input/TS_03.mrc None
"""
DIMS = [40, 40, 20]
OPTIMISATION_SET = """
data_optimisation_set

loop_
_rlnTomoParticlesFile
_rlnTomoTomogramsFile
Input/particles.star Input/tomograms.star
"""
MASK_DRAW = 'emw-mask-draw'


def _square(x0, y0, x1, y1):
    return [[x0, y0], [x1, y0], [x1, y1], [x0, y1]]


def _mrc(path, data, angpix=10):
    with mrcfile.new(path, overwrite=True) as mrc:
        mrc.set_data(np.asarray(data))
        mrc.voxel_size = angpix


class TestMaskDraw(unittest.TestCase):

    def test_contours_text(self):
        contours = [{'axis': 'z', 'index': 12, 'points': _square(1, 2, 3.25, 4)},
                    {'axis': 'x', 'index': 7, 'points': [[0, 0], [5, 0], [0, 5]]},
                    {'axis': 'z', 'index': 3, 'points': [[0, 0], [5, 0], [0, 5]]}]
        text = format_contours(contours)
        self.assertEqual(text, 'z3: 0,0 5,0 0,5; z12: 1,2 3.2,2 3.2,4 1,4; x7: 0,0 5,0 0,5')
        parsed = parse_contours(text)
        self.assertEqual([(c['axis'], c['index']) for c in parsed], [('z', 3), ('z', 12), ('x', 7)])
        self.assertEqual(parsed[1]['points'][1], [3.2, 2.0])
        # Without the axis: a Z slice
        self.assertEqual(parse_contours('3: 0,0 5,0 0,5')[0]['axis'], 'z')
        self.assertEqual(parse_contours(''), [])
        for bad in ('3 0,0 1,1', '3: 0,0 1', 'a: 0,0 1,1 2,2', 'w3: 0,0 1,1 2,2'):
            with self.assertRaises(ValueError):
                parse_contours(bad)

    def test_parse_drawing(self):
        row = {'tomo': 'TS_01', 'mode': 'draw', 'contours': '5: 10,10 30,10 30,30'}
        d = parse_drawing(row, DIMS)
        self.assertEqual(drawing_row('TS_01', d),
                         {'tomo': 'TS_01', 'mode': 'draw', 'borders': '',
                          'contours': 'z5: 10,10 30,10 30,30'})
        # The flat slab of older forms is ignored
        self.assertEqual(parse_drawing(dict(row, z_min=2, z_max=10), DIMS), d)
        bad = [dict(row, mode='paint'), dict(row, contours=''),
               dict(row, contours='5: 1,1 2,2'), dict(row, contours='25: 1,1 2,2 3,1'),
               dict(row, contours='5: 1,1 2,2 3,1; z5: 1,1 2,2 3,1'),
               dict(row, contours='y40: 1,1 2,2 3,1')]
        for r in bad:
            with self.assertRaises(ValueError, msg=str(r)):
                parse_drawing(r, DIMS)
        # 'keep' and 'none' need no contours
        self.assertEqual(parse_drawing({'tomo': 'TS_01', 'mode': 'keep'}, DIMS)['contours'], [])

    def test_sdf(self):
        xs = ys = np.arange(20) + 0.5
        sdf = contour_sdf(_square(5, 5, 15, 15), xs, ys)
        self.assertAlmostEqual(float(sdf[10, 10]), -4.5)   # (10.5, 10.5)
        self.assertAlmostEqual(float(sdf[10, 1]), 3.5)     # (1.5, 10.5)
        self.assertAlmostEqual(float(sdf[1, 1]), np.hypot(3.5, 3.5), places=5)
        self.assertEqual(int((sdf <= 0).sum()), 100)

    def test_draw_mask(self):
        # A square of 10 at Z 4 and of 30 at Z 14: 20 in the middle (Z 9),
        # the nearest square above and below
        d = parse_drawing({'tomo': 'T', 'contours': [
            {'axis': 'z', 'index': 4, 'points': _square(15, 15, 25, 25)},
            {'axis': 'z', 'index': 14, 'points': _square(5, 5, 35, 35)}]}, DIMS)
        m = draw_mask(d, DIMS)
        self.assertEqual(m.shape, (20, 40, 40))
        self.assertEqual(m.dtype, np.int8)
        self.assertEqual([int(m[z].sum()) for z in (0, 4, 14, 19)], [100, 100, 900, 900])
        # Halfway, a square of 20 with rounded corners (Euclidean distance
        # outside of the small square)
        self.assertAlmostEqual(int(m[9].sum()), 400, delta=15)
        self.assertTrue(m[9][20, 10:30].all() and not m[9][20, :9].any())
        # Cut to flat borders (Z 2-16)
        d['borders'] = parse_borders('low y0: 0,2 40,2; high y0: 0,17 40,17')
        m = draw_mask(d, DIMS)
        self.assertEqual(np.nonzero(m.any(axis=(1, 2)))[0].tolist(), list(range(2, 17)))
        # A chunk of Z slices: the same slices
        np.testing.assert_array_equal(draw_mask(d, DIMS, k0=5, k1=12), m[5:12])

    def test_other_axes(self):
        # A square on Y slice 20 (x 10-30, z 4-16): a box along Y
        d = parse_drawing({'tomo': 'T', 'contours': 'y20: 10,4 30,4 30,16 10,16'}, DIMS)
        m = draw_mask(d, DIMS)
        z, y, x = np.nonzero(m)
        self.assertEqual((z.min(), z.max(), x.min(), x.max(), y.min(), y.max()),
                         (4, 15, 10, 29, 0, 39))
        # On X slice 5 (z 0-10, y 0-20): a box along X
        d = parse_drawing({'tomo': 'T', 'contours': 'x5: 0,0 10,0 10,20 0,20'}, DIMS)
        z, y, x = np.nonzero(draw_mask(d, DIMS))
        self.assertEqual((z.max(), y.max(), x.min(), x.max()), (9, 19, 0, 39))
        # Both: where both are
        d = parse_drawing({'tomo': 'T', 'contours': 'y20: 10,4 30,4 30,16 10,16; '
                                                    'x5: 0,0 10,0 10,20 0,20'}, DIMS)
        z, y, x = np.nonzero(draw_mask(d, DIMS))
        self.assertEqual((z.min(), z.max(), y.max(), x.min(), x.max()), (4, 9, 19, 10, 29))

    def test_borders(self):
        text = 'low y20: 0,4 40,4; high x10: 16,0 16,40'
        borders = parse_borders(text)
        self.assertEqual(format_borders(borders), text)
        for bad in ('low y20: 0,4', 'mid y20: 0,4 40,4', 'low z3: 0,4 40,4', 'low y20 0,4 40,4'):
            with self.assertRaises(ValueError, msg=bad):
                parse_borders(bad)
        # A line on a Y slice: the plane does not tilt along Y
        np.testing.assert_allclose(border_plane([borders[0]]), (4.0, 0.0, 0.0), atol=1e-9)
        # X sections are z, y: z 3.1 all along Y at x 5.5, as the Y line there
        a, gx, gy = border_plane(parse_borders('low y5: 0,2 40,10; low x5: 3.1,0 3.1,40'))
        self.assertAlmostEqual(gx, 0.2, places=5)
        self.assertAlmostEqual(gy, 0.0, places=5)
        # The mask between them: flat, Z 4-15
        square = '10: 0,0 40,0 40,40 0,40'
        d = parse_drawing({'tomo': 'T', 'contours': square, 'borders': text}, DIMS)
        m = draw_mask(d, DIMS)
        self.assertEqual(np.nonzero(m.any(axis=(1, 2)))[0].tolist(), list(range(4, 16)))
        self.assertEqual(drawing_row('T', d)['borders'], text)
        # Tilted along X (z 2 at x 0, 12 at x 40), only the low one: above it
        d = parse_drawing({'tomo': 'T', 'contours': square, 'borders': 'low y5: 0,2 40,12'}, DIMS)
        m = draw_mask(d, DIMS)
        self.assertTrue(m[19].all())
        self.assertEqual(int(m[5, 0, :].argmax()), 0)       # z 5.5 above 2.1 at x 0.5
        self.assertFalse(m[5, :, 20:].any())                # below the line at x > 14
        # The two drawn the other way: the same
        d2 = parse_drawing({'tomo': 'T', 'contours': square,
                            'borders': 'low y0: 0,16 40,16; high y0: 0,4 40,4'}, DIMS)
        self.assertEqual(np.nonzero(draw_mask(d2, DIMS).any(axis=(1, 2)))[0].tolist(),
                         list(range(4, 16)))
        with self.assertRaises(ValueError):  # Outside / too short
            parse_drawing({'tomo': 'T', 'contours': square, 'borders': 'low y50: 0,4 40,4'}, DIMS)
        with self.assertRaises(ValueError):
            parse_drawing({'tomo': 'T', 'contours': square, 'borders': 'low y5: 3,4 3.2,4'}, DIMS)

    def test_modes(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = np.zeros(DIMS[::-1], np.int8)
            base[:, :, :20] = 1   # Left half
            path = os.path.join(tmp, 'mask.mrc')
            _mrc(path, base)
            sampler = base_sampler(path, DIMS, 10)
            square = [{'axis': 'z', 'index': 10, 'points': _square(10, 10, 30, 30)}]
            count = {}
            for mode in ('draw', 'add', 'subtract', 'keep', 'none'):
                d = parse_drawing({'tomo': 'T', 'mode': mode,
                                   'contours': square if mode != 'keep' else ''}, DIMS)
                count[mode] = int(draw_mask(d, DIMS, sampler if mode in ('add', 'subtract', 'keep')
                                            else None)[10].sum())
            self.assertEqual(count, {'draw': 400, 'add': 800 + 200, 'subtract': 800 - 200,
                                     'keep': 800, 'none': 0})
            with self.assertRaises(ValueError):
                draw_mask(parse_drawing({'tomo': 'T', 'mode': 'keep'}, DIMS), DIMS)
            # A mask on another grid (20 A, half the voxels): resampled
            _mrc(path, base[::2, ::2, ::2], angpix=20)
            d = parse_drawing({'tomo': 'T', 'mode': 'keep'}, DIMS)
            m = draw_mask(d, DIMS, base_sampler(path, DIMS, 10))
            # (the last voxels, centered as RELION, are outside of the mask box)
            self.assertTrue(m[:19, :19, :19].all() and not m[:, :, 21:].any())


class TestMaskDrawJob(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cwd = os.getcwd()
        os.chdir(self.tmp.name)
        self.project = FolderManager(self.tmp.name)
        for d in ('Input', 'Job', 'Job2'):
            os.makedirs(d)
        with open('Input/tomograms.star', 'w') as f:
            f.write(TOMOGRAMS_STAR)
        for t in ('TS_01', 'TS_02', 'TS_03'):
            _mrc(f'Input/{t}.mrc', np.zeros(DIMS[::-1], np.float32))
        base = np.zeros(DIMS[::-1], np.int8)
        base[:, :, :20] = 1
        _mrc('Input/TS_01_mask.mrc', base)
        with open('Input/confidence.json', 'w') as f:
            json.dump([{'tomo': 'TS_02', 'flag': True, 'fraction': 0.1}], f)

    def tearDown(self):
        os.chdir(self.cwd)
        self.tmp.cleanup()

    def _run(self, drawings, out='Job', **kwargs):
        args = {'input_tomograms': 'Input/tomograms.star',
                'drawings': json.dumps(drawings)}
        args.update(kwargs)
        job = MaskDrawPipeline(args, os.path.abspath(out))
        job.prerun()
        t = StarFile.getTableFromFile('global', f'{out}/tomograms.star')
        return {r.rlnTomoName: getattr(r, MASK_COLUMN) for r in t}

    def test_job(self):
        drawings = [
            {'tomo': 'TS_01', 'mode': 'subtract', 'borders': '',
             'contours': '10: 0,0 10,0 10,40 0,40'},
            {'tomo': 'TS_02', 'mode': 'draw', 'borders': 'low y20: 0,5 40,5; high y20: 0,15 40,15',
             'contours': '10: 10,10 30,10 30,30 10,30'}]
        masks = self._run(drawings)
        self.assertEqual(masks['TS_01'], 'Job/masks/TS_01.mrc')
        self.assertEqual(masks['TS_02'], 'Job/masks/TS_02.mrc')
        self.assertEqual(masks['TS_03'], NO_MASK)
        with mrcfile.open('Job/masks/TS_01.mrc') as mrc:
            self.assertEqual(mrc.data.dtype, np.int8)
            self.assertEqual(int(mrc.data[0].sum()), 400)   # x 10-19 of the left half
            self.assertAlmostEqual(float(mrc.voxel_size.x), 10)
        with mrcfile.open('Job/masks/TS_02.mrc') as mrc:
            self.assertEqual(int(mrc.data.sum()), 400 * 10)
        with open('Job/info.json') as f:
            info = json.load(f)['summary']
        self.assertEqual(info['drawn'], 2)
        self.assertEqual(info['input_masks_replaced'], ['TS_01'])
        # The same drawings again: the same masks
        # Again in 3 processes (chunks of Z slices): the same masks
        self._run(drawings, out='Job2', cpus=3)
        for t in ('TS_01', 'TS_02'):
            with mrcfile.open(f'Job/masks/{t}.mrc') as a, mrcfile.open(f'Job2/masks/{t}.mrc') as b:
                np.testing.assert_array_equal(a.data, b.data)

    def test_job_options(self):
        # Only the drawn tomograms; 'none' leaves the input mask out
        masks = self._run([{'tomo': 'TS_02', 'mode': 'draw',
                            'contours': '3: 1,1 9,1 9,9'}], keep_others='No')
        self.assertEqual(masks['TS_01'], NO_MASK)
        masks = self._run([{'tomo': 'TS_01', 'mode': 'none'}])
        self.assertEqual(masks['TS_01'], NO_MASK)
        for bad in ([{'tomo': 'TS_09', 'mode': 'none'}],
                    [{'tomo': 'TS_02', 'mode': 'add', 'contours': '3: 1,1 9,1 9,9'}],
                    [{'tomo': 'TS_02', 'mode': 'none'}, {'tomo': 'TS_02', 'mode': 'none'}]):
            with self.assertRaises(Exception, msg=str(bad)):
                self._run(bad)

    def test_wizard(self):
        params = {'input_tomograms': 'Input/tomograms.star', 'drawings': json.dumps([
            {'tomo': 'TS_01', 'mode': 'keep', 'borders': 'low y20: 0,2 40,2', 'contours': ''},
            {'tomo': 'TS_09', 'mode': 'none'}])}
        result = Wizards.open(self.project, MASK_DRAW, 'mask_draw', params)
        self.assertEqual(result['ui'], 'MaskDrawWizard')
        tomos = result['data']['tomograms']
        self.assertEqual([t['name'] for t in tomos], ['TS_01', 'TS_02', 'TS_03'])
        self.assertEqual(tomos[0]['mask'], 'Input/TS_01_mask.mrc')
        self.assertEqual(tomos[0]['dimensions'], DIMS)
        self.assertEqual((tomos[1]['flag'], tomos[0]['flag']), (True, None))
        self.assertEqual(result['inputs']['drawings']['TS_01']['borders'][0]['side'], 'low')
        self.assertTrue(any('TS_09' in w for w in result['warnings']))

        drawing = {'mode': 'draw', 'borders': [],
                   'contours': [{'axis': 'z', 'index': 10, 'points': _square(10, 10, 30, 30)}]}
        with self.assertRaises(WizardError):  # No input mask to add to
            Wizards.apply(self.project, MASK_DRAW, 'mask_draw', params,
                          {'drawings': {'TS_02': dict(drawing, mode='add')}})

        # OK: the rows of the drawn ones, in the order of the set
        outputs = {'drawings': {'TS_02': drawing, 'TS_03': {'mode': 'keep'},
                                'TS_01': {'mode': 'keep', 'borders': parse_borders('high y5: 0,15 40,15')}}}
        rows = Wizards.apply(self.project, MASK_DRAW, 'mask_draw', params, outputs)['params']['drawings']
        self.assertEqual([r['tomo'] for r in rows], ['TS_01', 'TS_02'])
        self.assertEqual(rows[1]['contours'], 'z10: 10,10 30,10 30,30 10,30')
        with self.assertRaises(WizardError):
            Wizards.apply(self.project, MASK_DRAW, 'mask_draw', params,
                          {'drawings': {'TS_02': dict(drawing, contours=[])}})
        # The rows run as the job
        masks = self._run(rows)
        self.assertEqual(masks['TS_02'], 'Job/masks/TS_02.mrc')

    def test_coordinates_input(self):
        # Coordinates picked in the tomograms: the masks are of their
        # tomograms (TS_01 starts from its input mask), and the wizard
        # gives the coordinates set with each tomogram
        with open('Input/optimisation_set.star', 'w') as f:
            f.write(OPTIMISATION_SET)
        drawing = {'tomo': 'TS_02', 'mode': 'draw', 'borders': '',
                   'contours': 'z10: 10,10 30,10 30,30 10,30'}
        masks = self._run([drawing], input_tomograms='Input/optimisation_set.star')
        self.assertEqual(masks, {'TS_01': 'Input/TS_01_mask.mrc',
                                 'TS_02': 'Job/masks/TS_02.mrc', 'TS_03': NO_MASK})
        self.assertFalse(os.path.exists('Job/particles.star'))
        params = {'input_tomograms': 'Input/optimisation_set.star', 'drawings': '[]'}
        tomos = Wizards.open(self.project, MASK_DRAW, 'mask_draw', params)['data']['tomograms']
        self.assertEqual([t['name'] for t in tomos], ['TS_01', 'TS_02', 'TS_03'])
        self.assertEqual({t['coordinates'] for t in tomos}, {'Input/optimisation_set.star'})
        self.assertEqual(tomos[0]['mask'], 'Input/TS_01_mask.mrc')
        # Tomograms: no coordinates
        params['input_tomograms'] = 'Input/tomograms.star'
        tomos = Wizards.open(self.project, MASK_DRAW, 'mask_draw', params)['data']['tomograms']
        self.assertEqual({t['coordinates'] for t in tomos}, {None})


if __name__ == '__main__':
    unittest.main()
