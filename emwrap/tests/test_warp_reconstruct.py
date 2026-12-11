"""
Warp Reconstruction only (emwrap.warp.warp_reconstruct): choosing the
source of an M population that holds the input tilt series, the Warp job of
the input tomograms and their pixel size.

    python -m unittest emwrap.tests.test_warp_reconstruct

Author: Daniel Marchan Torres
"""

import os
import tempfile
import unittest

from collections import namedtuple

from emwrap.warp.m_species import (population_sources, source_tomo_names,
                                   choose_source, sources_with)
from emwrap.warp.warp_reconstruct import input_warp_folder, input_pixel_size


class TestChooseSource(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='emwrap_reconstruct_')
        m = os.path.join(self.tmp.name, 'm')
        self.population = os.path.join(m, 'Ribo.population')
        layout = {'A': ['ts1', 'ts2', 'ts3'], 'B': ['ts4', 'ts5']}
        for name, tomos in layout.items():
            tm = os.path.join(m, 'sources', name, 'warp_tomostar')
            os.makedirs(tm)
            for t in tomos:
                open(os.path.join(tm, t + '.tomostar'), 'w').close()
            open(os.path.join(tm, 'notes.txt'), 'w').close()
        # A folder without tomostar files is not a source
        os.makedirs(os.path.join(m, 'sources', 'empty'))
        open(self.population, 'w').close()

    def tearDown(self):
        self.tmp.cleanup()

    def test_sources(self):
        sources = population_sources(self.population)
        self.assertEqual(sorted(sources), ['A', 'B'])
        self.assertEqual(source_tomo_names(sources['A']), {'ts1', 'ts2', 'ts3'})

    def test_source_with_most_input_tilt_series(self):
        sources = population_sources(self.population)
        name, folder, found = choose_source(sources, ['ts4', 'ts5', 'ts1'])
        self.assertEqual(name, 'B')
        self.assertEqual(folder, sources['B'])
        self.assertEqual(found, {'ts4', 'ts5'})
        self.assertEqual(sources_with(sources, ['ts4', 'ts5', 'ts1', 'x']),
                         {'A': 1, 'B': 2})

    def test_named_source(self):
        sources = population_sources(self.population)
        name, _, found = choose_source(sources, ['ts4', 'ts5', 'ts1'], 'A')
        self.assertEqual((name, found), ('A', {'ts1'}))

    def test_errors(self):
        sources = population_sources(self.population)
        with self.assertRaises(Exception):
            choose_source(sources, ['ts1'], 'C')       # unknown source
        with self.assertRaises(Exception):
            choose_source(sources, ['other'])          # no input tilt series in any source
        with self.assertRaises(Exception):
            choose_source({}, ['ts1'])                 # population without sources


class TestInputTomograms(unittest.TestCase):
    def test_warp_folder(self):
        tm = 'WarpCtfRec/job041/warp_tomostar/'
        self.assertEqual(input_warp_folder([tm + 'ts1.tomostar', tm + 'ts2.tomostar']),
                         'WarpCtfRec/job041')
        with self.assertRaises(Exception):
            input_warp_folder([None, ''])       # not a Warp tomograms.star
        with self.assertRaises(Exception) as ctx:  # tomograms of two jobs
            input_warp_folder([tm + 'ts1.tomostar',
                               'WarpCtfRec/job042/warp_tomostar/ts9.tomostar'])
        self.assertIn('WarpCtfRec/job042 (1)', str(ctx.exception))

    def test_pixel_size(self):
        Row = namedtuple('Row', ['rlnTomoTomogramBinning', 'rlnTomoTiltSeriesPixelSize'])
        self.assertEqual(input_pixel_size([Row(12.003, 1.273)]), 15.28)
        self.assertEqual(input_pixel_size([Row('6.0', '1.273')]), 7.638)
        # The header of the tomogram first (the binning is rounded)
        import numpy as np
        import mrcfile
        with tempfile.TemporaryDirectory() as tmp:
            with mrcfile.new(os.path.join(tmp, 'tomo.mrc')) as mrc:
                mrc.set_data(np.zeros((2, 2, 2), dtype=np.float32))
                mrc.voxel_size = 7.64
            Tomo = namedtuple('Tomo', Row._fields + ('rlnTomoReconstructedTomogram',))
            rows = [Tomo(6.002, 1.273, 'tomo.mrc')]
            self.assertEqual(input_pixel_size(
                rows, join=lambda p: os.path.join(tmp, p)), 7.64)
            # ... and the binning if the tomogram is not there
            self.assertEqual(input_pixel_size(rows), 7.641)
        Ts = namedtuple('Ts', ['rlnTomoTiltSeriesPixelSize'])
        self.assertIsNone(input_pixel_size([Ts(1.273)]))
        self.assertIsNone(input_pixel_size([]))


if __name__ == '__main__':
    unittest.main()
