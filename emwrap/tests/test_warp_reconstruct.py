"""
Warp Reconstruction (emwrap.warp.warp_reconstruct): where the CTF comes
from (estimated or taken from the input), the source of an M population that
holds the input tilt series, the Warp job of the input tomograms and their
pixel size.

    python -m unittest emwrap.tests.test_warp_reconstruct

Author: Daniel Marchan Torres
"""

import os
import tempfile
import unittest

from collections import namedtuple

from emwrap.warp.m_species import (population_sources, source_tomo_names,
                                   choose_source, sources_with)
from emwrap.warp.warp_reconstruct import (WarpReconstruct, input_warp_folder,
                                     input_pixel_size)


class TestChooseSource(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='emwrap_ctfrec_')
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


class TestCtfOrigin(unittest.TestCase):
    """ The CTF is estimated or taken from the input (tomograms or M). """

    def _job(self, **args):
        job = WarpReconstruct.__new__(WarpReconstruct)
        job._args = args
        job.logs = []
        job.log = job.logs.append
        job.projectFile = lambda p: p
        return job

    def test_estimate_by_default(self):
        # Jobs saved before the choice existed and the on-the-fly steps
        self.assertTrue(self._job()._estimateCtf())
        self.assertTrue(self._job(ctf_origin='')._estimateCtf())
        self.assertTrue(self._job(ctf_origin='0')._estimateCtf())
        self.assertFalse(self._job(ctf_origin='1')._estimateCtf())
        self.assertFalse(self._job(ctf_origin=1)._estimateCtf())

    def test_population_needs_the_ctf_of_m(self):
        pop = 'WarpMCore/job042/m/Ribo.population'
        self._job(ctf_origin='0')._checkCtfOrigin()
        self._job(ctf_origin='1')._checkCtfOrigin()
        self._job(ctf_origin='1', input_population=pop)._checkCtfOrigin()
        for origin in ('0', ''):
            with self.assertRaises(Exception) as ctx:
                self._job(ctf_origin=origin,
                          input_population=pop)._checkCtfOrigin()
            self.assertIn('From the input', str(ctx.exception))

    def test_output_tilt_series(self):
        """ Only with a population are input tilt series left out. """
        job = self._job(ctf_origin='1')
        self.assertTrue(job._isOutputTs({'rlnTomoName': 'ts1'}))
        self.assertEqual(job._refinedTiltSeries(), {})
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(os.path.join(tmp, 'warp_tomostar'))
            open(os.path.join(tmp, 'warp_tomostar', 'ts1.tomostar'), 'w').close()
            job = self._job(ctf_origin='1', input_population='m/Ribo.population')
            job.join = lambda *p: os.path.join(tmp, *p)
            self.assertTrue(job._isOutputTs({'rlnTomoName': 'ts1'}))
            self.assertFalse(job._isOutputTs({'rlnTomoName': 'ts2'}))

    def test_ctf_from_tilt_series_without_tomograms(self):
        """ Aligned tilt series have no Warp job with their CTF. """
        Ts = namedtuple('Ts', ['rlnTomoName', 'rlnTomoTiltSeriesPixelSize'])
        with self.assertRaises(Exception) as ctx:
            self._job(ctf_origin='1')._inputWarpFolder([Ts('ts1', 1.273)])
        self.assertIn('estimate the CTF', str(ctx.exception))
        Tomo = namedtuple('Tomo', Ts._fields + ('wrpTomostar',))
        folder, names = self._job(ctf_origin='1')._inputWarpFolder(
            [Tomo('ts1', 1.273, 'WarpCtfRec/job041/warp_tomostar/ts1.tomostar')])
        self.assertEqual((folder, names), ('WarpCtfRec/job041', ['ts1']))

    def test_pixel_size_of_the_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            def star(name, columns, row):
                fn = os.path.join(tmp, name)
                with open(fn, 'w') as f:
                    f.write('\ndata_global\n\nloop_\n'
                            + ''.join(f'_{c} #{i + 1}\n'
                                      for i, c in enumerate(columns))
                            + ' '.join(row) + '\n')
                return fn
            tomograms = star('tomograms.star',
                             ['rlnTomoName', 'rlnTomoTiltSeriesPixelSize',
                              'rlnTomoTomogramBinning'], ['ts1', '1.273', '6.0'])
            tiltSeries = star('aligned_tilt_series.star',
                              ['rlnTomoName', 'rlnTomoTiltSeriesPixelSize'],
                              ['ts1', '1.273'])
            # Given: kept
            job = self._job(input_tiltseries=tiltSeries,
                            **{'ts_reconstruct.angpix': '10'})
            job._setPixelSize()
            self.assertEqual(job._args['ts_reconstruct.angpix'], '10')
            # Empty: the one of the input tomograms, also to estimate the CTF
            for origin in ('0', '1'):
                job = self._job(input_tiltseries=tomograms, ctf_origin=origin)
                job._setPixelSize()
                self.assertEqual(job._args['ts_reconstruct.angpix'], 7.638)
            # Tilt series have none
            with self.assertRaises(Exception) as ctx:
                self._job(input_tiltseries=tiltSeries)._setPixelSize()
            self.assertIn('voxel size', str(ctx.exception))


if __name__ == '__main__':
    unittest.main()
