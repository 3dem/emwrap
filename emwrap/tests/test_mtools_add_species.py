"""
Adding a species to an existing population with emw-warp-mtools_create
('input_population'): which particles are used, and the checks done before
MTools create_species runs.

    python -m unittest emwrap.tests.test_mtools_add_species

Author: Daniel Marchan Torres
"""

import os
import shutil
import tempfile
import unittest

from emtools.metadata import Table, WarpPopulation

from emwrap.warp.warp_mtools_create import WarpMtoolsCreate


POPULATION = '''<?xml version="1.0" encoding="utf-8"?>
<Population>
\t<Param Name="Name" Value="Chlamy" />
\t<Species>
\t\t<Species GUID="edfb7256-6c11-413d-a167-f08a8b51bea0" Path="species/Ribo_edfb7256/Ribo.species" />
\t</Species>
\t<Sources>
%s
\t</Sources>
\t<LastRefinementOptions>
\t\t<Param Name="NIterations" Value="3" />
\t\t<Param Name="DoParticlePoses" Value="True" />
\t</LastRefinementOptions>
</Population>
'''

SOURCE = '''﻿<?xml version="1.0" encoding="utf-8"?>
<DataSource>
\t<Param Name="Name" Value="%s" />
\t<UsedSpecies />
\t<Files>
%s
\t</Files>
</DataSource>
'''


class TestMtoolsAddSpecies(unittest.TestCase):

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='emwrap_add_species_')
        self.m = os.path.join(self.root, 'm')
        os.makedirs(os.path.join(self.m, 'species', 'Ribo_edfb7256'))
        with open(os.path.join(self.m, 'species', 'Ribo_edfb7256',
                               'Ribo.species'), 'w') as f:
            f.write('species')

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def _job(self, **args):
        job = WarpMtoolsCreate.__new__(WarpMtoolsCreate)
        job._args = args
        return job

    def _population(self, sources):
        """ Write a population whose sources are {name: [tilt series]}. """
        entries = []
        for i, (name, files) in enumerate(sources.items()):
            folder = os.path.join(self.m, 'sources', name, 'warp_tiltseries')
            os.makedirs(folder)
            rows = '\n'.join(f'\t\t<File Hash="h{i}{j}" Name="{fn}" />'
                             for j, fn in enumerate(files))
            with open(os.path.join(folder, f'{name}.source'), 'w',
                      encoding='utf-8') as f:
                f.write(SOURCE % (name, rows))
            entries.append(f'\t\t<Source GUID="37f17b76-752a-40f8-89c0-'
                           f'a7f5bda76ff{i}" Path="sources/{name}/'
                           f'warp_tiltseries/{name}.source" />')
        pop_file = os.path.join(self.m, 'Chlamy.population')
        with open(pop_file, 'w') as f:
            f.write(POPULATION % '\n'.join(entries))
        return WarpPopulation(pop_file)

    def test_input_population(self):
        self.assertIsNone(self._job()._inputPopulation())
        self.assertIsNone(self._job(input_population='  ')._inputPopulation())
        job = self._job(input_population='WarpMCore/job729/m/Ribo.population',
                        **{'create_population.name': 'Other',
                           'create_species.name': 'Nucleosome'})
        self.assertEqual(job._inputPopulation(),
                         ('WarpMCore/job729', 'Ribo.population'))
        # The population keeps its name, and the first species its particles
        self.assertEqual(job._populationName(), 'Ribo')
        self.assertEqual(job._warpParticlesStarPath(),
                         'm/warp_particles_Nucleosome.star')
        for bad in ('WarpMCore/job729', 'WarpMCore/job729/Ribo.population',
                    'WarpMCore/job729/m/Ribo.species'):
            with self.assertRaises(Exception):
                self._job(input_population=bad)._inputPopulation()

    def test_new_population_unchanged(self):
        job = self._job(**{'create_population.name': 'Ribo',
                           'create_species.name': 'Ribo'})
        self.assertEqual(job._populationName(), 'Ribo')
        self.assertEqual(job._warpParticlesStarPath(), 'm/warp_particles.star')
        with self.assertRaises(Exception):
            job._get_sources()
        self.assertEqual(job._get_sources(required=False), [])

    def test_population_tilt_series(self):
        pop = self._population({'BrnoA': ['TS_1.tomostar', 'TS_2.tomostar'],
                                'NNP': ['TS_3.tomostar']})
        ts = WarpMtoolsCreate._populationTiltSeries(pop)
        self.assertEqual(ts, {'TS_1.tomostar': ['BrnoA'],
                              'TS_2.tomostar': ['BrnoA'],
                              'TS_3.tomostar': ['NNP']})
        WarpMtoolsCreate._checkAmbiguousTiltSeries(ts, set(ts))

    def test_tilt_series_in_two_sources(self):
        pop = self._population({'Ribo': ['TS_1.tomostar', 'TS_2.tomostar'],
                                'Nuc': ['TS_2.tomostar', 'TS_3.tomostar']})
        ts = WarpMtoolsCreate._populationTiltSeries(pop)
        self.assertEqual(ts['TS_2.tomostar'], ['Ribo', 'Nuc'])
        # Only a problem when the new species has particles in it
        WarpMtoolsCreate._checkAmbiguousTiltSeries(
            ts, {'TS_1.tomostar', 'TS_3.tomostar'})
        with self.assertRaises(Exception) as ctx:
            WarpMtoolsCreate._checkAmbiguousTiltSeries(
                ts, {'TS_1.tomostar', 'TS_2.tomostar'})
        self.assertIn('TS_2.tomostar', str(ctx.exception))

    def test_species_pixel_size(self):
        sizes = {'Ribo': 1.273}
        # Same pixel size, and a species is not compared with itself
        WarpMtoolsCreate._checkSpeciesPixelSize(sizes, 'Nucleosome', 1.273)
        WarpMtoolsCreate._checkSpeciesPixelSize(sizes, 'Nucleosome', 1.2734)
        WarpMtoolsCreate._checkSpeciesPixelSize(
            {'Ribo': 1.273, 'Nucleosome': 1.273}, 'Nucleosome', 1.273)
        with self.assertRaises(Exception) as ctx:
            WarpMtoolsCreate._checkSpeciesPixelSize(sizes, 'Nucleosome', 1.91)
        self.assertIn('1.273', str(ctx.exception))

    def test_filter_particles(self):
        particles = Table(['rlnTomoName', 'rlnCoordinateX'])
        for name, x in (('TS_1.tomostar', 1.0), ('TS_9.tomostar', 2.0),
                        ('TS_2.tomostar', 3.0), ('TS_9.tomostar', 4.0),
                        ('TS_8.tomostar', 5.0)):
            particles.addRowValues(name, x)
        out, missing = WarpMtoolsCreate._filterParticlesBySources(
            particles, {'TS_1.tomostar', 'TS_2.tomostar', 'TS_3.tomostar'})
        self.assertEqual([r.rlnCoordinateX for r in out], [1.0, 3.0])
        self.assertEqual(dict(missing), {'TS_9.tomostar': 2, 'TS_8.tomostar': 1})
        # Order and columns are kept
        self.assertEqual(out.getColumnNames(), particles.getColumnNames())

    def test_filter_all_kept(self):
        particles = Table(['rlnTomoName', 'rlnCoordinateX'])
        particles.addRowValues('TS_1.tomostar', 1.0)
        out, missing = WarpMtoolsCreate._filterParticlesBySources(
            particles, {'TS_1.tomostar'})
        self.assertEqual(out.size(), 1)
        self.assertFalse(missing)


if __name__ == '__main__':
    unittest.main()
