"""
Particles of an M species (emwrap.warp.m_species): reading the particles
file, choosing the species of a population and selecting a subset by
position, as used by Warp Export Particles ('M population', one run per
source of the population) and by emw-warp-mtools_subset.

    python -m unittest emwrap.tests.test_m_species

Author: Daniel Marchan Torres
"""

import os
import tempfile
import unittest

from emtools.metadata import StarFile

from emwrap.warp import m_species


POPULATION = '''<?xml version="1.0" encoding="utf-8"?>
<Population>
\t<Param Name="Name" Value="Test" />
\t<Species>
\t\t<Species GUID="aaaa1111-0000-0000-0000-000000000000" Path="species/Ribo_aaaa1111/Ribo.species" />
\t\t<Species GUID="bbbb2222-0000-0000-0000-000000000000" Path="species/Nuc_bbbb2222/Nuc.species" />
\t</Species>
\t<Sources>
\t\t<Source GUID="cccc3333-0000-0000-0000-000000000000" Path="sources/A/warp_tiltseries/A.source" />
\t</Sources>
\t<LastRefinementOptions>
\t\t<Param Name="NIterations" Value="3" />
\t\t<Param Name="DoParticlePoses" Value="True" />
\t</LastRefinementOptions>
</Population>
'''

HEADER = '''
data_

loop_
_wrpCoordinateX1 #1
_wrpCoordinateY1 #2
_wrpCoordinateZ1 #3
_wrpAngleRot1 #4
_wrpAngleTilt1 #5
_wrpAnglePsi1 #6
_wrpRandomSubset #7
_wrpSourceName #8
_wrpSourceHash #9
'''

ROWS = [
    '  100.0  200.0  300.0   10.0  20.0  30.0  1   ts1.tomostar  HASH1\n',
    '  500.0  600.0  700.0   11.0  21.0  31.0  2   ts1.tomostar  HASH1\n',
    '  100.0  200.0  300.0   12.0  22.0  32.0  1   ts2.tomostar  HASH2\n',
    '  900.0  900.0  900.0   13.0  23.0  33.0  2   ts2.tomostar  HASH2\n',
]

TWO_SAMPLES = '''
data_

loop_
_wrpCoordinateX1 #1
_wrpCoordinateY1 #2
_wrpCoordinateZ1 #3
_wrpCoordinateX2 #4
_wrpCoordinateY2 #5
_wrpCoordinateZ2 #6
_wrpAngleRot1 #7
_wrpAngleTilt1 #8
_wrpAnglePsi1 #9
_wrpAngleRot2 #10
_wrpAngleTilt2 #11
_wrpAnglePsi2 #12
_wrpRandomSubset #13
_wrpSourceName #14
_wrpSourceHash #15
  100.0 200.0 300.0  104.0 202.0 300.0  10 20 30  11 21 31  1  ts1.tomostar  HASH1
'''


class TestMSpecies(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.m = os.path.join(self.tmp.name, 'm')
        for name in ('Ribo_aaaa1111', 'Nuc_bbbb2222'):
            os.makedirs(os.path.join(self.m, 'species', name))
        self.population = os.path.join(self.m, 'Test.population')
        with open(self.population, 'w') as f:
            f.write(POPULATION)
        self.particles = os.path.join(self.m, 'species', 'Nuc_bbbb2222',
                                      'Nuc_particles.star')
        with open(self.particles, 'w') as f:
            f.write(HEADER + ''.join(ROWS))

    def tearDown(self):
        self.tmp.cleanup()

    def test_species_file(self):
        first = m_species.species_file(self.population)
        self.assertTrue(first.endswith('species/Ribo_aaaa1111/Ribo.species'))
        for wanted in ('Nuc', 'bbbb2222-0000-0000-0000-000000000000',
                       'species/Nuc_bbbb2222/Nuc.species'):
            sf = m_species.species_file(self.population, wanted)
            self.assertTrue(sf.endswith('species/Nuc_bbbb2222/Nuc.species'), wanted)
        self.assertEqual(m_species.particles_file(sf), self.particles)
        with self.assertRaises(Exception):
            m_species.species_file(self.population, 'Other')

    def test_read(self):
        sp = m_species.SpeciesParticles(self.particles)
        self.assertEqual(len(sp), 4)
        self.assertEqual(sp.samples, 1)
        rows = list(sp.rows())
        self.assertEqual(rows[1], (1, 'ts1', (500.0, 600.0, 700.0),
                                   (11.0, 21.0, 31.0), '2'))
        self.assertEqual(rows[3][1], 'ts2')

    def test_temporal_samples(self):
        with open(self.particles, 'w') as f:
            f.write(TWO_SAMPLES)
        sp = m_species.SpeciesParticles(self.particles)
        self.assertEqual(sp.samples, 2)
        _i, _name, xyz, angles, _subset = next(sp.rows())
        self.assertEqual(xyz, (102.0, 201.0, 300.0))   # mean of the samples
        self.assertEqual(angles, (10.0, 20.0, 30.0))   # first sample

    def test_not_a_species_file(self):
        with open(self.particles, 'w') as f:
            f.write('\ndata_particles\n\nloop_\n_rlnTomoName #1\nts1\n')
        with self.assertRaises(Exception):
            m_species.SpeciesParticles(self.particles)

    def test_match(self):
        sp = m_species.SpeciesParticles(self.particles)
        # Same position in two tilt series: the tilt series decides
        keep, unmatched = m_species.match_particles(
            sp, [('ts2', (100.2, 200.1, 299.9)), ('ts1', (500.0, 600.0, 700.0))])
        self.assertEqual((keep, unmatched), ({1, 2}, 0))
        # Too far, unknown tilt series and a particle selected twice
        keep, unmatched = m_species.match_particles(
            sp, [('ts1', (110.0, 200.0, 300.0)), ('ts9', (100.0, 200.0, 300.0)),
                 ('ts1', (100.0, 200.0, 300.0)), ('ts1', (100.5, 200.0, 300.0))])
        self.assertEqual((keep, unmatched), ({0}, 2))

    def test_species_sibling(self):
        """ Only the extension is replaced, not a folder named like it. """
        sp = '/p/My.species_test/m/species/Ribo_aaaa1111/Ribo.species'
        folder = '/p/My.species_test/m/species/Ribo_aaaa1111'
        self.assertEqual(m_species.particles_file(sp),
                         f'{folder}/Ribo_particles.star')
        self.assertEqual(m_species.species_sibling(sp, '_mask.mrc'),
                         f'{folder}/Ribo_mask.mrc')
        with self.assertRaises(Exception):
            m_species.species_sibling(f'{folder}/Ribo_particles.star', '.mrc')

    def test_species_by_file_name(self):
        nuc = m_species.species_file(self.population, 'Nuc.species')
        self.assertTrue(nuc.endswith('species/Nuc_bbbb2222/Nuc.species'))

    def test_write_subset(self):
        sp = m_species.SpeciesParticles(self.particles)
        out = os.path.join(self.tmp.name, 'subset.star')
        sp.write(out, {3, 0})
        with open(out) as f:
            self.assertEqual(f.read(), HEADER + ROWS[0] + ROWS[3])
        again = m_species.SpeciesParticles(out)
        self.assertEqual([r[1] for r in again.rows()], ['ts1', 'ts2'])
        # Writing everything gives the input file back
        sp.write(out, range(4))
        with open(out) as f, open(self.particles) as g:
            self.assertEqual(f.read(), g.read())


class TestExportFromSources(unittest.TestCase):
    """ An export from a population takes the particles of every source
    that has input tomograms, each in a run of its own. """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.m = os.path.join(self.tmp.name, 'm')
        os.makedirs(os.path.join(self.m, 'species', 'Nuc_bbbb2222'))
        self.population = os.path.join(self.m, 'Test.population')
        with open(self.population, 'w') as f:
            f.write(POPULATION)
        self.particles = os.path.join(self.m, 'species', 'Nuc_bbbb2222',
                                      'Nuc_particles.star')
        with open(self.particles, 'w') as f:
            f.write(HEADER + ''.join(ROWS))

    def tearDown(self):
        self.tmp.cleanup()

    def _source(self, name, tiltSeries):
        folder = os.path.join(self.m, 'sources', name, 'warp_tomostar')
        os.makedirs(folder)
        for ts in tiltSeries:
            open(os.path.join(folder, f'{ts}.tomostar'), 'w').close()

    def _job(self, tiltSeries):
        from collections import namedtuple
        from emwrap.warp.warp_export_particles import WarpExportParticles
        Tomo = namedtuple('Tomo', ['rlnTomoName', 'wrpTomostar',
                                   'rlnTomoTiltSeriesPixelSize',
                                   'rlnTomoTomogramBinning'])
        tomograms = [Tomo(ts, f'warp_tomostar/{ts}.tomostar', 2.0, 5.0)
                     for ts in tiltSeries]
        job = WarpExportParticles.__new__(WarpExportParticles)
        job._args = {'particles_origin': '1',
                     'input_population': self.population}
        job.project = type('P', (), {'join': staticmethod(lambda p: p)})
        job._inputTomogramsStar = 'WarpCtfRec/job001/tomograms.star'
        job._validateTomogramsStar = lambda star: tomograms
        job._speciesTable = job._runs = None
        self.logs = []
        job.log = self.logs.append
        return job, tomograms

    def test_tilt_series_by_source(self):
        self._source('A', ['ts1', 'ts3'])
        self._source('B', ['ts2', 'ts3'])
        self._source('C', ['ts9'])
        sources = m_species.population_sources(self.population)
        # ts3 is in two sources: given to the first; C has none of them
        self.assertEqual(
            m_species.tilt_series_by_source(sources, ['ts1', 'ts2', 'ts3', 'x']),
            {'A': {'ts1', 'ts3'}, 'B': {'ts2'}})
        self.assertEqual(m_species.tilt_series_by_source(sources, ['x']), {})

    def test_one_run_per_source(self):
        self._source('A', ['ts1', 'ts3'])
        self._source('B', ['ts2'])
        job, tomograms = self._job(['ts1', 'ts2', 'ts3'])
        table = job._readSpeciesParticlesTable(self.particles)
        # The particles of the input tomograms of both sources
        self.assertEqual([r.rlnTomoName for r in table],
                         ['ts1', 'ts1', 'ts2', 'ts2'])
        self.assertEqual([r.rlnCoordinateX for r in table],
                         [10.0, 50.0, 10.0, 90.0])
        self.assertFalse(any('WARNING' in str(m) for m in self.logs))
        runs = job._exportRuns(tomograms)
        self.assertEqual([(r.source, r.folder, os.path.basename(r.warpFolder),
                           r.tomoNames) for r in runs],
                         [('A', 'sources/A', 'A', {'ts1', 'ts3'}),
                          ('B', 'sources/B', 'B', {'ts2'})])

    def test_all_in_one_source(self):
        self._source('A', ['ts1', 'ts2'])
        self._source('B', ['ts7'])
        job, tomograms = self._job(['ts1', 'ts2'])
        table = job._readSpeciesParticlesTable(self.particles)
        self.assertEqual(len(table), 4)
        self.assertFalse(any('WARNING' in str(m) for m in self.logs))
        # One source: exported in the job folder, as from coordinates
        runs = job._exportRuns(tomograms)
        self.assertEqual([(r.source, r.folder) for r in runs], [('A', '')])

    def test_tomogram_in_no_source(self):
        self._source('A', ['ts1'])
        job, _ = self._job(['ts1', 'ts2'])
        table = job._readSpeciesParticlesTable(self.particles)
        self.assertEqual([r.rlnTomoName for r in table], ['ts1', 'ts1'])
        self.assertTrue(any('WARNING: 2 particles of 1 input tomograms'
                            in str(m) for m in self.logs))

    def test_no_source_with_the_tomograms(self):
        self._source('A', ['ts7'])
        job, _ = self._job(['ts1'])
        with self.assertRaises(Exception) as ctx:
            job._readSpeciesParticlesTable(self.particles)
        self.assertIn("is in a source of the population", str(ctx.exception))
        self.assertIn("(sources: A)", str(ctx.exception))

    def test_run_from_coordinates(self):
        job, tomograms = self._job(['ts1'])
        job._args = {'particles_origin': '0'}
        runs = job._exportRuns(tomograms)
        self.assertEqual([(r.source, r.folder, r.tomoNames) for r in runs],
                         [('', '', None)])
        self.assertTrue(job._inRun(runs[0], 'any'))


PARTICLES_STAR = '''
data_general

_rlnTomoSubTomosAre2DStacks 1

data_optics

loop_
_rlnOpticsGroup #1
_rlnOpticsGroupName #2
_rlnSphericalAberration #3
{optics}
data_particles

loop_
_rlnTomoName #1
_rlnTomoParticleId #2
_rlnOpticsGroup #3
_rlnImageName #4
{particles}
'''


class TestExportCoordinates(unittest.TestCase):
    """ Warp takes one pixel size for the coordinates of a run
    (--coords_angpix): the particles of tomograms with another pixel size
    are converted to it. """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def _job(self, binnings):
        """ Job with the tomograms ts1, ts2... of 100 px a side at the
        given binnings of tilt series at 2 A/px. """
        from collections import namedtuple
        from emwrap.warp.warp_export_particles import (WarpExportParticles,
                                                       ExportRun)
        Tomo = namedtuple('Tomo', [
            'rlnTomoName', 'wrpTomostar', 'rlnTomoTiltSeriesPixelSize',
            'rlnTomoTomogramBinning', 'rlnTomoSizeX', 'rlnTomoSizeY',
            'rlnTomoSizeZ'])
        root = self.tmp.name
        os.makedirs(os.path.join(root, 'warp_tomostar'))
        tomograms = []
        for i, binning in enumerate(binnings, start=1):
            tomostar = os.path.join(root, 'warp_tomostar', f'ts{i}.tomostar')
            open(tomostar, 'w').close()
            # (rlnTomoSize is in pixels of the tilt series)
            tomograms.append(Tomo(f'ts{i}', tomostar, 2.0, binning,
                                  *[100 * binning] * 3))
        job = WarpExportParticles.__new__(WarpExportParticles)
        job.path = os.path.join(root, 'job')
        job.join = lambda *p: os.path.join(job.path, *p)
        job.project = type('P', (), {'join': staticmethod(lambda p: p)})
        job._exportedParticleLookup = {}
        job._tomoLookup = job._buildTomoLookup(tomograms)
        self.logs = []
        job.log = lambda m: self.logs.append(str(m))
        return job, tomograms, ExportRun('', '', root, None)

    def _coordinates(self, job, run, particles):
        """ Coordinates written for Warp, by tomogram, for the particles
        (tomogram row, particle row). """
        ids = {}
        exported = []
        for tomo, row in particles:
            ids[tomo.rlnTomoName] = ids.get(tomo.rlnTomoName, 0) + 1
            exported.append((tomo.rlnTomoName, tomo, row, ids[tomo.rlnTomoName]))
        job._buildAllCoordinates(exported, run)
        table = StarFile.getTableFromFile(
            'particles', job.join('all_coordinates.star'))
        return [(r.rlnTomoName, float(r.rlnCoordinateX),
                 float(r.rlnCoordinateY), float(r.rlnCoordinateZ))
                for r in table]

    def test_same_pixel_size(self):
        """ The coordinates are written as they were. """
        from collections import namedtuple
        Pixel = namedtuple('Pixel', ['rlnTomoName', 'rlnCoordinateX',
                                     'rlnCoordinateY', 'rlnCoordinateZ'])
        job, (ts1, ts2), run = self._job([5.0, 5.0])
        self.assertEqual(job._coordsPixelSize(run), 10.0)
        coords = self._coordinates(job, run, [
            (ts1, Pixel('ts1', 10.25, 20.5, 30.0)),
            (ts2, Pixel('ts2', 40.0, 50.0, 60.125))])
        self.assertEqual(coords, [('ts1.tomostar', 10.25, 20.5, 30.0),
                                  ('ts2.tomostar', 40.0, 50.0, 60.125)])
        self.assertFalse(any('other pixel sizes' in m for m in self.logs))

    def test_other_pixel_size(self):
        """ Tomograms at 10 and 5 A/px: Warp is given 10 A/px (the first
        tomogram), so the same position in the second one is half the
        pixels, from coordinates in pixels and in Angstroms from the centre.
        """
        from collections import namedtuple
        Pixel = namedtuple('Pixel', ['rlnTomoName', 'rlnCoordinateX',
                                     'rlnCoordinateY', 'rlnCoordinateZ'])
        Centered = namedtuple('Centered', [
            'rlnTomoName', 'rlnCenteredCoordinateXAngst',
            'rlnCenteredCoordinateYAngst', 'rlnCenteredCoordinateZAngst'])
        job, (ts1, ts2), run = self._job([5.0, 2.5])
        self.assertEqual(job._coordsPixelSize(run), 10.0)
        coords = self._coordinates(job, run, [
            (ts1, Pixel('ts1', 10.0, 20.0, 30.0)),
            (ts2, Pixel('ts2', 40.0, 50.0, 60.0)),
            # The centre of the tomogram (100 px of 5 A) plus 100 A in x
            (ts2, Centered('ts2', 100.0, 0.0, 0.0))])
        self.assertEqual(coords, [('ts1.tomostar', 10.0, 20.0, 30.0),
                                  ('ts2.tomostar', 20.0, 25.0, 30.0),
                                  ('ts2.tomostar', 35.0, 25.0, 25.0)])
        self.assertTrue(any('other pixel sizes (5.0 A/px)' in m
                            and '10.0 A/px given to Warp' in m
                            for m in self.logs))


class TestMergeParticlesStars(unittest.TestCase):
    """ The particles of the sources of an export joined in one file. """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def _star(self, name, optics, particles):
        path = os.path.join(self.tmp.name, name)
        with open(path, 'w') as f:
            f.write(PARTICLES_STAR.format(optics=optics, particles=particles))
        return path

    def test_merge(self):
        from emtools.metadata import StarFile
        from emwrap.warp.warp_export_particles import merge_particles_stars
        a = self._star('a.star',
                       '1 opticsGroup1 2.70\n2 opticsGroup2 2.65\n',
                       'ts1 1 1 a/ts1_1.mrcs\nts1 2 1 a/ts1_2.mrcs\n'
                       'ts3 1 2 a/ts3_1.mrcs\n')
        b = self._star('b.star', '1 opticsGroup1 2.81\n',
                       'ts2 1 1 b/ts2_1.mrcs\n')
        out = os.path.join(self.tmp.name, 'particles.star')
        self.assertEqual(merge_particles_stars([a, b], out), 4)

        tables = StarFile.getTablesDict(out, guessType=False)
        self.assertEqual(list(tables), ['general', 'optics', 'particles'])
        self.assertEqual(
            [(str(r.rlnOpticsGroup), r.rlnOpticsGroupName,
              str(r.rlnSphericalAberration)) for r in tables['optics']],
            [('1', 'opticsGroup1', '2.70'), ('2', 'opticsGroup2', '2.65'),
             ('3', 'opticsGroup3', '2.81')])
        # The particles of the second file are of its group, now the third
        self.assertEqual(
            [(r.rlnTomoName, str(r.rlnOpticsGroup), r.rlnImageName)
             for r in tables['particles']],
            [('ts1', '1', 'a/ts1_1.mrcs'), ('ts1', '1', 'a/ts1_2.mrcs'),
             ('ts3', '2', 'a/ts3_1.mrcs'), ('ts2', '3', 'b/ts2_1.mrcs')])

    def test_other_columns(self):
        from emwrap.warp.warp_export_particles import merge_particles_stars
        a = self._star('a.star', '1 opticsGroup1 2.70\n', 'ts1 1 1 a.mrcs\n')
        b = self._star('b.star', '1 opticsGroup1 2.70\n', 'ts2 1 1 b.mrcs\n')
        with open(b) as f:
            text = f.read().replace('_rlnImageName', '_rlnCtfImage')
        with open(b, 'w') as f:
            f.write(text)
        with self.assertRaises(Exception) as ctx:
            merge_particles_stars([a, b], os.path.join(self.tmp.name, 'o.star'))
        self.assertIn('do not have the columns', str(ctx.exception))


class TestExportedOptics(unittest.TestCase):
    """ Spherical aberration of the tomograms of an export (refined by M). """

    def test_particles_origin(self):
        """ The population is only used with 'Particles from: M population'. """
        from emwrap.warp.warp_export_particles import WarpExportParticles
        pop = 'WarpMCore/job141/m/Nucleosome.population'

        def population(**args):
            job = WarpExportParticles.__new__(WarpExportParticles)
            job._args = args
            return job._populationInput()
        self.assertEqual(population(particles_origin='1', input_population=pop), pop)
        # A population left in the hidden field is not used
        self.assertEqual(population(particles_origin='0', input_population=pop), '')
        self.assertEqual(population(particles_origin='0'), '')
        with self.assertRaises(Exception):
            population(particles_origin='1')
        # Without the choice (jobs saved before it existed): coordinates
        self.assertEqual(population(input_population=pop), '')
        self.assertEqual(population(), '')

    def test_cs_by_tomogram(self):
        from collections import namedtuple
        from emwrap.warp.warp_export_particles import particles_cs_by_tomogram
        Optics = namedtuple('Optics', ['rlnOpticsGroup', 'rlnSphericalAberration'])
        Particle = namedtuple('Particle', ['rlnTomoName', 'rlnOpticsGroup'])
        optics = [Optics(1, 2.698), Optics(2, 2.671)]
        particles = [Particle('TS_1', 1), Particle('TS_2', 2), Particle('TS_1', 1)]
        self.assertEqual(particles_cs_by_tomogram(optics, particles),
                         {'TS_1': 2.698, 'TS_2': 2.671})
        self.assertEqual(particles_cs_by_tomogram(None, particles), {})
        with self.assertRaises(Exception):
            particles_cs_by_tomogram(optics, particles + [Particle('TS_1', 2)])


if __name__ == '__main__':
    unittest.main()
