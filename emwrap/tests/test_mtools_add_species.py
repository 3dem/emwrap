"""
Adding a species to an existing population with emw-warp-mtools_add_species:
which particles are used, the defaults taken from a species refined by M and
the checks done before MTools create_species runs.

    python -m unittest emwrap.tests.test_mtools_add_species

Author: Daniel Marchan Torres
"""

import os
import shutil
import tempfile
import unittest

from emtools.metadata import Table, WarpPopulation

from emwrap.base import ProcessingConfig
from emwrap.warp import m_species
from emwrap.warp.warp_mtools_create import WarpMtoolsCreate
from emwrap.warp.warp_mtools_add_species import WarpMtoolsAddSpecies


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

PARTICLES = '''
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

    def _job(self, cls=WarpMtoolsAddSpecies, **args):
        job = cls.__new__(cls)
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
        job = self._job(input_population='WarpMCore/job729/m/Ribo.population',
                        **{'create_population.name': 'Other',
                           'create_species.name': 'Nucleosome'})
        self.assertEqual(job._inputPopulation(),
                         ('WarpMCore/job729', 'Ribo.population'))
        # The population keeps its name, and the first species its particles
        self.assertEqual(job._populationName(), 'Ribo')
        self.assertEqual(job._warpParticlesStarPath(),
                         'm/warp_particles_Nucleosome.star')
        self.assertEqual(job._get_sources(), [])
        self.assertTrue(job._changeSpecies())
        for bad in ('', '  ', 'WarpMCore/job729',
                    'WarpMCore/job729/Ribo.population',
                    'WarpMCore/job729/m/Ribo.species'):
            with self.assertRaises(Exception):
                self._job(input_population=bad)._inputPopulation()

    def test_create_population_unchanged(self):
        job = self._job(WarpMtoolsCreate, **{'create_population.name': 'Ribo',
                                             'create_species.name': 'Ribo'})
        job._checkArgs()
        self.assertEqual(job._populationName(), 'Ribo')
        self.assertEqual(job._warpParticlesStarPath(), 'm/warp_particles.star')
        with self.assertRaises(Exception):
            job._get_sources()
        self.assertEqual(job._get_sources(required=False), [])
        # The create job does not add species any more
        for key in ('input_population', 'input_species_population'):
            job = self._job(WarpMtoolsCreate,
                            **{key: 'WarpMCore/job729/m/Ribo.population'})
            with self.assertRaises(Exception) as ctx:
                job._checkArgs()
            self.assertIn('emw-warp-mtools_add_species', str(ctx.exception))

    def test_species_origin(self):
        self.assertFalse(self._job()._fromM())
        self.assertFalse(self._job(species_origin='0')._fromM())
        self.assertTrue(self._job(species_origin='1')._fromM())
        self.assertTrue(self._job(species_origin=1)._fromM())
        # From Relion, the population of a species is not looked at
        job = self._job(species_origin='0', input_species_population='x')
        self.assertIsNone(job._inputSpecies())
        self.assertEqual(job._speciesName(), '')

    def test_species_defaults_from_m(self):
        """ Name of a species taken from M when none is given. """
        speciesFile = os.path.join(self.m, 'species', 'Ribo_edfb7256',
                                   'Ribo.species')
        with open(speciesFile, 'w') as f:
            f.write('<Species>\n'
                    '<Param Name="Name" Value="Ribo" />\n'
                    '<Param Name="DiameterAngstrom" Value="340" />\n'
                    '<Param Name="Symmetry" Value="C1" />\n'
                    '<Param Name="PixelSize" Value="1.273" />\n</Species>\n')
        params = m_species.species_params(speciesFile)
        self.assertEqual(params['DiameterAngstrom'], '340')
        job = self._job(species_origin='1')
        job._inputSpeciesParams = lambda: params
        self.assertEqual(job._speciesName(), 'Ribo')
        self.assertEqual(job._warpParticlesStarPath(),
                         'm/warp_particles_Ribo.star')
        # A name left in the hidden field is only used with 'change_species'
        job._args['create_species.name'] = 'Ribo80S'
        self.assertEqual(job._speciesName(), 'Ribo')
        job._args['change_species'] = 'Yes'
        self.assertEqual(job._speciesName(), 'Ribo80S')

    def test_new_sources(self):
        """ The sources table is only used with 'add_sources'. """
        rows = [{'name': 'NNP', 'warp_folder': 'WarpExportParticles/job073'}]
        self.assertEqual(self._job(sources=rows)._get_sources(), [])
        self.assertEqual(
            self._job(sources=rows, add_sources=True)._get_sources(), rows)

    def _particles(self, *images):
        table = Table(['rlnTomoName', 'rlnImageName'])
        for image in images:
            table.addRowValues('ts1', image)
        return table

    def _tomogramsStars(self, *images, **args):
        """ tomograms.star files found for particles with these images, in
        a project where the given ones exist. """
        job = self._job(**args)
        job.workingDir = self.root
        return job._collectTomogramsStars(self._particles(*images))

    def _touch(self, *paths):
        for path in paths:
            os.makedirs(os.path.join(self.root, os.path.dirname(path)),
                        exist_ok=True)
            open(os.path.join(self.root, path), 'w').close()

    def test_tomograms_of_exported_particles(self):
        """ Add Species has no sources: the tomograms of the particles are
        the ones of the job that exported them. """
        self._touch('Export/job010/tomograms.star')
        self.assertEqual(
            self._tomogramsStars('Export/job010/Particles/ts1/p1.mrcs'),
            ['Export/job010/tomograms.star'])
        # Exported from several sources of a population: the particles are
        # in sources/<name>, whose tomograms.star the export removes. The
        # one of the job has the tomograms of all the sources
        self.assertEqual(
            self._tomogramsStars('Export/job010/sources/A/Particles/ts1/p1.mrcs',
                                 'Export/job010/sources/B/Particles/ts2/p1.mrcs'),
            ['Export/job010/tomograms.star'])
        # ... as an absolute path of the project
        self.assertEqual(
            self._tomogramsStars(os.path.join(
                self.root, 'Export/job010/sources/A/Particles/ts1/p1.mrcs')),
            ['Export/job010/tomograms.star'])

    def test_tomograms_given(self):
        """ The tomograms given in the form are read last (they replace
        the ones found), and are what is asked for when none is found. """
        self._touch('Export/job010/tomograms.star', 'Rec/job005/tomograms.star')
        self.assertEqual(
            self._tomogramsStars('Export/job010/Particles/ts1/p1.mrcs',
                                 particles_tomograms='Rec/job005/tomograms.star'),
            ['Export/job010/tomograms.star', 'Rec/job005/tomograms.star'])
        # Particles extracted again in Relion: no folder of an export
        self.assertEqual(
            self._tomogramsStars('Extract/job020/Subtomograms/ts1/1_stack2d.mrcs',
                                 particles_tomograms='Rec/job005/tomograms.star'),
            ['Rec/job005/tomograms.star'])
        with self.assertRaises(Exception) as ctx:
            self._tomogramsStars('Extract/job020/Subtomograms/ts1/1_stack2d.mrcs')
        self.assertIn("'Tomograms (optional)'", str(ctx.exception))
        with self.assertRaises(Exception) as ctx:
            self._tomogramsStars('Export/job010/Particles/ts1/p1.mrcs',
                                 particles_tomograms='Rec/job999/tomograms.star')
        self.assertIn('Rec/job999/tomograms.star', str(ctx.exception))

    def test_job_configured(self):
        """ The job, its launcher and its form are registered. """
        conf = ProcessingConfig.get_job_conf(WarpMtoolsAddSpecies.name)
        self.assertEqual(conf['launcher'], WarpMtoolsAddSpecies.__module__)
        form = ProcessingConfig.get_job_form(WarpMtoolsAddSpecies.name)
        self.assertEqual(form['name'], WarpMtoolsAddSpecies.name)

        def names(params):
            for p in params:
                if p.get('paramClass') == 'TableParam' or 'params' not in p:
                    self.assertIn('paramClass', p, p.get('name'))
                    yield p['name']
                else:
                    yield from names(p['params'])
        params = [n for s in form['sections'] for n in names(s['params'])]
        for name in ('input_population', 'species_origin',
                     'input_species_population', 'input_species',
                     'change_species', 'create_species.angpix_resample',
                     'create_species.particles_relion',
                     WarpMtoolsAddSpecies.PARTICLES_TOMOGRAMS):
            self.assertIn(name, params)
        # ... and the create form does not have them
        form = ProcessingConfig.get_job_form(WarpMtoolsCreate.name)
        params = [n for s in form['sections'] for n in names(s['params'])]
        self.assertNotIn('input_population', params)

    def test_population_tilt_series(self):
        pop = self._population({'BrnoA': ['TS_1.tomostar', 'TS_2.tomostar'],
                                'NNP': ['TS_3.tomostar']})
        ts = m_species.population_tilt_series(pop)
        self.assertEqual(ts, {'TS_1.tomostar': ['BrnoA'],
                              'TS_2.tomostar': ['BrnoA'],
                              'TS_3.tomostar': ['NNP']})
        WarpMtoolsAddSpecies._checkAmbiguousTiltSeries(ts, set(ts))

    def test_tilt_series_in_two_sources(self):
        pop = self._population({'Ribo': ['TS_1.tomostar', 'TS_2.tomostar'],
                                'Nuc': ['TS_2.tomostar', 'TS_3.tomostar']})
        ts = m_species.population_tilt_series(pop)
        self.assertEqual(ts['TS_2.tomostar'], ['Ribo', 'Nuc'])
        # Only a problem when the new species has particles in it
        WarpMtoolsAddSpecies._checkAmbiguousTiltSeries(
            ts, {'TS_1.tomostar', 'TS_3.tomostar'})
        with self.assertRaises(Exception) as ctx:
            WarpMtoolsAddSpecies._checkAmbiguousTiltSeries(
                ts, {'TS_1.tomostar', 'TS_2.tomostar'})
        self.assertIn('TS_2.tomostar', str(ctx.exception))

    def test_species_particles_in_shared_tilt_series(self):
        """ A tilt series in two sources only stops a species taken from M
        when the species has particles in it. """
        pop = self._population({'Ribo': ['TS_1.tomostar', 'TS_2.tomostar'],
                                'Nuc': ['TS_2.tomostar', 'TS_3.tomostar']})
        speciesFile = os.path.join(self.m, 'species', 'Ribo_edfb7256',
                                   'Ribo.species')
        logs = []

        def prepare(rows):
            with open(m_species.particles_file(speciesFile), 'w') as f:
                f.write(PARTICLES + ''.join(
                    f'  1.0 2.0 3.0  10 20 30  1  {ts}.tomostar  H\n'
                    for ts in rows))
            job = self._job(**{'create_species.name': 'Ribo2'})
            job._tsNames = m_species.population_tilt_series(pop)
            job._speciesName = lambda: 'Ribo2'
            job.project = type('P', (), {'join': staticmethod(lambda p: p)})
            job.join = lambda p: os.path.join(self.root, p)
            job.log = logs.append
            return job._prepareSpeciesParticles(speciesFile)

        # TS_9 is in no source: its particle is left out
        out, samples = prepare(['TS_1', 'TS_3', 'TS_9', 'TS_1'])
        self.assertEqual((out, samples), ('m/m_particles_Ribo2.star', 1))
        written = m_species.SpeciesParticles(os.path.join(self.root, out))
        self.assertEqual([r[1] for r in written.rows()],
                         ['TS_1', 'TS_3', 'TS_1'])
        with self.assertRaises(Exception) as ctx:
            prepare(['TS_1', 'TS_2'])
        self.assertIn('TS_2.tomostar', str(ctx.exception))

    def test_species_pixel_size(self):
        sizes = {'Ribo': 1.273}
        # Same pixel size, and a species is not compared with itself
        WarpMtoolsAddSpecies._checkSpeciesPixelSize(sizes, 'Nucleosome', 1.273)
        WarpMtoolsAddSpecies._checkSpeciesPixelSize(sizes, 'Nucleosome', 1.2734)
        WarpMtoolsAddSpecies._checkSpeciesPixelSize(
            {'Ribo': 1.273, 'Nucleosome': 1.273}, 'Nucleosome', 1.273)
        with self.assertRaises(Exception) as ctx:
            WarpMtoolsAddSpecies._checkSpeciesPixelSize(sizes, 'Nucleosome', 1.91)
        self.assertIn('1.273', str(ctx.exception))

    def test_filter_particles(self):
        particles = Table(['rlnTomoName', 'rlnCoordinateX'])
        for name, x in (('TS_1.tomostar', 1.0), ('TS_9.tomostar', 2.0),
                        ('TS_2.tomostar', 3.0), ('TS_9.tomostar', 4.0),
                        ('TS_8.tomostar', 5.0)):
            particles.addRowValues(name, x)
        out, missing = WarpMtoolsAddSpecies._filterParticlesBySources(
            particles, {'TS_1.tomostar', 'TS_2.tomostar', 'TS_3.tomostar'})
        self.assertEqual([r.rlnCoordinateX for r in out], [1.0, 3.0])
        self.assertEqual(dict(missing), {'TS_9.tomostar': 2, 'TS_8.tomostar': 1})
        # Order and columns are kept
        self.assertEqual(out.getColumnNames(), particles.getColumnNames())

    def test_filter_all_kept(self):
        particles = Table(['rlnTomoName', 'rlnCoordinateX'])
        particles.addRowValues('TS_1.tomostar', 1.0)
        out, missing = WarpMtoolsAddSpecies._filterParticlesBySources(
            particles, {'TS_1.tomostar'})
        self.assertEqual(out.size(), 1)
        self.assertFalse(missing)


class TestAddSpeciesMaskWizard(unittest.TestCase):
    """ Inputs of the mask wizard of the form: for a species refined by M,
    its mask over its map in the population it is taken from. """

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='emwrap_add_species_')
        self.population = 'WarpMCore/job191/m/Nuc.population'
        self.folder = 'WarpMCore/job191/m/species/Nuc_c83b3093'
        os.makedirs(os.path.join(self.root, self.folder))
        with open(os.path.join(self.root, self.population), 'w') as f:
            f.write(POPULATION.replace('Ribo_edfb7256/Ribo', 'Nuc_c83b3093/Nuc') % '')
        self._file('Nuc.species', '<Species>'
                   '<Param Name="Name" Value="Nuc" />'
                   '<Param Name="DiameterAngstrom" Value="140" />'
                   '</Species>')
        for name in ('Nuc_mask.mrc', 'Nuc_half1.mrc'):
            self._file(name)
        os.makedirs(os.path.join(self.root, 'Refine3D/job121'))
        for name in ('Refine3D/job121/run_data.star',
                     'Refine3D/job121/run_class001.mrc', 'mask.mrc'):
            open(os.path.join(self.root, name), 'w').close()

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def _file(self, name, text=''):
        with open(os.path.join(self.root, self.folder, name), 'w') as f:
            f.write(text)

    def _inputs(self, **params):
        from emwrap.warp.wizards import WarpAddSpeciesMaskAdaptor
        root = self.root
        project = type('P', (), {
            'join': staticmethod(lambda *p: os.path.join(root, *p))})
        return WarpAddSpeciesMaskAdaptor(project).toWizard(params)

    def test_species_refined_by_m(self):
        # The fields of the form are hidden: their old values are not used
        inputs = self._inputs(
            species_origin='1', input_species_population=self.population,
            **{'create_species.mask': 'mask.mrc',
               'create_species.diameter': '300'})
        self.assertEqual(inputs, {
            'volume': f'{self.folder}/Nuc_half1.mrc',
            'mask': f'{self.folder}/Nuc_mask.mrc',
            'diameter': '140'})
        # The filtered map, once M has written it
        self._file('Nuc_filt.mrc')
        inputs = self._inputs(species_origin='1', input_species='Nuc',
                              input_species_population=self.population)
        self.assertEqual(inputs['volume'], f'{self.folder}/Nuc_filt.mrc')

    def test_changed_species(self):
        inputs = self._inputs(
            species_origin='1', input_species_population=self.population,
            change_species='Yes',
            **{'create_species.mask': 'mask.mrc',
               'create_species.diameter': '300'})
        self.assertEqual(inputs['mask'], 'mask.mrc')
        self.assertEqual(inputs['diameter'], '300')
        # Only what is given is changed
        inputs = self._inputs(
            species_origin='1', input_species_population=self.population,
            change_species='Yes', **{'create_species.mask': ''})
        self.assertEqual(inputs['mask'], f'{self.folder}/Nuc_mask.mrc')
        self.assertEqual(inputs['diameter'], '140')

    def test_errors(self):
        from emwrap.warp.wizards import WizardError
        with self.assertRaises(WizardError):
            self._inputs(species_origin='1')
        with self.assertRaises(WizardError):
            self._inputs(species_origin='1',
                         input_species_population='WarpMCore/job9/m/x.population')
        with self.assertRaises(WizardError) as ctx:
            self._inputs(species_origin='1', input_species='Other',
                         input_species_population=self.population)
        self.assertIn("Species 'Other' is not in the population",
                      str(ctx.exception))
        os.remove(os.path.join(self.root, self.folder, 'Nuc_half1.mrc'))
        with self.assertRaises(WizardError) as ctx:
            self._inputs(species_origin='1',
                         input_species_population=self.population)
        self.assertIn('No map of the species', str(ctx.exception))

    def test_relion_refinement(self):
        """ As in the create population job: the last Relion volume. """
        inputs = self._inputs(
            species_origin='0', input_species_population=self.population,
            **{'create_species.mask': 'mask.mrc',
               'create_species.particles_relion': 'Refine3D/job121/run_data.star',
               'create_species.diameter': '140'})
        self.assertEqual(inputs, {
            'volume': 'Refine3D/job121/run_class001.mrc',
            'mask': 'mask.mrc', 'diameter': '140'})

    def test_form(self):
        """ The wizard opens from the mask and from the species population
        (the mask field is hidden for a species kept as it is). """
        form = ProcessingConfig.get_job_form(WarpMtoolsAddSpecies.name)
        wizard = form['wizards'][0]
        self.assertTrue(wizard['adaptor'].endswith('.WarpAddSpeciesMaskAdaptor'))
        self.assertEqual(wizard['params'],
                         ['create_species.mask', 'input_species_population'])


if __name__ == '__main__':
    unittest.main()
