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

import os

from emtools.utils import FolderManager
from emtools.jobs import Batch, Args
from emtools.metadata import StarFile, Table, RelionStar, WarpPopulation

from .warp import WarpBasePipeline
from .warp_export_particles import SOURCES as EXPORT_SOURCES
from . import m_species


class WarpMtoolsCreate(WarpBasePipeline):
    """ Script to run MTools create_population, create_source, and create_species.
    Uses form emw-warp-mtools_create.json and follows the command structure
    from sample_scripts/MCore_alliters.txt.

    The steps are methods that emw-warp-mtools_add_species (WarpMtoolsAddSpecies)
    redefines to add the species to an existing population instead.
    """
    name = 'emw-warp-mtools_create'
    SOURCES = 'sources'
    SOURCE_IMPORT_KEYS = ['fs', 'fss', 'ts', 'tss', 'tm']
    ACQ_STAR_NAMES = ('tomograms.star', 'tilt_series.star', 'movies.star')
    TOMO_METADATA_STAR = 'tomograms.star'
    TOMO_COORD_METADATA_COLUMNS = (
        'rlnTomoSizeX', 'rlnTomoSizeY', 'rlnTomoSizeZ',
        'rlnTomoTiltSeriesPixelSize', 'wrpTomostar',
    )
    # A new population needs at least one source
    SOURCES_REQUIRED = True
    # Optional parameter (of the jobs that have it in their form) with the
    # tomograms.star of the particles, for the ones that can not be found
    # from the sources or from the particle images
    PARTICLES_TOMOGRAMS = 'particles_tomograms'
    # What to do when no tomograms.star of the particles is found
    TOMOGRAMS_HINT = "Check WARP source folders or particle image paths."
    RUN_MESSAGE = ("Running MTools create_population, create_source, "
                   "create_species.")

    def _checkArgs(self):
        """ Fail on parameters that this job does not take. """
        for key in ('input_population', 'input_species_population'):
            if str(self._args.get(key, '') or '').strip():
                raise Exception(
                    f"Parameter '{key}' is not used by this job any more: to "
                    f"add a species to an existing population use the job "
                    f"'Warp M Add Species' (emw-warp-mtools_add_species).")

    def _warpParticlesStarName(self):
        """ Name of the Warp particles STAR under m/. """
        return self.WARP_PARTICLES_STAR

    def _warpParticlesStarPath(self):
        """Project-relative path to the Warp particles STAR under m/."""
        return f'{self.M}/{self._warpParticlesStarName()}'

    def _linkInput(self, path):
        """ Link a project file into the job folder and return its name
        there. The link of a previous run of the job is replaced. """
        return self.linkProjectPath(self.path, path)

    def _populationName(self):
        """ Name of the population of this job (without .population). """
        return self._args.get('create_population.name', 'population')

    def _speciesName(self):
        return str(self._args.get('create_species.name', '') or '').strip()

    def _selectParticles(self, table):
        """ Particles of the Warp particles table that go into the species:
        all of them in a new population. """
        return table

    def _findHalfMap(self, particles_relion, i):
        """ Return the Relion half map matching a particles STAR file.

        The final iteration (run_data.star) writes run_half1_class001_unfil.mrc,
        while intermediate ones (run_it013_data.star) only write
        run_it013_half1_class001.mrc. Return the first existing candidate,
        or the first one (to report it) if none exists.
        """
        candidates = [
            particles_relion.replace('_data.star', f'_half{i}_class001{suffix}.mrc')
            for suffix in ('_unfil', '')
        ]
        for c in candidates:
            if os.path.exists(self.project.join(c)):
                return c
        return candidates[0]

    @staticmethod
    def _tomogramsStarsFromParticlePath(particle_path):
        """ Project-relative tomograms.star files where the tomogram of a
        particle image exported by Warp Particles Export may be: the one
        next to its Particles folder and, if the job exported several
        sources of a population (<job>/sources/<name>/Particles), the one
        of the job, which has the tomograms of all of them. """
        parts = str(particle_path).replace('\\', '/').split('/')
        if 'Particles' not in parts:
            return []
        idx = parts.index('Particles')
        if idx < 1:
            return []
        stars = ['/'.join(parts[:idx]) + '/tomograms.star']
        if idx >= 3 and parts[idx - 2] == EXPORT_SOURCES:
            stars.append('/'.join(parts[:idx - 2]) + '/tomograms.star')
        return stars

    @staticmethod
    def _warpTomoName(tomo_row):
        """Return the tomostar file name expected by Warp (warp_tomostar basename)."""
        tomostar = getattr(tomo_row, 'wrpTomostar', None)
        if not tomostar:
            raise Exception(
                "tomograms.star row is missing column wrpTomostar required "
                "to map rlnTomoName for Warp."
            )
        return os.path.basename(str(tomostar))

    @staticmethod
    def _rowHasTomoCoordMetadata(row):
        """Return True when a tomogram row has metadata needed for conversion."""
        return all(
            getattr(row, col, None) not in (None, '')
            for col in WarpMtoolsCreate.TOMO_COORD_METADATA_COLUMNS
        )

    def _mergeTomoLookup(self, lookup, tomograms_star):
        """Add tomogram rows from tomograms.star keyed by rlnTomoName."""
        if not self.projectExists(tomograms_star):
            return
        tomo_table = StarFile.getTableFromFile(
            'global', self.project.join(tomograms_star))
        if not tomo_table:
            raise Exception(
                f"Could not read 'global' table from {tomograms_star}."
            )
        if not tomo_table.hasColumn('rlnTomoName'):
            raise Exception(
                f"{tomograms_star} does not contain column rlnTomoName."
            )
        for row in tomo_table:
            if not self._rowHasTomoCoordMetadata(row):
                continue
            lookup[row.rlnTomoName] = row

    def _collectTomogramsStars(self, particles_table):
        """ tomograms.star files used to match particle rlnTomoName, in
        the order to read them: the ones of the sources and of the jobs
        that exported the particles and, last (its tomograms replace the
        others), the one given in PARTICLES_TOMOGRAMS. """
        tomograms_stars = set()

        for source in self._get_sources(required=False):
            star = os.path.join(source['warp_folder'], self.TOMO_METADATA_STAR)
            if self.projectExists(star):
                tomograms_stars.add(self.toProjectPath(star))

        image_col = 'rlnImageName' if particles_table.hasColumn('rlnImageName') else None
        if image_col:
            checked = set()
            for row in particles_table:
                image_path = getattr(row, image_col, '')
                if not image_path:
                    continue
                for star in self._tomogramsStarsFromParticlePath(
                        self.toProjectPath(image_path)):
                    if star not in checked:
                        checked.add(star)
                        if self.projectExists(star):
                            tomograms_stars.add(star)

        tomograms_stars = sorted(tomograms_stars)
        given = str(self._args.get(self.PARTICLES_TOMOGRAMS, '') or '').strip()
        if given:
            if not self.projectExists(given):
                raise Exception(
                    f"Tomograms of the particles not found: {given}")
            given = self.toProjectPath(given)
            tomograms_stars = [s for s in tomograms_stars if s != given]
            tomograms_stars.append(given)

        if not tomograms_stars:
            raise Exception(
                "Could not find tomograms.star metadata to convert particle "
                f"coordinates. {self.TOMOGRAMS_HINT}"
            )
        return tomograms_stars

    def _collectTomoLookup(self, particles_table):
        """Build tomogram metadata lookup keyed by rlnTomoName."""
        lookup = {}
        for star in self._collectTomogramsStars(particles_table):
            self._mergeTomoLookup(lookup, star)

        missing = sorted({
            row.rlnTomoName
            for row in particles_table
            if row.rlnTomoName not in lookup
        })
        if missing:
            raise Exception(
                "Missing tomograms.star metadata for particle "
                f"rlnTomoName value(s): {missing[:5]}"
                f"{'...' if len(missing) > 5 else ''}. "
                "Ensure tomograms.star contains matching rlnTomoName entries."
            )
        return lookup

    def _particlesOutputColumns(self, particles_table):
        """Return output column names with pixel coords instead of centered Angstrom."""
        col_names = list(particles_table.getColumnNames())
        if particles_table.hasAllColumns(
                RelionStar.TOMO_PARTICLES_PIXEL_COORD_COLUMNS):
            return col_names

        centered = RelionStar.TOMO_PARTICLES_CENTERED_COORD_COLUMNS
        if not particles_table.hasAllColumns(centered):
            raise Exception(
                "Particles STAR file must contain either rlnCoordinateX/Y/Z or "
                "rlnCenteredCoordinateXAngst/YAngst/ZAngst columns."
            )

        insert_at = col_names.index(centered[0])
        new_cols = [c for c in col_names if c not in centered]
        for offset, pixel_col in enumerate(
                RelionStar.TOMO_PARTICLES_PIXEL_COORD_COLUMNS):
            new_cols.insert(insert_at + offset, pixel_col)
        return new_cols

    @staticmethod
    def _opticsPixelSizes(optics_table):
        """ Image pixel size (rlnImagePixelSize) by optics group. """
        sizes = {}
        for row in optics_table or []:
            ps = float(getattr(row, 'rlnImagePixelSize', 0) or 0)
            if ps <= 0:
                raise Exception(
                    "Particles optics table is missing rlnImagePixelSize, "
                    "needed by MTools to read the particle coordinates.")
            sizes[str(getattr(row, 'rlnOpticsGroup', 1))] = ps
        if not sizes:
            raise Exception("Particles STAR file has no optics table.")
        return sizes

    def _convertParticlesTableToWarp(self, particles_table, tomo_lookup, optics_ps):
        """Return a Warp-compatible particles table (voxels and tomostar names).

        MTools create_species reads rlnCoordinateX/Y/Z in pixels of the
        rlnImagePixelSize of the optics table (when --angpix_coords is not
        given), as Warp writes them in ts_export_particles. So Relion 5
        centered Angstrom coordinates are converted to pixels of that size,
        not to tomogram pixels nor with rlnTomoSubtomogramBinning.
        Coordinates already in pixels are kept as they are.
        """
        out_cols = self._particlesOutputColumns(particles_table)
        out_table = Table(out_cols)
        src_cols = particles_table.getColumnNames()
        centered = not particles_table.hasAllColumns(
            RelionStar.TOMO_PARTICLES_PIXEL_COORD_COLUMNS)
        defaultPs = next(iter(optics_ps.values()))

        for row in particles_table:
            tomo_row = tomo_lookup[row.rlnTomoName]
            x, y, z = RelionStar.particleCoordsToPixel(row, tomo_row)
            if centered:
                ps = optics_ps.get(str(getattr(row, 'rlnOpticsGroup', '')), defaultPs)
                scale = RelionStar.getTomoPixelSize(tomo_row) / ps
                x, y, z = x * scale, y * scale, z * scale
            row_values = {
                c: getattr(row, c)
                for c in src_cols
                if c not in RelionStar.TOMO_PARTICLES_CENTERED_COORD_COLUMNS
            }
            row_values.update({
                'rlnCoordinateX': x,
                'rlnCoordinateY': y,
                'rlnCoordinateZ': z,
                'rlnTomoName': self._warpTomoName(tomo_row),
            })
            out_table.addRowValues(**row_values)
        return out_table

    def _prepareParticlesRelionForWarp(self, particles_relion):
        """Prepare a Warp-compatible particles STAR for create_species."""
        if prepared := getattr(self, '_prepared_particles_relion', None):
            return prepared

        abs_path = self.project.join(particles_relion)
        particles_table = RelionStar.readTomoParticles(abs_path)

        self.log(
            "Preparing particles STAR for Warp: converting coordinates and "
            "mapping rlnTomoName to warp_tomostar file names."
        )
        tomo_lookup = self._collectTomoLookup(particles_table)

        optics_ps = self._opticsPixelSizes(
            StarFile.getTableFromFile('optics', abs_path))
        converted_table = self._selectParticles(
            self._convertParticlesTableToWarp(
                particles_table, tomo_lookup, optics_ps))

        out_star = self.join(self.M, self._warpParticlesStarName())
        all_tables = StarFile.getTablesDict(abs_path)
        with StarFile(out_star, 'w') as sf_out:
            sf_out.writeTimeStamp()
            for name, table in all_tables.items():
                if name == RelionStar.TOMO_PARTICLES_TABLE:
                    sf_out.writeTable(
                        name, converted_table, computeFormat='left')
                else:
                    sf_out.writeTable(name, table, computeFormat='left')

        self._prepared_particles_relion = self.toProjectPath(out_star)
        return self._prepared_particles_relion

    def _parse_sources_param(self):
        """Return source rows from the sources TableParam."""
        sources = self._args.get('sources', [])
        if isinstance(sources, str):
            from emwrap.base.job_form import _parse_table_param_value
            sources = _parse_table_param_value(sources)
        return sources if isinstance(sources, list) else []

    def _get_acquisition_input_star(self):
        if inputStar := super()._get_acquisition_input_star():
            return inputStar

        for source in self._parse_sources_param():
            if not isinstance(source, dict):
                continue
            warp_folder = str(source.get('warp_folder', '')).strip()
            if not warp_folder:
                continue
            fm = FolderManager(warp_folder)
            for name in self.ACQ_STAR_NAMES:
                star_path = fm.join(name)
                if os.path.exists(star_path):
                    self.log(
                        f"Using acquisition metadata from source "
                        f"'{source.get('name', warp_folder)}': {star_path}"
                    )
                    return star_path
        return None

    def _get_sources(self, required=None):
        """Return validated source rows from the sources TableParam.

        Args:
            required: fail if there is no source (default: SOURCES_REQUIRED).
        """
        if required is None:
            required = self.SOURCES_REQUIRED
        sources = self._parse_sources_param()

        if not sources:
            if required:
                raise Exception("At least one source is required.")
            return []

        result = []
        seen_names = set()
        for row in sources:
            if not isinstance(row, dict):
                continue
            name = str(row.get('name', '')).strip()
            warp_folder = str(row.get('warp_folder', '')).strip()
            if not name and not warp_folder:
                continue
            if not name:
                raise Exception("Source name is required for each source.")
            if ' ' in name:
                raise Exception(f"Source name must not contain spaces: '{name}'")
            if name in seen_names:
                raise Exception(f"Duplicate source name: '{name}'")
            if not warp_folder:
                raise Exception(f"Previous WARP run is required for source '{name}'.")
            seen_names.add(name)
            result.append({'name': name, 'warp_folder': warp_folder})

        if not result and required:
            raise Exception("At least one source is required.")
        return result

    def _setupPopulation(self, batch):
        """ Create the population of the job.
        Return its path, relative to the job folder. """
        batch.mkdir(self.M)
        pop_name = self._populationName()
        args = Args({
            'MTools': 'create_population',
            '--directory': self.M,
            '--name': pop_name
        })
        self.batch_execute('create_population', batch, args, call=True)
        pop_path = f"{self.M}/{pop_name}.population"

        if not self.exists(pop_path):
            raise Exception(f"create_population: Error, population file was not generated: {pop_path}")
        return pop_path

    def _createSources(self, batch, pop_path):
        """ Import the Warp folder of every source and add it to the
        population with MTools create_source. """
        sources = self._get_sources()
        self.mkdir(self.M, self.SOURCES)

        subargs = self.get_subargs('create_source', '--')
        subargs = {k: v for k, v in subargs.items()
                   if v is not None and str(v).strip() != ''}
        # Name, population and settings are set per source below and must not
        # be overridden by leftover create_source.* values in job.star
        # (e.g. an old single-source 'create_source.name').
        for key in ('--name', '--population', '--processing_settings'):
            if key in subargs:
                self.log(f"Ignoring create_source parameter {key}="
                         f"{subargs.pop(key)}; it is set per source.")

        for source in sources:
            source_name = source['name']
            warp_folder = source['warp_folder']
            source_dir = self.join(self.M, self.SOURCES, source_name)
            self.mkdir(self.M, self.SOURCES, source_name)
            self.log(
                f"Importing source '{source_name}' into {self.M}/{self.SOURCES} "
                f"from previous WARP run: {warp_folder}"
            )
            self._importInputs(warp_folder, keys=self.SOURCE_IMPORT_KEYS,
                               dest=source_dir)

            pop_from_source = os.path.relpath(
                self.toProjectPath(self.join(pop_path)),
                self.toProjectPath(source_dir),
            )
            args = Args({'MTools': 'create_source'})
            args.update(subargs)
            args.update({
                '--population': pop_from_source,
                '--name': source_name,
                '--processing_settings': self.TSS,
            })
            self.batch_execute('create_source', batch, args, call=True,
                               work_dir=source_dir)
            WarpPopulation(self.join(pop_path)).getSource(source_name)

    def _validateFile(self, key, value):
        """ Fail if a project file needed by create_species does not exist. """
        path = self.project.join(value) if value else value
        if not value or not os.path.exists(path):
            raise Exception(f"Expected file '{key}' does not exist: {value}")
        return True

    def _speciesInputs(self, subargs, pop_path):
        """ Set in the arguments of create_species the particles, the half
        maps and the mask of the new species: those of a Relion refinement.
        """
        particles_relion = str(
            self._args.get('create_species.particles_relion', '')).strip()
        prepared = particles_relion and self._validateFile(
            'particles STAR', particles_relion)
        if prepared:
            self._prepareParticlesRelionForWarp(particles_relion)

        if self._validateFile('mask', subargs.get('--mask', '')):
            subargs['--mask'] = self._linkInput(subargs['--mask'])

        if prepared:
            subargs['--particles_relion'] = self._warpParticlesStarPath()
            for i in range(1, 3):
                half = self._findHalfMap(particles_relion, i)
                if self._validateFile(f'half{i} map', half):
                    subargs[f'--half{i}'] = self._linkInput(half)

    def _checkSpecies(self, population, species_name):
        """ Check the species that create_species wrote. """
        population.getSpecies(species_name)
        self.log(f"Population '{population.Name}' has species (pixel size): "
                 f"{m_species.species_pixel_sizes(population)}")

    def runBatch(self, batch, **kwargs):
        self._prepared_particles_relion = None
        species_name = self._speciesName()
        if not species_name:
            raise Exception("create_species.name is required.")

        pop_path = self._setupPopulation(batch)
        self._createSources(batch, pop_path)

        # MTools create_species ${POPULATION} --name ... --diameter ... etc.
        args = Args({
            'MTools': 'create_species',
            '--population': pop_path,
        })

        subargs = self.get_subargs('create_species', '--')
        subargs = {k: v for k, v in subargs.items() if v is not None and str(v).strip() != ''}
        self._speciesInputs(subargs, pop_path)

        extra = Args.fromString(self._args.get('extra_create_species', ''))
        args.update(subargs)
        args.update(extra)
        self.batch_execute('create_species', batch, args, call=True)
        self._checkSpecies(WarpPopulation(self.join(pop_path)), species_name)

        self.updateBatchInfo(batch)

    def _output(self, batch):
        """ Register output population and species paths.

        The population is what the M refinements take as input, so a partial
        one has to fail the job here instead of being registered: with
        'only_output' the checks done by runBatch are skipped altogether.
        """
        self.log("Registering output population and species.")
        pop_name = self._populationName()
        population_file = batch.join(self.M, f"{pop_name}.population")

        if not os.path.isfile(population_file):
            raise Exception(f"Population file was not generated: {population_file}")

        population = WarpPopulation(population_file)
        if not population.Species:
            raise Exception(f"Population '{pop_name}' has no species. "
                            f"Check {self.join('run.out')} for errors.")

        # getSource and getSpecies fail when an entry of the population does
        # not have its file on disk.
        for source in population.Sources:
            population.getSource(source['name'])
        for species in population.Species:
            population.getSpecies(species['name'])

        #TODO: Review registration and info for population outputs
        outputNodes = [[population_file, 'WarpPopulation']]
        self.writeRelionOutputNodes(outputNodes)

        self.updateBatchInfo(batch)

    def prerun(self):
        """ Run MTools create steps and register outputs. """
        batch = Batch(id=self.name, path=self.path)
        input_run = self._args.get('input_run')
        self._checkArgs()
        if self._args.get('__j') != 'only_output':
            self.log(self.RUN_MESSAGE)
            self.runBatch(batch, input_run=input_run)
        else:
            self.log("Received special argument 'only_output', only registering outputs.")
        self._output(batch)


if __name__ == '__main__':
    WarpMtoolsCreate.main()
