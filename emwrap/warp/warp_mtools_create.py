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
import xml.etree.ElementTree as ET
from collections import Counter

from emtools.utils import FolderManager
from emtools.jobs import Batch, Args
from emtools.metadata import StarFile, Table, RelionStar, WarpPopulation

from .warp import WarpBasePipeline


class WarpMtoolsCreate(WarpBasePipeline):
    """ Script to run MTools create_population, create_source, and create_species.
    Uses form emw-warp-mtools_create.json and follows the command structure
    from sample_scripts/MCore_alliters.txt.

    With 'input_population' the species is added to an existing population
    (the one of a previous emw-warp-mtools_create or emw-warp-mcore job)
    instead of creating a new one, so that several species can be refined
    together in M. The input population is copied into this job, the sources
    table becomes optional (its rows are added as new sources) and only the
    particles in tilt series of the population sources are used. The new
    species must have the pixel size of the species of the population.

    With 'input_species_population' the new species is a species already
    refined by M (the population of an emw-warp-mcore job): its particles,
    with the poses and half-sets of M, its half maps and its mask are taken
    from that population instead of from a Relion refinement.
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

    INPUT_POPULATION = 'input_population'
    INPUT_SPECIES_POPULATION = 'input_species_population'
    INPUT_SPECIES = 'input_species'

    def _warpParticlesStarName(self):
        """ Name of the Warp particles STAR under m/.

        When a species is added to an existing population, the file of the
        first species (warp_particles.star) is kept: the M jobs read the
        acquisition from it. The new species gets its own file.
        """
        if not self._inputPopulation():
            return self.WARP_PARTICLES_STAR
        root, ext = os.path.splitext(self.WARP_PARTICLES_STAR)
        return f"{root}_{self._speciesName()}{ext}"

    def _warpParticlesStarPath(self):
        """Project-relative path to the Warp particles STAR under m/."""
        return f'{self.M}/{self._warpParticlesStarName()}'

    def _inputPopulation(self):
        """ Return (input job folder, population file name) when the species
        has to be added to an existing population, None to create a new one.
        """
        pop = str(self._args.get(self.INPUT_POPULATION, '') or '').strip()
        if not pop:
            return None
        if '/m/' not in pop or not pop.endswith('.population'):
            raise Exception(
                f"Input population must be the .population file of a previous "
                f"job (<job folder>/m/<name>.population), got: '{pop}'")
        folder, name = pop.split('/m/', 1)
        return folder, name

    def _inputSpecies(self):
        """ Return the .species file (project path) of the species refined
        by M to take the particles, half maps and mask from, or None. """
        pop = str(self._args.get(self.INPUT_SPECIES_POPULATION, '') or '').strip()
        if not pop:
            return None
        if not pop.endswith('.population') or not self.project.exists(pop):
            raise Exception(
                f"'Species from population' must be the .population file of a "
                f"previous M job, got: '{pop}'")
        from .m_species import species_file
        return self.toProjectPath(species_file(
            self.project.join(pop), self._args.get(self.INPUT_SPECIES, '')))

    def _relink(self, path):
        """ Link a project file into the job folder, replacing the link of
        a previous run of the job. """
        dest = self.join(os.path.basename(path))
        if os.path.islink(dest):
            os.remove(dest)
        return self.link(path)

    def _prepareSpeciesParticles(self, speciesFile, ts_names=None):
        """ Write the particles of a species refined by M under m/, only
        those of the tilt series of the population when ts_names is given.
        Return (project path of the file, number of temporal samples). """
        from .m_species import particles_file, SpeciesParticles
        particles = SpeciesParticles(self.project.join(particles_file(speciesFile)))
        keep = set(range(len(particles)))
        if ts_names is not None:
            names = {os.path.splitext(n)[0] for n in ts_names}
            keep, missing = set(), Counter()
            for i, name, _xyz, _angles, _subset in particles.rows():
                if name in names:
                    keep.add(i)
                else:
                    missing[name] += 1
            self.log(f"Particles in tilt series of the population sources: "
                     f"{len(keep)} of {len(particles)}.")
            if missing:
                examples = ', '.join(sorted(missing)[:3])
                self.log(f"Left out {len(particles) - len(keep)} particles of "
                         f"{len(missing)} tilt series that are not in any "
                         f"source of the population (e.g. {examples}).")
            if not keep:
                raise Exception(
                    "None of the particles of the input species is in a tilt "
                    "series of the population sources.")
            self._checkAmbiguousTiltSeries(
                ts_names, {f'{n}.tomostar' for n in names - set(missing)})
        out = f'{self.M}/m_particles_{self._speciesName()}.star'
        particles.write(self.join(out), keep)
        return out, particles.samples

    def _populationName(self):
        """ Name of the population of this job (without .population). """
        if inputPop := self._inputPopulation():
            return os.path.splitext(os.path.basename(inputPop[1]))[0]
        return self._args.get('create_population.name', 'population')

    def _speciesName(self):
        return str(self._args.get('create_species.name', '') or '').strip()

    @staticmethod
    def _sourceTiltSeries(source_file):
        """ Names of the tilt series (or frame series) listed in a .source
        file, as M writes them (e.g. 'TS_45.tomostar'). """
        root = ET.parse(source_file).getroot()
        return {f.get('Name') for f in root.iter('File') if f.get('Name')}

    @classmethod
    def _populationTiltSeries(cls, population):
        """ Return {tilt series name: [source names]} for a WarpPopulation. """
        sources = {}
        for source in population.Sources:
            name = source['name']
            for ts in cls._sourceTiltSeries(population.getSource(name)):
                sources.setdefault(ts, []).append(name)
        return sources

    @staticmethod
    def _checkAmbiguousTiltSeries(ts_sources, ts_names):
        """ Fail if some of the given tilt series are in more than one source.

        MTools create_species cannot assign the particles of such a tilt
        series and stops without creating the species.
        """
        shared = sorted(ts for ts in ts_names
                        if len(ts_sources.get(ts, [])) > 1)
        if shared:
            raise Exception(
                f"{len(shared)} tilt series with particles are in more than "
                f"one source of the population (e.g. '{shared[0]}' in "
                f"sources {ts_sources[shared[0]]}). MTools cannot assign "
                f"their particles: add only sources with tilt series that "
                f"the population does not have yet.")

    # Species of one population must have the same pixel size (in A)
    PIXEL_SIZE_TOLERANCE = 0.001

    @staticmethod
    def _speciesPixelSizes(population):
        """ Return {species name: pixel size} of a WarpPopulation. """
        return {s['name']: float(population.getSpecies(s['name'])['PixelSize'])
                for s in population.Species}

    @classmethod
    def _checkSpeciesPixelSize(cls, pixel_sizes, name, pixel_size):
        """ Fail if a species would not have the pixel size of the others.

        When the species of a population have different pixel sizes, MCore
        (seen with Warp 2.0.0dev36) rebuilds a species at the scale of
        another one: a nucleosome at 1.91 A/px added to ribosomes at
        1.273 A/px came out enlarged 1.5 times.
        """
        others = {n: ps for n, ps in pixel_sizes.items()
                  if n != name and abs(ps - pixel_size) > cls.PIXEL_SIZE_TOLERANCE}
        if others:
            raise Exception(
                f"Species '{name}' has a pixel size of {pixel_size:g} A, but "
                f"the population has species with another one: {others}. "
                f"M rebuilds a species at the wrong scale when the species of "
                f"a population have different pixel sizes. Set 'Resample "
                f"pixel size' to {next(iter(others.values())):g}.")

    @staticmethod
    def _filterParticlesBySources(table, ts_names):
        """ Keep the particles whose rlnTomoName is a tilt series of the
        population sources. Return (table, Counter of the left-out names).

        MTools create_species refuses to run when some particles are not in
        any source (unless --ignore_unmatched, that drops them silently).
        """
        names = set(ts_names)
        names.update(os.path.splitext(n)[0] for n in ts_names)
        out = Table(table.getColumnNames())
        missing = Counter()
        for row in table:
            if row.rlnTomoName in names:
                out.addRow(row)
            else:
                missing[row.rlnTomoName] += 1
        return out, missing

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
    def _tomogramsStarFromParticlePath(particle_path):
        """Infer a project-relative tomograms.star from a particle image path."""
        parts = str(particle_path).replace('\\', '/').split('/')
        if 'Particles' in parts:
            idx = parts.index('Particles')
            if idx >= 1:
                return '/'.join(parts[:idx]) + '/tomograms.star'
        return None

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
        """Collect tomograms.star files used to match particle rlnTomoName."""
        tomograms_stars = set()

        for source in self._get_sources(required=False):
            star = os.path.join(source['warp_folder'], self.TOMO_METADATA_STAR)
            if self.projectExists(star):
                tomograms_stars.add(self.toProjectPath(star))

        image_col = 'rlnImageName' if particles_table.hasColumn('rlnImageName') else None
        if image_col:
            for row in particles_table:
                image_path = getattr(row, image_col, '')
                if not image_path:
                    continue
                star = self._tomogramsStarFromParticlePath(
                    self.toProjectPath(image_path))
                if star and self.projectExists(star):
                    tomograms_stars.add(star)

        if not tomograms_stars:
            raise Exception(
                "Could not find tomograms.star metadata to convert particle "
                "coordinates. Check WARP source folders or particle image paths."
            )
        return tomograms_stars

    def _collectTomoLookup(self, particles_table):
        """Build tomogram metadata lookup keyed by rlnTomoName."""
        lookup = {}
        for star in sorted(self._collectTomogramsStars(particles_table)):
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

    def _prepareParticlesRelionForWarp(self, particles_relion, ts_names=None):
        """Prepare a Warp-compatible particles STAR for create_species.

        Args:
            particles_relion: Relion particles STAR file.
            ts_names: {tilt series: [sources]} of the population. If given,
                only the particles of these tilt series are written.
        """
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
        converted_table = self._convertParticlesTableToWarp(
            particles_table, tomo_lookup, optics_ps)

        if ts_names is not None:
            total = converted_table.size()
            converted_table, missing = self._filterParticlesBySources(
                converted_table, ts_names)
            kept = converted_table.size()
            self.log(f"Particles in tilt series of the population sources: "
                     f"{kept} of {total}.")
            if missing:
                examples = ', '.join(sorted(missing)[:3])
                self.log(f"Left out {total - kept} particles of "
                         f"{len(missing)} tilt series that are not in any "
                         f"source of the population (e.g. {examples}).")
            if not kept:
                raise Exception(
                    "None of the particles is in a tilt series of the "
                    "population sources. Check that the particles and the "
                    "sources come from the same tilt series.")
            self._checkAmbiguousTiltSeries(
                ts_names, {row.rlnTomoName for row in converted_table})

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

        if inputPop := self._inputPopulation():
            star = os.path.join(inputPop[0], self.M, self.WARP_PARTICLES_STAR)
            if self.projectExists(star):
                self.log(f"Using acquisition metadata from the input "
                         f"population: {star}")
                return self.toProjectPath(star)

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

    def _get_sources(self, required=True):
        """Return validated source rows from the sources TableParam.

        Args:
            required: fail if there is no source. Sources are optional when
                the species is added to an existing population.
        """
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

    def _importPopulation(self, inputPop):
        """ Copy the population of a previous job into this one and check
        that the new species and sources can be added to it.
        Return the population path, relative to this job folder.
        """
        input_warp, pop_file = inputPop
        if not self.projectExists(os.path.join(input_warp, self.M, pop_file)):
            raise Exception(f"Input population does not exist: "
                            f"{input_warp}/{self.M}/{pop_file}")
        if name := str(self._args.get('create_population.name', '')).strip():
            if name != self._populationName():
                self.log(f"Ignoring population name '{name}': the species is "
                         f"added to population '{self._populationName()}'.")

        self.log(f"Adding species '{self._speciesName()}' to the population "
                 f"{pop_file} of {input_warp}")
        self._importInputs(input_warp, keys=[self.M])
        pop_path = f"{self.M}/{pop_file}"
        population = WarpPopulation(self.join(pop_path))

        species = [s['name'] for s in population.Species]
        if self._speciesName() in species:
            raise Exception(
                f"Population '{population.Name}' already has a species "
                f"named '{self._speciesName()}'. Use another species name.")
        existing = [s['name'] for s in population.Sources]
        if clash := [s['name'] for s in self._get_sources(required=False)
                     if s['name'] in existing]:
            raise Exception(
                f"Population '{population.Name}' already has source(s) "
                f"named {clash}. Use other source names, or leave the sources "
                f"empty to use only the ones of the population.")
        self.log(f"Input population '{population.Name}': species {species}, "
                 f"sources {existing}")

        # Checked again after create_species, with the pixel size it wrote
        resample = str(self._args.get('create_species.angpix_resample', '')
                       or '').strip()
        if resample:
            self._checkSpeciesPixelSize(self._speciesPixelSizes(population),
                                        self._speciesName(), float(resample))
        return pop_path

    def runBatch(self, batch, **kwargs):
        self._prepared_particles_relion = None
        species_name = self._speciesName()
        if not species_name:
            raise Exception("create_species.name is required.")

        inputPop = self._inputPopulation()
        if inputPop:
            pop_path = self._importPopulation(inputPop)
        else:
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

        # New sources are optional when adding to an existing population
        sources = self._get_sources(required=not inputPop)
        self.mkdir(self.M, self.SOURCES)

        pop_arg = '--population'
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
                pop_arg: pop_from_source,
                '--name': source_name,
                '--processing_settings': self.TSS,
            })
            self.batch_execute('create_source', batch, args, call=True,
                               work_dir=source_dir)
            WarpPopulation(self.join(pop_path)).getSource(source_name)

        def _validate(key, value):
            path = self.project.join(value) if value else value
            if not value or not os.path.exists(path):
                raise Exception(f"Expected file '{key}' does not exist: {value}")
            return True

        # When adding to a population, its sources decide which particles
        # can be used.
        ts_names = None
        if inputPop:
            ts_names = self._populationTiltSeries(
                WarpPopulation(self.join(pop_path)))
            self.log(f"Tilt series in the population sources: {len(ts_names)}")

        inputSpecies = self._inputSpecies()
        original_particles_relion = '' if inputSpecies else str(
            self._args.get('create_species.particles_relion', '')).strip()
        prepared_particles_relion = None
        if original_particles_relion and _validate(
                'particles STAR', original_particles_relion):
            prepared_particles_relion = self._prepareParticlesRelionForWarp(
                original_particles_relion, ts_names=ts_names)

        # MTools create_species ${POPULATION} --name ... --diameter ... etc.
        args = Args({
            'MTools': 'create_species',
            pop_arg: pop_path,
        })

        subargs = self.get_subargs('create_species', '--')
        subargs = {k: v for k, v in subargs.items() if v is not None and str(v).strip() != ''}

        if inputSpecies:
            # Particles (poses and half-sets of M), half maps and mask of a
            # species refined by M
            self.log(f"Species taken from {inputSpecies}")
            subargs.pop('--particles_relion', None)
            particles_m, samples = self._prepareSpeciesParticles(
                inputSpecies, ts_names=ts_names)
            subargs['--particles_m'] = particles_m
            if samples > 1:
                subargs['--temporal_samples'] = samples
            if not subargs.get('--mask'):
                subargs['--mask'] = inputSpecies.replace('.species', '_mask.mrc')
            for i in range(1, 3):
                half = inputSpecies.replace('.species', f'_half{i}.mrc')
                if _validate(f'half{i} map', half):
                    subargs[f'--half{i}'] = self._relink(half)

        if _validate('mask', subargs.get('--mask', '')):
            subargs['--mask'] = self._relink(subargs['--mask'])

        if prepared_particles_relion:
            subargs['--particles_relion'] = self._warpParticlesStarPath()
            for i in range(1, 3):
                half = self._findHalfMap(original_particles_relion, i)
                if _validate(f'half{i} map', half):
                    subargs[f'--half{i}'] = self._relink(half)

        extra = Args.fromString(self._args.get('extra_create_species', ''))
        args.update(subargs)
        args.update(extra)
        self.batch_execute('create_species', batch, args, call=True)
        population = WarpPopulation(self.join(pop_path))
        population.getSpecies(species_name)
        pixel_sizes = self._speciesPixelSizes(population)
        self.log(f"Population '{population.Name}' has species (pixel size): "
                 f"{pixel_sizes}")
        if inputPop:
            self._checkSpeciesPixelSize(pixel_sizes, species_name,
                                        pixel_sizes[species_name])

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
        if self._args.get('__j') != 'only_output':
            if self._inputPopulation():
                self.log("Running MTools create_species on an existing population.")
            else:
                self.log("Running MTools create_population, create_source, create_species.")
            self.runBatch(batch, input_run=input_run)
        else:
            self.log("Received special argument 'only_output', only registering outputs.")
        self._output(batch)


if __name__ == '__main__':
    WarpMtoolsCreate.main()
