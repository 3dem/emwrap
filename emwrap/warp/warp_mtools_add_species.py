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

import os
from collections import Counter

from emtools.metadata import Table, WarpPopulation

from emwrap.base.wizards import to_bool
from .warp_mtools_create import WarpMtoolsCreate
from . import m_species


class WarpMtoolsAddSpecies(WarpMtoolsCreate):
    """ Add a species to an existing M population, so that several species
    are refined together in M. Runs MTools create_species (and create_source
    for the new sources, if any) on a copy of the input population.

    The input population ('input_population', the one of a previous create
    population, add species or M job) is copied into this job. Only the
    particles in tilt series of the population sources are used.

    The new species comes from ('species_origin'):

    - a Relion refinement: particles, half maps and mask as in
      emw-warp-mtools_create, or
    - a species already refined by M ('input_species_population'): its
      particles, with the poses and half-sets of M, its half maps and its
      mask. It keeps its symmetry and, unless 'change_species' is set and
      others are given, its name, diameter and mask.

    New sources ('sources' table) are only added with 'add_sources'; they
    are not in the form: the species uses the sources of the population.
    Without sources, the tomograms of the Relion particles (needed to read
    their coordinates) are the ones of the job that exported them or, if it
    can not be found from the particle images (e.g. particles extracted
    again in Relion), the ones given in 'particles_tomograms'.

    The species of a population must have the same pixel size, so the new
    one is resampled to the pixel size of the others unless one is given.
    """
    name = 'emw-warp-mtools_add_species'
    SOURCES_REQUIRED = False
    TOMOGRAMS_HINT = ("Give the tomograms of the particles in 'Tomograms "
                      "(optional)' of the form.")
    RUN_MESSAGE = "Running MTools create_species on an existing population."

    INPUT_POPULATION = 'input_population'
    SPECIES_ORIGIN = 'species_origin'
    ORIGIN_RELION, ORIGIN_M = '0', '1'
    INPUT_SPECIES_POPULATION = 'input_species_population'
    INPUT_SPECIES = 'input_species'

    # Species of one population must have the same pixel size (in A)
    PIXEL_SIZE_TOLERANCE = 0.001

    def _checkArgs(self):
        pass

    # ---------------------- Parameters ------------------------------------
    def _inputPopulation(self):
        """ Return (input job folder, population file name) of the
        population to add the species to. """
        pop = str(self._args.get(self.INPUT_POPULATION, '') or '').strip()
        if not pop:
            raise Exception("The population to add the species to is required.")
        if '/m/' not in pop or not pop.endswith('.population'):
            raise Exception(
                f"Input population must be the .population file of a previous "
                f"job (<job folder>/m/<name>.population), got: '{pop}'")
        folder, name = pop.split('/m/', 1)
        return folder, name

    def _fromM(self):
        """ True if the new species is a species already refined by M. """
        origin = str(self._args.get(self.SPECIES_ORIGIN, '') or '').strip()
        return origin == self.ORIGIN_M

    def _changeSpecies(self):
        """ True if the name, diameter and mask given in the form are used:
        always from Relion; for a species refined by M only when asked (the
        fields are hidden otherwise and may hold old values). """
        return not self._fromM() or to_bool(
            self._args.get('change_species', False))

    def _parse_sources_param(self):
        if not to_bool(self._args.get('add_sources', False)):
            return []
        return super()._parse_sources_param()

    def _inputSpecies(self):
        """ Return the .species file (project path) of the species refined
        by M to take the particles, half maps and mask from, or None. """
        if not self._fromM():
            return None
        pop = str(self._args.get(self.INPUT_SPECIES_POPULATION, '') or '').strip()
        if not pop.endswith('.population') or not self.project.exists(pop):
            raise Exception(
                f"'Species population' must be the .population file "
                f"of a previous M job, got: '{pop}'")
        return self.toProjectPath(m_species.species_file(
            self.project.join(pop), self._args.get(self.INPUT_SPECIES, '')))

    def _inputSpeciesParams(self):
        """ Parameters of the species refined by M ({} from Relion). """
        if speciesFile := self._inputSpecies():
            return m_species.species_params(self.project.join(speciesFile))
        return {}

    def _populationName(self):
        return os.path.splitext(os.path.basename(self._inputPopulation()[1]))[0]

    def _speciesName(self):
        """ Name of the new species: the given one or, by default, the name
        of the species taken from M. """
        name = super()._speciesName() if self._changeSpecies() else ''
        if not name and self._fromM():
            name = self._inputSpeciesParams().get('Name', '')
        return name

    def _warpParticlesStarName(self):
        """ The first species keeps warp_particles.star (the M jobs read the
        acquisition from it); the new species gets its own file. """
        root, ext = os.path.splitext(self.WARP_PARTICLES_STAR)
        return f"{root}_{self._speciesName()}{ext}"

    def _get_acquisition_input_star(self):
        folder = self._inputPopulation()[0]
        star = os.path.join(folder, self.M, self.WARP_PARTICLES_STAR)
        if self.projectExists(star):
            self.log(f"Using acquisition metadata from the input "
                     f"population: {star}")
            return self.toProjectPath(star)
        return super()._get_acquisition_input_star()

    # ---------------------- Checks ----------------------------------------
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
                f"a population have different pixel sizes. Leave 'Pixel "
                f"size' empty, or set it to "
                f"{next(iter(others.values())):g}.")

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

    def _logSelection(self, kept, total, missing):
        """ Report the particles left out for not being in the population
        sources ({tilt series: particles}), and fail if none is left. """
        self.log(f"Particles in tilt series of the population sources: "
                 f"{kept} of {total}.")
        if missing:
            examples = ', '.join(sorted(missing)[:3])
            self.log(f"Left out {total - kept} particles of {len(missing)} "
                     f"tilt series that are not in any source of the "
                     f"population (e.g. {examples}).")
        if not kept:
            raise Exception(
                "None of the particles is in a tilt series of the population "
                "sources. Check that the particles and the sources come from "
                "the same tilt series.")

    # ---------------------- Steps -----------------------------------------
    def _setupPopulation(self, batch):
        """ Copy the input population into this job and check that the new
        species and sources can be added to it.
        Return the population path, relative to this job folder. """
        input_warp, pop_file = self._inputPopulation()
        if not self.projectExists(os.path.join(input_warp, self.M, pop_file)):
            raise Exception(f"Input population does not exist: "
                            f"{input_warp}/{self.M}/{pop_file}")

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
        if clash := [s['name'] for s in self._get_sources()
                     if s['name'] in existing]:
            raise Exception(
                f"Population '{population.Name}' already has source(s) "
                f"named {clash}. Use other source names, or leave the sources "
                f"empty to use only the ones of the population.")
        self.log(f"Input population '{population.Name}': species {species}, "
                 f"sources {existing}")
        return pop_path

    def _selectParticles(self, table):
        """ Only the particles in tilt series of the population sources. """
        total = table.size()
        table, missing = self._filterParticlesBySources(table, self._tsNames)
        self._logSelection(table.size(), total, missing)
        self._checkAmbiguousTiltSeries(
            self._tsNames, {row.rlnTomoName for row in table})
        return table

    def _prepareSpeciesParticles(self, speciesFile):
        """ Write under m/ the particles of a species refined by M that are
        in tilt series of the population sources.
        Return (project path of the file, number of temporal samples). """
        particles = m_species.SpeciesParticles(
            self.project.join(m_species.particles_file(speciesFile)))
        names = {os.path.splitext(n)[0] for n in self._tsNames}
        keep, kept, missing = set(), set(), Counter()
        for i, name, _xyz, _angles, _subset in particles.rows():
            if name in names:
                keep.add(i)
                kept.add(name)
            else:
                missing[name] += 1
        self._logSelection(len(keep), len(particles), missing)
        # (only the tilt series with kept particles, as for RELION particles)
        self._checkAmbiguousTiltSeries(
            self._tsNames, {f'{n}.tomostar' for n in kept})
        out = f'{self.M}/m_particles_{self._speciesName()}.star'
        particles.write(self.join(out), keep)
        return out, particles.samples

    def _speciesInputs(self, subargs, pop_path):
        """ Set in the arguments of create_species the name and pixel size of
        the new species and its particles, half maps and mask: those of a
        Relion refinement or those of a species refined by M. """
        population = WarpPopulation(self.join(pop_path))
        # The sources of the population decide which particles can be used
        self._tsNames = m_species.population_tilt_series(population)
        self.log(f"Tilt series in the population sources: {len(self._tsNames)}")

        name = subargs['--name'] = self._speciesName()
        pixelSizes = m_species.species_pixel_sizes(population)
        if resample := str(subargs.get('--angpix_resample', '')).strip():
            # Checked again after create_species, with the pixel size it wrote
            self._checkSpeciesPixelSize(pixelSizes, name, float(resample))
        elif pixelSizes:
            ps = next(iter(pixelSizes.values()))
            subargs['--angpix_resample'] = ps
            self.log(f"Species '{name}' resampled to the pixel size of the "
                     f"species of the population: {ps:g} A")

        speciesFile = self._inputSpecies()
        if not speciesFile:
            if not subargs.get('--diameter'):
                raise Exception("The diameter of the species is required.")
            return super()._speciesInputs(subargs, pop_path)

        # Particles (poses and half-sets of M), half maps and mask of a
        # species refined by M
        self.log(f"Species taken from {speciesFile}")
        params = self._inputSpeciesParams()
        subargs.pop('--lowpass', None)
        if not self._changeSpecies():
            subargs.pop('--diameter', None)
            subargs.pop('--mask', None)
        # The symmetry is that of the refined species, the diameter can be
        # changed (it sets the box size of the species)
        if sym := params.get('Symmetry'):
            subargs['--sym'] = sym
        if not subargs.get('--diameter') and params.get('DiameterAngstrom'):
            subargs['--diameter'] = params['DiameterAngstrom']
        self.log(f"Symmetry {subargs.get('--sym')}, diameter "
                 f"{subargs.get('--diameter')} A")
        subargs.pop('--particles_relion', None)
        particles_m, samples = self._prepareSpeciesParticles(speciesFile)
        subargs['--particles_m'] = particles_m
        if samples > 1:
            subargs['--temporal_samples'] = samples
        mask = (subargs.get('--mask')
                or m_species.species_sibling(speciesFile, '_mask.mrc'))
        if self._validateFile('mask', mask):
            subargs['--mask'] = self._linkInput(mask)
        for i in range(1, 3):
            half = m_species.species_sibling(speciesFile, f'_half{i}.mrc')
            if self._validateFile(f'half{i} map', half):
                subargs[f'--half{i}'] = self._linkInput(half)

    def _checkSpecies(self, population, species_name):
        super()._checkSpecies(population, species_name)
        pixelSizes = m_species.species_pixel_sizes(population)
        self._checkSpeciesPixelSize(pixelSizes, species_name,
                                    pixelSizes[species_name])


if __name__ == '__main__':
    WarpMtoolsAddSpecies.main()
