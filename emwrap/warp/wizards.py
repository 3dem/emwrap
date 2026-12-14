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

""" Wizard adaptors of the Warp job forms (see emwrap.base.wizards). """

import os
import re

from emwrap.base.wizards import (WizardAdaptor, WizardError,
                                 ExportTomoParticlesWizard, VolumeMaskWizard,
                                 tomograms_from_optimisation_set, to_bool)
from . import m_species
from .warp_mtools_add_species import WarpMtoolsAddSpecies


class WarpExportParticlesAdaptor(WizardAdaptor):
    """ emw-warp-export_particles <-> ExportTomoParticlesWizard

    Warp exports the particles with a box (px) at a given pixel size, so
    the input box size of the wizard is not used. The particle diameter of
    the form is shown (and can be changed) in the wizard.
    """
    wizard = ExportTomoParticlesWizard

    def toWizard(self, params):
        tomograms = (params.get('input_tomograms')
                     or tomograms_from_optimisation_set(
                         self.project, params.get('input_coordinates')))
        return {
            'tomograms': tomograms,
            'out_angpix': params.get('ts_export_particles.output_angpix'),
            'out_box': params.get('ts_export_particles.box'),
            'diameter': params.get('ts_export_particles.diameter')
        }

    def fromWizard(self, outputs, params):
        return {
            'ts_export_particles.output_angpix': outputs['out_angpix'],
            'ts_export_particles.box': outputs['out_box'],
            'ts_export_particles.diameter': outputs['diameter']
        }


# Volume of the first class of a Relion iteration (e.g. run_it025_class001.mrc,
# run_ct5_it025_class001.mrc) or its first half map (run_it025_half1_class001.mrc)
RELION_ITER_CLASS001 = re.compile(r'^(.*)_it(\d+)_(half1_)?class001\.mrc$')


def relion_last_volume(project, particles):
    """ Return the project path of the Relion volume to show for the particles
    STAR file of a Relion refinement (<prefix>_data.star).

    A classification, or the last iteration of a refinement, writes
    <prefix>_class001.mrc (run_class001.mrc for run_data.star). The
    intermediate iterations of a 3D auto-refine only write the half maps, so
    for run_it025_data.star the volume is run_it025_half1_class001.mrc. If
    neither exists, return the volume of the last iteration with the same
    prefix. Raise WizardError if none is found. """
    if not particles.endswith('_data.star'):
        raise WizardError(f"The particles should be a Relion _data.star file: "
                          f"{particles}")
    prefix = particles[:-len('_data.star')]
    volume = f'{prefix}_class001.mrc'
    halfMap = f'{prefix}_half1_class001.mrc'
    join = lambda p: p if os.path.isabs(p) else project.join(p)
    for candidate in (volume, halfMap):
        if os.path.exists(join(candidate)):
            return candidate

    folder, base = os.path.split(prefix)
    iterations = []
    if os.path.isdir(join(folder or '.')):
        for fn in os.listdir(join(folder or '.')):
            if (m := RELION_ITER_CLASS001.match(fn)) and m.group(1) == base:
                # In the same iteration, the full volume before the half map
                iterations.append((int(m.group(2)), not m.group(3), fn))
    if not iterations:
        raise WizardError(f"No Relion volume was found for the particles "
                          f"{particles} (expected {volume} or {halfMap}).")
    return os.path.join(folder, max(iterations)[2])


class WarpCreateSpeciesMaskAdaptor(WizardAdaptor):
    """ emw-warp-mtools_create <-> VolumeMaskWizard

    Shows the species mask (create_species.mask) over the last Relion volume
    of the input particles (create_species.particles_relion, a Relion
    _data.star). Both the mask and the particles are required; OK changes
    nothing (the mask is a map).
    """
    wizard = VolumeMaskWizard

    def toWizard(self, params):
        mask = str(params.get('create_species.mask') or '').strip()
        particles = str(params.get('create_species.particles_relion') or '').strip()
        errors = []
        if not mask:
            errors.append("Select the mask before opening the wizard.")
        elif not os.path.exists(self.join(mask)):
            errors.append(f"The mask was not found: {mask}")
        if not particles:
            errors.append("Select the input particles (Relion _data.star) "
                          "before opening the wizard.")
        elif not os.path.exists(self.join(particles)):
            errors.append(f"The input particles were not found: {particles}")
        if errors:
            raise WizardError(errors)

        return {
            'volume': relion_last_volume(self.project, particles),
            'mask': mask,
            'diameter': params.get('create_species.diameter')
        }

    def fromWizard(self, outputs, params):
        return {}


# Maps of a species in its population, the first one found is shown with the
# mask: the filtered map or, for a species that M has not refined yet, a
# half map
SPECIES_MAPS = ('_filt.mrc', '_half1.mrc')


class WarpAddSpeciesMaskAdaptor(WarpCreateSpeciesMaskAdaptor):
    """ emw-warp-mtools_add_species <-> VolumeMaskWizard

    A species from a Relion refinement: as in emw-warp-mtools_create.

    A species refined by M ('species_origin', taken from the population
    'input_species_population'): its mask is shown over its map in that
    population. The mask and the diameter are the ones the species has
    there or, with 'change_species', the ones given in the form. OK changes
    nothing.
    """
    Job = WarpMtoolsAddSpecies

    def toWizard(self, params):
        origin = str(params.get(self.Job.SPECIES_ORIGIN) or '').strip()
        if origin != self.Job.ORIGIN_M:
            return super().toWizard(params)

        population = str(
            params.get(self.Job.INPUT_SPECIES_POPULATION) or '').strip()
        if not population:
            raise WizardError("Select the population of the species "
                              "before opening the wizard.")
        if not os.path.exists(self.join(population)):
            raise WizardError(f"The population was not found: {population}")
        try:
            speciesFile = m_species.species_file(
                self.join(population), params.get(self.Job.INPUT_SPECIES))
        except Exception as e:
            raise WizardError(str(e)) from e
        # As the population was given (a project path)
        speciesFile = os.path.normpath(os.path.join(
            os.path.dirname(population),
            os.path.relpath(speciesFile, os.path.dirname(self.join(population)))))

        maps = [m_species.species_sibling(speciesFile, suffix)
                for suffix in SPECIES_MAPS]
        volume = next((m for m in maps if os.path.exists(self.join(m))), None)
        if volume is None:
            raise WizardError(f"No map of the species was found "
                              f"(expected {' or '.join(maps)}).")

        # The fields of the form are hidden, and may hold old values,
        # unless the species is changed
        change = to_bool(params.get('change_species', False))
        mask = str(params.get('create_species.mask') or '').strip() if change else ''
        diameter = params.get('create_species.diameter') if change else None
        return {
            'volume': volume,
            'mask': mask or m_species.species_sibling(speciesFile, '_mask.mrc'),
            'diameter': diameter or m_species.species_params(
                self.join(speciesFile)).get('DiameterAngstrom')
        }
