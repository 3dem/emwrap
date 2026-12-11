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
import shutil
from collections import Counter

from emtools.utils import Color
from emtools.metadata import StarFile, RelionStar

from .warp import WarpBasePopulationPipeline
from . import m_species


class WarpMtoolsSubset(WarpBasePopulationPipeline):
    """ Keep only a selection of the particles of a species of an M population.

    The selection is a RELION set of particles that were exported from the
    same population (Warp Export Particles with 'M population'), for example
    the good classes of a Class3D without alignment. The population is copied
    into this job and the particles of the species that are not in the
    selection are removed from its particles file. Nothing else changes: the
    poses, the tilt series and the maps are those of the input population, so
    the next M job continues from there and rebuilds the maps from the
    selected particles.

    Particles are matched by tilt series and position, so the selection must
    keep the coordinates of the export (classification without alignment, or
    any job that does not rewrite rlnCenteredCoordinate*Angst).
    """
    name = 'emw-warp-mtools_subset'

    # M skips the tilt series with fewer particles than this
    # (MinParticlesPerItem of the refinement options)
    MIN_PARTICLES_PER_SERIES = 10

    # A selected particle is the particle of the species nearest to it in its
    # tilt series, if closer than this (in A). The positions of an export of
    # the population are the same up to rounding.
    TOLERANCE = 2.0

    def _selection(self):
        """ [(tilt series name, (x, y, z) in Angstroms from the corner)] of
        the selected particles. """
        inSel = str(self._args.get('input_particles', '') or '').strip()
        if not inSel or not self.project.exists(inSel):
            raise Exception(f"Input particles not found: '{inSel}'")
        absSel = self.project.join(inSel)
        tomoStar = str(self._args.get('input_tomograms', '') or '').strip()
        if RelionStar.isTomoOptimisationSet(absSel):
            row = RelionStar.readTomoOptimisationSet(absSel)[0]._asdict()
            ptsStar = row['rlnTomoParticlesFile']
            tomoStar = tomoStar or row.get('rlnTomoTomogramsFile') or ''
        else:
            ptsStar = inSel
        if not tomoStar or not self.project.exists(tomoStar):
            raise Exception(
                "The tomograms of the selected particles are needed to locate "
                "them: give an optimisation set, or 'Input tomograms'.")
        self.log(f"Selected particles: {Color.bold(ptsStar)}")
        self.log(f"Tomograms: {Color.bold(tomoStar)}")

        # Half size of each tomogram in Angstroms, to go from RELION's
        # centered coordinates to M's coordinates from the corner
        half = {}
        for row in StarFile.getTableFromFile('global', self.project.join(tomoStar)):
            ps = float(row.rlnTomoTiltSeriesPixelSize)
            half[self._tsName(row.rlnTomoName)] = tuple(
                float(getattr(row, f'rlnTomoSize{a}')) * ps / 2 for a in 'XYZ')

        selected, missing = [], set()
        for row in RelionStar.readTomoParticles(self.project.join(ptsStar)):
            name = self._tsName(row.rlnTomoName)
            if name not in half:
                missing.add(name)
                continue
            h = half[name]
            selected.append((name, tuple(
                float(getattr(row, f'rlnCenteredCoordinate{a}Angst')) + h[k]
                for k, a in enumerate('XYZ'))))
        if missing:
            raise Exception(f"{len(missing)} tilt series of the selected particles "
                            f"are not in {tomoStar}: {sorted(missing)[:5]}")
        return selected

    @staticmethod
    def _tsName(name):
        base = os.path.basename(str(name))
        return base[:-len('.tomostar')] if base.endswith('.tomostar') else base

    def runBatch(self, batch, **kwargs):
        subargs = self.get_subargs('subset_species')
        population_file = self._setup_population_input(subargs)
        speciesFile = m_species.species_file(
            self.join(population_file), self._args.get('subset_species.species', ''))
        ptsFile = m_species.particles_file(speciesFile)
        # The population folder may be linked to the input job: the particles
        # file has to be a file of this job before it is rewritten
        if os.path.islink(ptsFile):
            real = os.path.realpath(ptsFile)
            os.remove(ptsFile)
            shutil.copy(real, ptsFile)
        species = m_species.SpeciesParticles(ptsFile)
        self.log(f"Species: {Color.bold(os.path.relpath(speciesFile, self.path))}, "
                 f"{Color.green(len(species))} particles")

        selected = self._selection()
        # Not in the form: an advanced override of TOLERANCE
        tolerance = float(self._args.get('tolerance') or self.TOLERANCE)
        keep, unmatched = m_species.match_particles(species, selected, tolerance)
        self.log(f"Selected particles: {len(selected)}, found in the species: "
                 f"{Color.green(len(keep))}, not found: {unmatched}")
        if not keep:
            raise Exception(
                "None of the selected particles is in the species. They must "
                "come from an export of this population (Warp Export Particles "
                "with 'M population') and keep its coordinates.")
        if unmatched > 0.01 * len(selected):
            raise Exception(
                f"{unmatched} of {len(selected)} selected particles are not in "
                f"the species (tolerance {tolerance} A). Were they exported "
                "from this population, and classified without alignment?")

        before, after = Counter(), Counter()
        for i, name, _xyz, _angles, _subset in species.rows():
            before[name] += 1
            if i in keep:
                after[name] += 1
        few = sorted(n for n in before
                     if 0 < after[n] < self.MIN_PARTICLES_PER_SERIES)
        empty = sorted(n for n in before if after[n] == 0)
        self.log(f"Tilt series with particles: {len(before)} -> "
                 f"{len(before) - len(empty)}")
        if few:
            self.log(f"WARNING: {len(few)} tilt series keep fewer than "
                     f"{self.MIN_PARTICLES_PER_SERIES} particles, M does not "
                     f"refine those: {', '.join(few[:10])}"
                     f"{' ...' if len(few) > 10 else ''}")

        shutil.copy(ptsFile, self.join('species_particles_input.star'))
        species.write(ptsFile, keep)
        self.log(f"Particles of the species: {len(species)} -> "
                 f"{Color.green(len(keep))}")
        with open(self.join('subset_summary.txt'), 'w') as f:
            f.write(f"species\t{os.path.relpath(speciesFile, self.path)}\n"
                    f"particles_input\t{len(species)}\n"
                    f"particles_selected\t{len(selected)}\n"
                    f"particles_kept\t{len(keep)}\n"
                    f"selected_not_found\t{unmatched}\n"
                    f"tilt_series_input\t{len(before)}\n"
                    f"tilt_series_kept\t{len(before) - len(empty)}\n"
                    f"tilt_series_below_{self.MIN_PARTICLES_PER_SERIES}\t{len(few)}\n")
        self.updateBatchInfo(batch)


if __name__ == '__main__':
    WarpMtoolsSubset.main()
