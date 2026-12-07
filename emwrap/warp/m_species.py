# **************************************************************************
# *
# * Authors:     Daniel Marchan Torres (daniel.marchan@stjude.org)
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

"""
Read and filter the particles of a species of an M population.

M keeps the particles of a species in ``<species>_particles.star``, next to
the ``.species`` file: one row per particle with its position in Angstroms
from the corner of the tomogram (``wrpCoordinateX1``, ... one set of columns
per temporal sample), its angles, its half-set and its tilt series
(``wrpSourceName``, the name of the tomostar file). The row order does not
change between M jobs.
"""

import os
import re

from emtools.metadata import WarpPopulation


def species_file(populationFile, species=''):
    """ Path of the .species file of a population: the species called
    ``species`` (name, GUID or path), or the first one if empty. """
    wp = WarpPopulation(populationFile)
    if not wp.Species:
        raise Exception(f"Population {populationFile} has no species.")
    chosen = None
    wanted = str(species or '').strip()
    if not wanted:
        chosen = wp.Species[0]
    else:
        base = os.path.basename(wanted).replace('.species', '')
        for s in wp.Species:
            if wanted in (s['name'], s['id']) or base == s['name']:
                chosen = s
                break
        if chosen is None:
            names = ', '.join(s['name'] for s in wp.Species)
            raise Exception(f"Species '{wanted}' is not in the population "
                            f"(species: {names}).")
    return os.path.join(os.path.dirname(populationFile), chosen['path'])


def particles_file(speciesFile):
    """ Path of the particles STAR file of a species. """
    return speciesFile.replace('.species', '_particles.star')


class SpeciesParticles:
    """ Particles of a species, keeping the lines of the file as they are so
    a subset can be written back without reformatting it. """

    def __init__(self, path):
        self.path = path
        self.header = []   # lines up to the last column label
        self.columns = []
        self.lines = []    # one line per particle
        with open(path) as f:
            for line in f:
                s = line.strip()
                if s.startswith('_'):
                    self.columns.append(s.split()[0].lstrip('_'))
                    self.header.append(line)
                elif s and self.columns:
                    self.lines.append(line)
                elif not self.lines:
                    self.header.append(line)
        if 'wrpSourceName' not in self.columns or 'wrpCoordinateX1' not in self.columns:
            raise Exception(f"{path} is not a particles file of an M species "
                            f"(columns: {self.columns}).")
        self._col = {c: i for i, c in enumerate(self.columns)}
        self.samples = len([c for c in self.columns
                            if re.fullmatch(r'wrpCoordinateX\d+', c)])

    def __len__(self):
        return len(self.lines)

    def _mean(self, tokens, prefix):
        return sum(float(tokens[self._col[f'{prefix}{k}']])
                   for k in range(1, self.samples + 1)) / self.samples

    def rows(self):
        """ Yield (index, tilt series name, (x, y, z) in Angstroms,
        (rot, tilt, psi), half-set) of every particle. The position is the
        mean of the temporal samples, the angles are those of the first. """
        for i, line in enumerate(self.lines):
            t = line.split()
            name = t[self._col['wrpSourceName']]
            if name.endswith('.tomostar'):
                name = name[:-len('.tomostar')]
            xyz = tuple(self._mean(t, f'wrpCoordinate{a}') for a in 'XYZ')
            angles = tuple(float(t[self._col[f'wrpAngle{a}1']])
                           for a in ('Rot', 'Tilt', 'Psi'))
            subset = t[self._col['wrpRandomSubset']] if 'wrpRandomSubset' in self._col else '1'
            yield i, name, xyz, angles, subset

    def write(self, path, keep):
        """ Write the particles whose index is in ``keep``, in the same order. """
        keep = set(keep)
        with open(path, 'w') as f:
            f.writelines(self.header)
            f.writelines(line for i, line in enumerate(self.lines) if i in keep)


def match_particles(species, selected, tolerance=2.0):
    """ Indices of the particles of ``species`` (a SpeciesParticles) that are
    in ``selected``: an iterable of (tilt series name, (x, y, z)) with the
    position in Angstroms from the corner of the tomogram. A particle matches
    the nearest one of its tilt series if it is closer than ``tolerance``.

    Returns (set of indices, number of selected particles without a match).
    """
    byTs = {}
    for i, name, xyz, _angles, _subset in species.rows():
        byTs.setdefault(name, []).append((xyz, i))
    keep, unmatched = set(), 0
    tol2 = tolerance * tolerance
    for name, (x, y, z) in selected:
        best, bestD = None, tol2
        for (px, py, pz), i in byTs.get(name, ()):
            d = (px - x) ** 2 + (py - y) ** 2 + (pz - z) ** 2
            if d <= bestD:
                best, bestD = i, d
        if best is None:
            unmatched += 1
        else:
            keep.add(best)
    return keep, unmatched
