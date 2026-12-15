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

"""
Read an M population: its sources (the Warp folders with the tilt series as
refined by M) and the particles of its species.

M keeps the particles of a species in ``<species>_particles.star``, next to
the ``.species`` file: one row per particle with its position in Angstroms
from the corner of the tomogram (``wrpCoordinateX1``, ... one set of columns
per temporal sample), its angles, its half-set and its tilt series
(``wrpSourceName``, the name of the tomostar file). The row order does not
change between M jobs.
"""

import os
import re
import xml.etree.ElementTree as ET

from emtools.metadata import WarpPopulation


# Folder of a Warp job with the tomostar files of its tilt series
TOMOSTAR_FOLDER = 'warp_tomostar'
SPECIES_EXT = '.species'


def population_sources(populationFile):
    """ {source name: Warp folder} of an M population: m/sources/<name>,
    the folders with the tilt series as refined by M. """
    sourcesDir = os.path.join(os.path.dirname(populationFile), 'sources')
    sources = {}
    if os.path.isdir(sourcesDir):
        for name in sorted(os.listdir(sourcesDir)):
            folder = os.path.join(sourcesDir, name)
            if os.path.isdir(os.path.join(folder, TOMOSTAR_FOLDER)):
                sources[name] = folder
    return sources


def source_tomo_names(sourceFolder):
    """ Names of the tilt series (tomostar files) of a Warp folder. """
    tmDir = os.path.join(sourceFolder, TOMOSTAR_FOLDER)
    return {fn[:-len('.tomostar')] for fn in os.listdir(tmDir)
            if fn.endswith('.tomostar')}


def sources_with(sources, tomoNames):
    """ {source name: number of the given tilt series it holds}, only for
    the sources of ``population_sources`` that hold some. """
    wanted = set(tomoNames)
    counts = {name: len(wanted & source_tomo_names(folder))
              for name, folder in sources.items()}
    return {name: n for name, n in counts.items() if n}


def tilt_series_by_source(sources, tomoNames):
    """ {source name: the given tilt series it holds}, only for the sources
    of ``population_sources`` that hold some. A tilt series in several
    sources is given to the first one that has it (M does not let such a
    tilt series have particles). """
    left = set(tomoNames)
    found = {}
    for name, folder in sources.items():
        if names := left & source_tomo_names(folder):
            found[name] = names
            left -= names
    return found


def choose_source(sources, tomoNames, sourceName=''):
    """ Source of a population to work on: the one named ``sourceName`` or,
    by default, the one with most of the tilt series ``tomoNames``.

    Returns:
        (name, folder, names of the given tilt series found in it)
    """
    if not sources:
        raise Exception("The population has no sources with tilt series.")
    wanted = set(tomoNames)
    if sourceName:
        if sourceName not in sources:
            raise Exception(f"Source '{sourceName}' not found in the population, "
                            f"sources: {', '.join(sources)}")
        name = sourceName
    else:
        counts = sources_with(sources, wanted)
        name = max(sources, key=lambda n: counts.get(n, 0))
    found = wanted & source_tomo_names(sources[name])
    if not found:
        raise Exception(f"None of the input tilt series is in the source "
                        f"'{name}' of the population.")
    return name, sources[name], found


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
        base = os.path.basename(wanted)
        if base.endswith(SPECIES_EXT):
            base = base[:-len(SPECIES_EXT)]
        for s in wp.Species:
            if wanted in (s['name'], s['id']) or base == s['name']:
                chosen = s
                break
        if chosen is None:
            names = ', '.join(s['name'] for s in wp.Species)
            raise Exception(f"Species '{wanted}' is not in the population "
                            f"(species: {names}).")
    return os.path.join(os.path.dirname(populationFile), chosen['path'])


def species_sibling(speciesFile, suffix):
    """ Path of a file of a species, next to its .species file and named
    after it: <Name>.species -> <Name><suffix> (e.g. '_mask.mrc'). """
    if not speciesFile.endswith(SPECIES_EXT):
        raise Exception(f"Not a species file: {speciesFile}")
    return speciesFile[:-len(SPECIES_EXT)] + suffix


def particles_file(speciesFile):
    """ Path of the particles STAR file of a species. """
    return species_sibling(speciesFile, '_particles.star')


def species_params(speciesFile):
    """ The parameters of a .species file ({name: value}), for example
    Name, DiameterAngstrom, Symmetry and PixelSize. """
    root = ET.parse(speciesFile).getroot()
    return {p.get('Name'): p.get('Value') for p in root.iter('Param')}


def species_pixel_sizes(population):
    """ Return {species name: pixel size} of a WarpPopulation. """
    return {s['name']: float(population.getSpecies(s['name'])['PixelSize'])
            for s in population.Species}


def source_tilt_series(sourceFile):
    """ Names of the tilt series (or frame series) listed in a .source
    file, as M writes them (e.g. 'TS_45.tomostar'). """
    root = ET.parse(sourceFile).getroot()
    return {f.get('Name') for f in root.iter('File') if f.get('Name')}


def population_tilt_series(population):
    """ Return {tilt series name: [source names]} of a WarpPopulation. """
    sources = {}
    for source in population.Sources:
        name = source['name']
        for ts in source_tilt_series(population.getSource(name)):
            sources.setdefault(ts, []).append(name)
    return sources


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
