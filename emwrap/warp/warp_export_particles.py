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
import shutil
from collections import defaultdict, Counter, namedtuple

from emtools.utils import Color
from emtools.metadata import StarFile, Table, RelionStar
from emtools.jobs import Batch, Args

from .warp import WarpBasePipeline
from . import m_species
from . import relion_convert


WARP_TOMOGRAM_REQUIRED_COLUMNS = [
    'wrpTomostar',
    'rlnTomoReconstructedTomogram',
    'rlnTomoTiltSeriesPixelSize',
]

WARP_PARTICLE_OPTIONAL_COLUMNS = [
    'rlnAngleRot', 'rlnAngleTilt', 'rlnAnglePsi',
    'rlnLCCmax', 'rlnCutOff', 'rlnSearchStd',
    'rlnOriginXAngst', 'rlnOriginYAngst', 'rlnOriginZAngst',
]

WARP_COORD_COLUMNS = [
    'rlnCoordinateX', 'rlnCoordinateY', 'rlnCoordinateZ',
]

RELION5_CENTERED_COORD_COLUMNS = [
    'rlnCenteredCoordinateXAngst',
    'rlnCenteredCoordinateYAngst',
    'rlnCenteredCoordinateZAngst',
]

UNUSED_WARP_OUTPUTS = [
    'tomograms.star',
    'particles_tomograms.star',
    'dummy_tiltseries.mrc',
    'dummy_tiltseries.mrcs',
]


# Folder of the job with one folder per source of the population, when the
# particles of several sources are exported
SOURCES = 'sources'

# One run of ts_export_particles. From coordinates the job has one, in its
# folder, with the Warp folder of the input tomograms. From an M population
# it has one per source with input tomograms (a source is a Warp folder with
# its own settings and tilt series, the ones refined by M): in the job
# folder when it is one source, else each in sources/<name>.
#   source: name of the source of the population ('' from coordinates)
#   folder: folder of the run in the job ('' for the job folder)
#   warpFolder: Warp folder with the tilt series to export from
#   tomoNames: tilt series of the run (None: all the input ones)
ExportRun = namedtuple('ExportRun',
                       ['source', 'folder', 'warpFolder', 'tomoNames'])


def merge_particles_stars(starFiles, outputStar):
    """ Join in 'outputStar' the particles STAR files of the runs of an
    export: the tables of the first one, with the optics groups and the
    particles of all. Every run numbers its optics groups from 1, so they
    are numbered again in the order of the files and named after their
    number. Returns the number of particles. """
    first = None
    optics = particles = None
    for starFile in starFiles:
        tables = StarFile.getTablesDict(starFile, guessType=False)
        if first is None:
            first = tables
        groups = {}
        if (table := tables.get('optics')) is not None:
            if optics is None:
                optics = Table(table.getColumnNames())
            for row in table:
                values = row._asdict()
                newId = len(optics) + 1
                groups[str(values['rlnOpticsGroup'])] = newId
                values['rlnOpticsGroup'] = newId
                if 'rlnOpticsGroupName' in values:
                    values['rlnOpticsGroupName'] = f'opticsGroup{newId}'
                optics.addRowValues(**values)
        table = tables.get('particles')
        if table is None:
            raise Exception(f"No particles table in {starFile}")
        if particles is None:
            particles = Table(table.getColumnNames())
        elif table.getColumnNames() != particles.getColumnNames():
            raise Exception(
                f"The particles of {starFile} do not have the columns of "
                f"{starFiles[0]}: {table.getColumnNames()}")
        for row in table:
            values = row._asdict()
            if groups:
                values['rlnOpticsGroup'] = groups[str(values['rlnOpticsGroup'])]
            particles.addRowValues(**values)

    merged = {'optics': optics, 'particles': particles}
    with StarFile(outputStar, 'w') as sfOut:
        sfOut.writeTimeStamp()
        for name, table in first.items():
            table = merged.get(name, table)
            sfOut.writeTable(name, table, computeFormat='right',
                             singleRow=len(table) == 1)
    return len(particles)


def particles_cs_by_tomogram(opticsTable, particlesTable):
    """ {rlnTomoName: spherical aberration} of the exported particles, from
    the optics group of the particles of each tomogram.

    Warp writes in the optics table the Cs of each tilt series, which is not
    the nominal one after M refined it (MCore --ctf_cs). Relion requires the
    tomograms table to have the same value (validateParticleOptics).
    """
    groupCs = {str(row.rlnOpticsGroup): float(row.rlnSphericalAberration)
               for row in opticsTable or []
               if hasattr(row, 'rlnSphericalAberration')}
    tomoCs = {}
    for row in particlesTable or []:
        cs = groupCs.get(str(getattr(row, 'rlnOpticsGroup', '')))
        if cs is None:
            continue
        if tomoCs.setdefault(row.rlnTomoName, cs) != cs:
            raise Exception(
                f"The particles of tomogram {row.rlnTomoName} have optics "
                f"groups with different spherical aberration.")
    return tomoCs


class WarpExportParticles(WarpBasePipeline):
    """Export 2D or 3D particle stacks from Warp tilt-series data."""
    name = 'emw-warp-export'

    def prerun(self):
        self._inputOptimisationSetRow = None
        self._inputTomogramsStar = None
        self._exportedParticleLookup = {}
        self._tomoLookup = {}
        self._speciesTable = None
        self._runs = None

        if not self._register_output_only():
            self._export()
        else:
            self.log("Registering output only, skipping job execution.")

        self._output()

    def _export(self):
        tomoTable, particlesStar = self._resolveInputs()

        self.log(f"Input tomograms: {Color.bold(self._inputTomogramsStar)}")
        self.log(f"Input particles: {Color.bold(particlesStar)}")
        self.log(f"Total input tomograms: {Color.green(len(tomoTable))}")

        particlesTable = self._readParticlesTable(particlesStar)
        self.log(f"Input number of particles: {Color.green(len(particlesTable))}")
        self.writeInfo()

        self._tomoLookup = self._buildTomoLookup(tomoTable)
        self._exportedParticleLookup = {}
        exported = list(self._iterExportedParticles(particlesTable, tomoTable))
        runs, total_pts, total_tomograms = [], 0, 0
        for run in self._exportRuns(tomoTable):
            pts, tomograms = self._buildAllCoordinates(exported, run)
            if pts:
                runs.append(run)
                total_pts += pts
                total_tomograms += tomograms
            if run.source:
                self.log(f"Source {Color.green(run.source)}: {pts} particles "
                         f"from {tomograms} tomograms")
        if total_pts == 0:
            raise Exception("No particles left to export after filtering.")
        self.log(f"Exporting {Color.green(total_pts)} particles "
                 f"from {Color.green(total_tomograms)} tomograms")

        batches = []
        for run in runs:
            # Import inputs except tomostar, that might come from a different folder
            self._importInputs(run.warpFolder, keys=['fs', 'fss', 'ts', 'tss'],
                               dest=self._runPath(run) if run.folder else None)
            self.mkdir(run.folder, 'Particles')
            batch = Batch(id=f'{self.name}_{run.source}' if run.folder else self.name,
                          path=self._runPath(run))
            batches.append(batch)
            if self._populationInput():
                # Before the exports, so that a tilt series that can not be
                # written for RELION stops the job at the start
                self._writeRefinedTiltSeries(batch, exported, run)
        if self._populationInput():
            self._joinRefinedTiltSeries(runs)

        for run, batch in zip(runs, batches):
            self._exportRun(run, batch)

    def _exportRun(self, run, batch):
        """ Run ts_export_particles on the coordinates of a run, in its
        folder. """
        subargs = self.get_subargs("ts_export_particles")
        outStar = "particles.star"
        args = Args({
            'WarpTools': "ts_export_particles",
            "--settings": self.TSS,
        })
        args.update(subargs)
        args.update({
            "--input_star": "all_coordinates.star",
            "--coords_angpix": self._coordsPixelSize(run),
            "--output_star": outStar,
            "--output_processing": "Particles",
            f"--{self._args['ts_export_type']}": ""  # 2d or 3d
        })
        if self.gpuList:
            args['--device_list'] = self.gpuList

        self.log("Running ts_export_particles"
                 + (f" (source {Color.green(run.source)})." if run.folder else "."))
        self.batch_execute('ts_export_particles', batch, args)

    def _output(self):
        """Output the results."""
        self.log("Generating output files.")
        batch = Batch(id=self.name, path=self.path)

        ptsFn = self.join('particles.star')
        iosFn = self.join('optimisation_set.star')

        tomoTable, _ = self._resolveInputs()
        runs = self._exportRuns(tomoTable)
        runStars = []
        for run in runs:
            # Rename Warp output STAR files that use the particles_ prefix
            for suffix in ['optimisation_set', 'particles']:
                fn = self._runPath(run, f'particles_{suffix}.star')
                if os.path.exists(fn):
                    os.rename(fn, self._runPath(run, f'{suffix}.star'))

            runFn = self._runPath(run, 'particles.star')
            if os.path.exists(runFn):
                ptsTable = StarFile.getTableFromFile('particles', runFn)
                if ptsTable and len(ptsTable):
                    self._postprocessParticlesStar(runFn, run)
                    runStars.append(runFn)
                else:
                    self.log(
                        f"WARNING: {self._runLabel(run)}particles.star has an "
                        f"empty particles table; skipping post-processing. "
                        f"Check input coordinates and Warp export logs."
                    )
            self._removeUnusedWarpOutputs(run)

        if any(run.folder for run in runs) and runStars:
            # One particles.star for the job, with the particles of every source
            n = merge_particles_stars(runStars, ptsFn)
            self.log(f"Particles of {Color.green(len(runStars))} sources joined "
                     f"in {Color.cyan(ptsFn)}: {Color.green(n)}")

        self._writeFilteredTomogramsStar()
        self._writeOptimisationSet()

        outputNodes = [[iosFn, 'TomogramGroupMetadata.star.relion.tomo.particles']]
        self.writeRelionOutputNodes(outputNodes)
        self.updateBatchInfo(batch)

    @staticmethod
    def _normalizeTomoName(name):
        base = os.path.basename(str(name))
        if base.endswith('.tomostar'):
            return base[:-len('.tomostar')]
        return base

    def _validateTomogramsStar(self, tomoStar):
        if not self.project.exists(tomoStar):
            raise Exception(f"Input tomograms STAR file not found: {tomoStar}")

        tomoTable = StarFile.getTableFromFile('global', self.project.join(tomoStar))
        if not tomoTable:
            raise Exception(f"Could not read 'global' table from {tomoStar}")

        columns = tomoTable.getColumnNames()
        if 'rlnCoordinatesMetadata' in columns:
            raise Exception(
                f"{tomoStar} looks like a PyTom tomograms.star file. "
                "Expected tomograms.star from a Warp reconstruction run."
            )

        missing = [c for c in WARP_TOMOGRAM_REQUIRED_COLUMNS if c not in columns]
        if missing:
            raise Exception(
                f"{tomoStar} is missing required Warp reconstruction columns: "
                f"{missing}"
            )
        return tomoTable

    ORIGIN_COORDINATES, ORIGIN_POPULATION = '0', '1'

    def _populationInput(self):
        """ Population file given to export the particles of an M species
        (with the poses and the tilt series refined by M), or '' when the
        particles come from coordinates ('particles_origin', also when it
        is not given: a population left in its field is not used).
        """
        population = str(self._args.get('input_population', '') or '').strip()
        origin = str(self._args.get('particles_origin', '') or '').strip()
        if origin != self.ORIGIN_POPULATION:
            return ''
        if not population:
            raise Exception("Missing required parameter 'input_population' "
                            "(M population).")
        return population

    def _populationSpeciesParticles(self):
        """ Project path of the particles file of the input species. """
        population = self._populationInput()
        if not self.project.exists(population):
            raise Exception(f"Input population not found: {population}")
        speciesFile = m_species.species_file(
            self.project.join(population), self._args.get('input_species', ''))
        ptsFile = m_species.particles_file(speciesFile)
        if not os.path.exists(ptsFile):
            raise Exception(f"Particles of the species not found: {ptsFile}")
        return self.toProjectPath(ptsFile)

    def _exportRuns(self, tomoTable):
        """ The runs of ts_export_particles of the job (see ExportRun).

        From an M population, one per source that holds input tomograms:
        the particles of each are exported from its tilt series as refined
        by M, not from the ones of the reconstruction. """
        if self._runs is not None:
            return self._runs

        population = self._populationInput()
        if not population:
            warpPath = self.project.join(tomoTable[0].wrpTomostar)
            warpFolder = os.path.dirname(os.path.dirname(warpPath))
            self._runs = [ExportRun('', '', warpFolder, None)]
            return self._runs

        wanted = {self._normalizeTomoName(row.wrpTomostar) for row in tomoTable}
        sources = m_species.population_sources(self.project.join(population))
        bySource = m_species.tilt_series_by_source(sources, wanted)
        if not bySource:
            raise Exception(
                f"None of the tilt series of {self._inputTomogramsStar} is "
                f"in a source of the population {population} "
                f"(sources: {', '.join(sources) or 'none with tilt series'}).")
        for name, names in bySource.items():
            self.log(f"Population source {Color.green(name)}: "
                     f"{len(names)} of {len(wanted)} input tomograms")
        several = len(bySource) > 1
        self._runs = [
            ExportRun(name, os.path.join(SOURCES, name) if several else '',
                      sources[name], names)
            for name, names in bySource.items()]
        return self._runs

    def _runPath(self, run, *paths):
        """ Path of the folder of a run, or of a file in it. """
        return self.join(run.folder, *paths) if run.folder or paths else self.path

    @staticmethod
    def _runLabel(run):
        """ Start of a message about a run that is not the whole job. """
        return f"source {run.source}: " if run.folder else ''

    @staticmethod
    def _inRun(run, tomoKey):
        return run.tomoNames is None or tomoKey in run.tomoNames

    def _coordsPixelSize(self, run):
        """ Pixel size (A) of the coordinates given to Warp for a run
        (--coords_angpix): the one of its first input tomogram. Warp takes
        one value for all the particles of a run, so the coordinates in
        tomograms with another pixel size are converted to this one (see
        _buildAllCoordinates). """
        firstRow = next(row for key, row in self._tomoLookup.items()
                        if self._inRun(run, key))
        return RelionStar.getTomoPixelSize(firstRow)

    def _readSpeciesParticlesTable(self, particlesStar):
        """ Particles of the M species in the input tomograms, as a table
        with rlnTomoName, rlnCoordinateX/Y/Z (pixels of the tomogram) and
        the angles. M stores the positions in Angstroms from the corner of
        the tomogram, the same origin as Warp's pixel coordinates. """
        if self._speciesTable is not None:
            return self._speciesTable
        tomoTable = self._validateTomogramsStar(self._inputTomogramsStar)
        tomoLookup = self._buildTomoLookup(tomoTable)
        runs = self._exportRuns(tomoTable)
        species = m_species.SpeciesParticles(self.project.join(particlesStar))
        table = Table(['rlnTomoName'] + WARP_COORD_COLUMNS
                      + ['rlnAngleRot', 'rlnAngleTilt', 'rlnAnglePsi'])
        noSource = Counter()
        for _i, name, xyz, angles, _subset in species.rows():
            name = self._normalizeTomoName(name)
            tomoRow = tomoLookup.get(name)
            if tomoRow is None:
                continue  # not one of the input tomograms
            if not any(self._inRun(run, name) for run in runs):
                # Without the tilt series refined by M to export from
                noSource[name] += 1
                continue
            ps = RelionStar.getTomoPixelSize(tomoRow)
            table.addRowValues(
                rlnTomoName=tomoRow.rlnTomoName,
                rlnCoordinateX=xyz[0] / ps, rlnCoordinateY=xyz[1] / ps,
                rlnCoordinateZ=xyz[2] / ps,
                rlnAngleRot=angles[0], rlnAngleTilt=angles[1],
                rlnAnglePsi=angles[2])
        self.log(f"Species particles in the input tomograms: "
                 f"{Color.green(len(table))} of {len(species)} "
                 f"({species.samples} temporal sample(s))")
        if noSource:
            self.log(f"WARNING: {sum(noSource.values())} particles of "
                     f"{len(noSource)} input tomograms are not exported: "
                     f"their tilt series are in no source of the "
                     f"population, e.g. {', '.join(sorted(noSource)[:3])}")
        self._speciesTable = table
        return table

    def _resolveCoordinatesInput(self):
        """Resolve coordinates input to particles STAR and optional linked tomograms."""
        if self._populationInput():
            return self._populationSpeciesParticles(), None, None

        inCoords = self._args.get('input_coordinates', '')
        if not inCoords:
            raise Exception("Missing required parameter 'input_coordinates'.")

        if not self.project.exists(inCoords):
            raise Exception(f"Input coordinates STAR file not found: {inCoords}")

        absCoords = self.project.join(inCoords)
        if RelionStar.isTomoOptimisationSet(absCoords):
            row = RelionStar.readTomoOptimisationSet(absCoords)[0]
            particlesStar = row.rlnTomoParticlesFile
            if not self.project.exists(particlesStar):
                raise Exception(
                    f"Particles STAR file '{particlesStar}' referenced in "
                    f"{inCoords} was not found."
                )

            optRow = row._asdict()
            tomogramsStar = optRow.get('rlnTomoTomogramsFile') or ''
            if tomogramsStar and not self.project.exists(tomogramsStar):
                raise Exception(
                    f"Tomograms STAR file '{tomogramsStar}' referenced in "
                    f"{inCoords} was not found."
                )
            return particlesStar, optRow, tomogramsStar or None

        if RelionStar.isTomoParticles(absCoords):
            return inCoords, None, None

        raise Exception(
            f"{inCoords} is not a compliant tomography optimisation_set or "
            "particles STAR file."
        )

    def _ensureInputsResolved(self):
        if self._inputTomogramsStar is None:
            self._resolveInputs()

    def _resolveInputs(self):
        particlesStar, optRow, _tomogramsFromOpt = self._resolveCoordinatesInput()
        self._inputOptimisationSetRow = optRow

        tomogramsStar = self._args.get('input_tomograms', '')
        if not tomogramsStar:
            raise Exception(
                "Missing required parameter 'input_tomograms'. "
                "Provide tomograms.star from a Warp Reconstruction (emw-warp-reconstruct) job."
            )
        self._inputTomogramsStar = tomogramsStar

        tomoTable = self._validateTomogramsStar(self._inputTomogramsStar)
        return tomoTable, particlesStar

    def _readParticlesTable(self, particlesStar):
        if self._populationInput():
            return self._readSpeciesParticlesTable(particlesStar)
        absPath = self.project.join(particlesStar)
        if not RelionStar.isTomoParticles(absPath):
            raise Exception(
                f"Particles STAR file {particlesStar} is not a compliant "
                "tomography particles STAR file."
            )
        return RelionStar.readTomoParticles(absPath)

    def _buildTomoLookup(self, tomoTable):
        lookup = {}
        for row in tomoTable:
            lookup[self._normalizeTomoName(row.rlnTomoName)] = row
        return lookup

    def _reconstructedTomoSize(self, tomoRow, axis):
        """Return reconstructed tomogram size in pixels along X/Y/Z."""
        return float(getattr(tomoRow, axis)) / RelionStar.getTomoBinning(tomoRow)

    def _centeredAngstToPixel(self, centeredAngst, tomoRow, axis):
        """Convert Relion centered Angstrom coords to Warp pixel coordinates.

        Coordinates must refer to the binned reconstructed tomogram grid
        (rlnTomoSize / binning), not the unbinned tomogram dimensions.
        """
        return centeredAngst / RelionStar.getTomoPixelSize(tomoRow) + self._reconstructedTomoSize(tomoRow, axis) / 2

    def _pixelToCenteredAngst(self, pixel, tomoRow, axis):
        """Convert Warp pixel coordinates back to Relion centered Angstrom coords."""
        return (float(pixel) - self._reconstructedTomoSize(tomoRow, axis) / 2) * RelionStar.getTomoPixelSize(tomoRow)

    def _inputCenteredCoords(self, inputRow, tomoRow):
        """Return Relion 5 centered Angstrom coordinates from an input particle row."""
        if 'rlnCenteredCoordinateXAngst' in inputRow:
            return {
                col: inputRow[col]
                for col in RELION5_CENTERED_COORD_COLUMNS
            }
        return {
            'rlnCenteredCoordinateXAngst': self._pixelToCenteredAngst(
                inputRow['rlnCoordinateX'], tomoRow, 'rlnTomoSizeX'),
            'rlnCenteredCoordinateYAngst': self._pixelToCenteredAngst(
                inputRow['rlnCoordinateY'], tomoRow, 'rlnTomoSizeY'),
            'rlnCenteredCoordinateZAngst': self._pixelToCenteredAngst(
                inputRow['rlnCoordinateZ'], tomoRow, 'rlnTomoSizeZ'),
        }

    def _particleToWarpRow(self, row, tomoRow):
        """Build a Warp-compatible particle row.

        Warp ts_export_particles requires rlnCoordinateX/Y/Z in pixel units at
        --coords_angpix. Relion 5 rlnCenteredCoordinate*Angst values are
        converted to the reconstructed tomogram pixel grid.
        """
        values = row._asdict()

        if 'rlnCenteredCoordinateXAngst' in values:
            x = self._centeredAngstToPixel(float(values['rlnCenteredCoordinateXAngst']),
                                           tomoRow, 'rlnTomoSizeX')
            y = self._centeredAngstToPixel(float(values['rlnCenteredCoordinateYAngst']),
                                           tomoRow, 'rlnTomoSizeY')
            z = self._centeredAngstToPixel(float(values['rlnCenteredCoordinateZAngst']),
                                           tomoRow, 'rlnTomoSizeZ')
        elif 'rlnCoordinateX' in values:
            x = float(values['rlnCoordinateX'])
            y = float(values['rlnCoordinateY'])
            z = float(values['rlnCoordinateZ'])
        else:
            raise Exception(
                "Particles STAR file must contain either rlnCoordinateX/Y/Z or "
                "rlnCenteredCoordinateXAngst/YAngst/ZAngst columns."
            )

        warpRow = {
            'rlnCoordinateX': x,
            'rlnCoordinateY': y,
            'rlnCoordinateZ': z,
            'rlnTomoName': os.path.basename(tomoRow.wrpTomostar),
        }
        for col in WARP_PARTICLE_OPTIONAL_COLUMNS:
            if col in values:
                warpRow[col] = values[col]
        return warpRow

    def _iterExportedParticles(self, particlesTable, tomoTable):
        """Yield particles that will be exported, in Warp export order."""
        particlesMin = int(self._args['filters.particles_min'])
        particlesMax = int(self._args['filters.particles_max'])
        tomoLookup = self._buildTomoLookup(tomoTable)
        byTomo = defaultdict(list)
        missingLogged = set()

        for row in particlesTable:
            tomoKey = self._normalizeTomoName(row.rlnTomoName)
            if tomoKey not in tomoLookup:
                if tomoKey not in missingLogged:
                    self.log(
                        f"Ignoring particles with missing rlnTomoName: {row.rlnTomoName}"
                    )
                    missingLogged.add(tomoKey)
                continue
            byTomo[tomoKey].append(row)

        particleIds = defaultdict(int)
        for tomoKey, rows in byTomo.items():
            n = len(rows)
            if n < particlesMin or n > particlesMax:
                self.log(f"Skipping tomogram {tomoKey} with {n} particles")
                continue

            tomoRow = tomoLookup[tomoKey]
            for row in rows:
                particleIds[tomoKey] += 1
                yield tomoKey, tomoRow, row, particleIds[tomoKey]

    def _ensureExportedParticleLookup(self):
        """Build input-particle lookup keyed by (tomoName, particleId)."""
        if self._exportedParticleLookup:
            return

        tomoTable, particlesStar = self._resolveInputs()
        particlesTable = self._readParticlesTable(particlesStar)
        self._tomoLookup = self._buildTomoLookup(tomoTable)

        for tomoKey, tomoRow, row, particleId in self._iterExportedParticles(
                particlesTable, tomoTable):
            self._exportedParticleLookup[(tomoKey, particleId)] = row._asdict()

    def _buildAllCoordinates(self, exported, run):
        """ Build the Warp input coordinates of a run, from the particles to
        export (as _iterExportedParticles gives them), and copy the tomostar
        files it needs, in its folder. Nothing is left for a run without
        particles. Returns (number of particles, number of tomograms). """
        os.makedirs(self._runPath(run), exist_ok=True)
        outStarFile = self._runPath(run, 'all_coordinates.star')

        totalPts = 0
        totalTomograms = 0
        outTM = self._runPath(run, self.TM)
        copiedTomostars = set()
        currentTomo = None
        # Warp reads the coordinates of the run at one pixel size
        coordsPs = None
        scale = 1
        otherPs = set()

        with StarFile(outStarFile, 'w') as sfOut:
            newTable = None

            for tomoKey, tomoRow, row, particleId in exported:
                if not self._inRun(run, tomoKey):
                    continue
                if tomoKey != currentTomo:
                    currentTomo = tomoKey
                    totalTomograms += 1
                    os.makedirs(outTM, exist_ok=True)
                    tomostar = self.project.join(tomoRow.wrpTomostar)
                    if tomostar not in copiedTomostars:
                        dst = os.path.join(outTM, os.path.basename(tomostar))
                        if not os.path.exists(dst):
                            shutil.copy(tomostar, dst)
                        copiedTomostars.add(tomostar)
                    tomoPs = RelionStar.getTomoPixelSize(tomoRow)
                    if coordsPs is None:
                        coordsPs = self._coordsPixelSize(run)
                    scale = tomoPs / coordsPs
                    if abs(scale - 1) > 1e-6:
                        otherPs.add(round(tomoPs, 4))
                    else:
                        scale = 1

                self._exportedParticleLookup[(tomoKey, particleId)] = row._asdict()
                warpRow = self._particleToWarpRow(row, tomoRow)
                if scale != 1:
                    # From the pixels of its tomogram to the ones Warp reads
                    for col in WARP_COORD_COLUMNS:
                        warpRow[col] *= scale
                if newTable is None:
                    newTable = Table(list(warpRow.keys()))
                    sfOut.writeTimeStamp()
                    sfOut.writeHeader('particles', newTable)
                sfOut.writeRowValues(warpRow)
                totalPts += 1

        if totalPts == 0:
            os.remove(outStarFile)
            if run.folder and not os.listdir(self._runPath(run)):
                os.rmdir(self._runPath(run))
        else:
            self.log(f"Written star file: {Color.bold(outStarFile)}")
            if otherPs:
                self.log(f"{self._runLabel(run)}tomograms with other pixel "
                         f"sizes ({', '.join(map(str, sorted(otherPs)))} A/px): "
                         f"the coordinates of their particles were converted "
                         f"to the {round(coordsPs, 4)} A/px given to Warp")
        return totalPts, totalTomograms

    def _collectExportedTomoNames(self, particlesTable, tomoTable):
        """Return normalized tomogram names kept after the particle-count filter."""
        return {
            tomoKey
            for tomoKey, _tomoRow, _row, _particleId in self._iterExportedParticles(
                particlesTable, tomoTable)
        }

    def _writeRefinedTiltSeries(self, batch, exported, run):
        """ Write the tilt series of a run with particles to export as M
        refined them (image warp and defocus of every tilt), in the RELION
        data model: tomograms.star will point to them, not to the ones of
        the input. They are written in the folder of the run. """
        names = {tomoKey for tomoKey, _tomoRow, _row, _particleId in exported
                 if self._inRun(run, tomoKey)}
        self.log(f"Writing the tilt series refined by M in the RELION data "
                 f"model{f' (source {run.source})' if run.folder else ''}.")
        relion_convert.write_refined_tilt_series(
            self, batch, self._runPath(run, self.TS),
            self.project.join(self._inputTomogramsStar), names)

    def _joinRefinedTiltSeries(self, runs):
        """ With several sources, one list of the tilt series refined by M
        in the job folder (each source wrote its own in its folder). """
        if any(run.folder for run in runs):
            relion_convert.join_refined_tilt_series(
                [self._runPath(run, relion_convert.REFINED_STAR) for run in runs],
                self.join(relion_convert.REFINED_STAR))

    def _refinedTiltSeries(self):
        """ Columns of tomograms.star of the tilt series refined by M (see
        relion_convert.refined_tilt_series), if they were written. """
        if not self._populationInput():
            return {}
        return relion_convert.refined_tilt_series(
            self.join(relion_convert.REFINED_STAR))

    def _writeFilteredTomogramsStar(self):
        """Write tomograms.star subset for tomograms that passed the particle filter."""
        self._ensureInputsResolved()
        tomoTable, particlesStar = self._resolveInputs()
        particlesTable = self._readParticlesTable(particlesStar)
        subsetNames = self._collectExportedTomoNames(particlesTable, tomoTable)

        inputStar = self.project.join(self._inputTomogramsStar)
        inputTable = StarFile.getTableFromFile('global', inputStar)
        if not inputTable:
            raise Exception(
                f"Could not read 'global' table from {self._inputTomogramsStar}"
            )

        # Spherical aberration that Warp wrote for the particles of each
        # tomogram: not the one of the input after M refined it
        tomoCs = self._exportedCs()
        refinedCs = 0
        # Tilt series as refined by M (export from an M population)
        refined = self._refinedTiltSeries()
        filtered = Table(relion_convert.refined_columns(
            inputTable.getColumnNames(), refined))
        for row in inputTable:
            name = self._normalizeTomoName(row.rlnTomoName)
            if name in subsetNames:
                values = row._asdict()
                cs = tomoCs.get(name)
                if (cs is not None and hasattr(row, 'rlnSphericalAberration')
                        and abs(cs - float(row.rlnSphericalAberration)) > 1e-4):
                    values['rlnSphericalAberration'] = cs
                    refinedCs += 1
                if refined:
                    if name not in refined:
                        raise Exception(
                            f"Tilt series {name} was not written as refined "
                            f"by M ({relion_convert.REFINED_STAR}).")
                    values.update(refined[name])
                filtered.addRowValues(**values)
        if refinedCs:
            self.log(f"Spherical aberration of {Color.green(refinedCs)} "
                     f"tomograms set to the one of their exported particles "
                     f"(refined by M).")
        if refined:
            self.log(f"Tilt series of {Color.green(len(filtered))} tomograms "
                     f"described as refined by M (image warp and defocus).")

        if not len(filtered):
            raise Exception(
                "No tomograms from the input tomograms.star matched tomograms "
                "with exported particles."
            )

        outputStar = self.join('tomograms.star')
        self.log(
            f"Writing {Color.green(len(filtered))} / "
            f"{Color.bold(len(inputTable))} tomograms to {Color.cyan(outputStar)}"
        )

        with StarFile(inputStar) as sfIn:
            tableNames = sfIn.getTableNames()

        with StarFile(outputStar, 'w') as sfOut:
            sfOut.writeTable('global', filtered, computeFormat='left', timeStamp=True)
            for tableName in tableNames:
                if tableName == 'global':
                    continue
                if self._normalizeTomoName(tableName) not in subsetNames:
                    continue
                table = StarFile.getTableFromFile(tableName, inputStar)
                sfOut.writeTable(tableName, table, computeFormat='left')

        return outputStar

    def _exportedCs(self):
        """ {normalized tomogram name: Cs} of the exported particles. """
        ptsFn = self.join('particles.star')
        if not os.path.exists(ptsFn):
            return {}
        tables = StarFile.getTablesDict(ptsFn)
        tomoCs = particles_cs_by_tomogram(
            tables.get('optics'), tables.get('particles'))
        return {self._normalizeTomoName(n): cs for n, cs in tomoCs.items()}

    def _writeOptimisationSet(self):
        iosFn = self.join('optimisation_set.star')

        self._ensureInputsResolved()

        if self._inputOptimisationSetRow:
            values = dict(self._inputOptimisationSetRow)
        else:
            values = {}

        values['rlnTomoParticlesFile'] = self.fixOutputPath('particles.star')
        values['rlnTomoTomogramsFile'] = self.fixOutputPath('tomograms.star')

        with StarFile(iosFn, 'w') as sf:
            sf.writeTable('optimisation_set', Table.fromDict(values), timeStamp=True)

    def _inputTomoTiltSeriesPixelSize(self):
        """Return the tilt-series pixel size from input tomograms.star."""
        self._ensureInputsResolved()
        tomoTable, _ = self._resolveInputs()
        values = {float(row.rlnTomoTiltSeriesPixelSize) for row in tomoTable}
        if len(values) > 1:
            self.log(
                "WARNING: input tomograms have multiple "
                f"rlnTomoTiltSeriesPixelSize values: {sorted(values)}; "
                f"using {min(values)}"
            )
        return next(iter(values))

    def _fixTomoTiltSeriesPixelSizeTable(self, table):
        """Correct rlnTomoTiltSeriesPixelSize in Warp STAR tables.

        Some Warp versions (e.g. 2.0.0-dev040) write the particle or
        tomogram pixel size into rlnTomoTiltSeriesPixelSize. Use the input
        tomograms.star as the source of truth.
        """
        col = 'rlnTomoTiltSeriesPixelSize'
        if col not in table.getColumnNames():
            return table

        correctPs = self._inputTomoTiltSeriesPixelSize()
        newTable = Table(table.getColumnNames())
        for row in table:
            rowDict = row._asdict()
            current = float(rowDict[col])
            if current != correctPs:
                self.log(
                    f"Correcting {col} from {current} to {correctPs} "
                    f"(Warp ts_export_particles regression)"
                )
                rowDict[col] = correctPs
            newTable.addRowValues(**rowDict)
        return newTable

    def _particlesOutputColumns(self, warpColumns):
        """Build output column order with Relion 5 centered coordinates."""
        outputColumns = []
        centeredAdded = False
        for col in warpColumns:
            if col in WARP_COORD_COLUMNS:
                continue
            outputColumns.append(col)
            if col == 'rlnTomoName' and not centeredAdded:
                outputColumns.extend(RELION5_CENTERED_COORD_COLUMNS)
                centeredAdded = True
        if not centeredAdded:
            outputColumns.extend(RELION5_CENTERED_COORD_COLUMNS)
        return outputColumns

    def _postprocessParticlesStar(self, ptsFn, run):
        """ Fix paths (Warp writes them from the folder of the run), tomogram
        names, and restore Relion 5 centered coordinates. """
        self._ensureExportedParticleLookup()
        pathLabels = ['rlnImageName', 'rlnCtfImage']
        starFnOut = ptsFn.replace('.star', '_fixed.star')

        with StarFile(ptsFn) as sf:
            with StarFile(starFnOut, 'w') as sfOut:
                sfOut.writeTimeStamp()
                for tn in sf.getTableNames():
                    table = sf.getTable(tn, guessType=False)

                    if tn == 'particles':
                        outputColumns = self._particlesOutputColumns(
                            table.getColumnNames()
                        )
                        newTable = Table(outputColumns)
                        for row in table:
                            rowDict = row._asdict()
                            tomoKey = self._normalizeTomoName(rowDict['rlnTomoName'])
                            rowDict['rlnTomoName'] = tomoKey

                            particleId = int(rowDict.get('rlnTomoParticleId', 0))
                            inputRow = self._exportedParticleLookup.get(
                                (tomoKey, particleId)
                            )
                            if inputRow:
                                tomoRow = self._tomoLookup[tomoKey]
                                rowDict.update(
                                    self._inputCenteredCoords(inputRow, tomoRow)
                                )
                            else:
                                self.log(
                                    f"WARNING: no input particle for "
                                    f"{tomoKey} particle {particleId}"
                                )

                            for col in WARP_COORD_COLUMNS:
                                rowDict.pop(col, None)
                            for label in pathLabels:
                                if label in rowDict:
                                    rowDict[label] = self._runPath(run, rowDict[label])

                            newTable.addRowValues(**rowDict)
                    else:
                        newTable = self._fixTomoTiltSeriesPixelSizeTable(table)

                    singleRow = len(newTable) == 1
                    sfOut.writeTable(
                        tn, newTable, computeFormat='right', singleRow=singleRow
                    )
        # Let's make a backup of the original particles.star file
        shutil.copy(ptsFn, ptsFn.replace('.star', '_original.star'))
        shutil.move(starFnOut, ptsFn)

    def _removeUnusedWarpOutputs(self, run):
        """ Remove the Warp outputs of a run that are not needed downstream:
        in the folder of a source, also its optimisation set (the one of
        the job is in the job folder). """
        unused = list(UNUSED_WARP_OUTPUTS)
        if run.folder:
            unused.append('optimisation_set.star')
        for fn in unused:
            path = self._runPath(run, fn)
            if os.path.exists(path):
                os.remove(path)
                self.log(f"Removed unused Warp output: "
                         f"{Color.bold(os.path.join(run.folder, fn))}")


if __name__ == '__main__':
    WarpExportParticles.main()
