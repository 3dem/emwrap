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
from collections import defaultdict, Counter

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

# RELION set as Warp writes it (particles, tilt series and their optimisation
# set), kept next to ours: its tilt series carry the alignment and the CTF
# used for the export (the ones refined by M, if the export is from M).
# Its tomograms star names dummy_tiltseries.mrc, which is kept for RELION.
WARP_SET_PREFIX = 'warp_'

UNUSED_WARP_OUTPUTS = [
    'tomograms.star',
    'particles_tomograms.star',
    'dummy_tiltseries.mrcs',
]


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
        self._source = None

        if not self._register_output_only():
            self._export()
        else:
            self.log("Registering output only, skipping job execution.")

        self._output()

    def _export(self):
        tomoTable, particlesStar = self._resolveInputs()
        firstRow = tomoTable[0]

        self.log(f"Input tomograms: {Color.bold(self._inputTomogramsStar)}")
        self.log(f"Input particles: {Color.bold(particlesStar)}")
        self.log(f"Total input tomograms: {Color.green(len(tomoTable))}")

        particlesTable = self._readParticlesTable(particlesStar)
        self.log(f"Input number of particles: {Color.green(len(particlesTable))}")
        self.writeInfo()

        warpPath = self.project.join(firstRow.wrpTomostar)
        warpFolder = os.path.dirname(os.path.dirname(warpPath))
        if self._populationInput():
            # Tilt series as refined by M, not the ones of the reconstruction
            warpFolder, _ = self._populationSource(tomoTable)

        total_pts, total_tomograms = self._buildAllCoordinates(particlesTable, tomoTable)
        self.log(f"Exporting {Color.green(total_pts)} particles "
                 f"from {Color.green(total_tomograms)} tomograms")

        # Import inputs except tomostar, that might come from a different folder
        self._importInputs(warpFolder, keys=['fs', 'fss', 'ts', 'tss'])
        self.mkdir('Particles')

        batch = Batch(id=self.name, path=self.path)
        if self._populationInput():
            # Before the export, so that a tilt series that can not be
            # written for RELION stops the job at the start
            self._writeRefinedTiltSeries(batch, particlesTable, tomoTable)

        subargs = self.get_subargs("ts_export_particles")
        outStar = "particles.star"
        args = Args({
            'WarpTools': "ts_export_particles",
            "--settings": self.TSS,
        })
        args.update(subargs)
        args.update({
            "--input_star": "all_coordinates.star",
            "--coords_angpix": RelionStar.getTomoPixelSize(firstRow),
            "--output_star": outStar,
            "--output_processing": "Particles",
            f"--{self._args['ts_export_type']}": ""  # 2d or 3d
        })
        if self.gpuList:
            args['--device_list'] = self.gpuList

        self.log("Running ts_export_particles.")
        self.batch_execute('ts_export_particles', batch, args)

    def _output(self):
        """Output the results."""
        self.log("Generating output files.")
        batch = Batch(id=self.name, path=self.path)

        # Rename Warp output STAR files that use the particles_ prefix
        for suffix in ['optimisation_set', 'particles']:
            fn = self.join(f'particles_{suffix}.star')
            if os.path.exists(fn):
                os.rename(fn, fn.replace('particles_', ''))

        ptsFn = self.join('particles.star')
        iosFn = self.join('optimisation_set.star')

        if os.path.exists(ptsFn):
            ptsTable = StarFile.getTableFromFile('particles', ptsFn)
            if ptsTable and len(ptsTable):
                self._postprocessParticlesStar(ptsFn)
            else:
                self.log(
                    "WARNING: particles.star has an empty particles table; "
                    "skipping post-processing. Check input coordinates and Warp export logs."
                )

        self._writeWarpRelionSet()

        self._removeUnusedWarpOutputs()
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

    def _populationSource(self, tomoTable):
        """ Source of the population that holds the input tomograms: its
        Warp folder (m/sources/<name>, with the tilt series refined by M)
        and the names of the input tilt series that it has. Only their
        particles are exported: a job exports from one Warp folder. """
        if self._source is None:
            wanted = {self._normalizeTomoName(row.wrpTomostar)
                      for row in tomoTable}
            try:
                name, folder, found = m_species.choose_source(
                    m_species.population_sources(
                        self.project.join(self._populationInput())), wanted)
            except Exception as e:
                raise Exception(
                    f"No source of the population {self._populationInput()} "
                    f"could be used for the tilt series of "
                    f"{self._inputTomogramsStar}: {e}") from e
            self.log(f"Population source: {Color.green(name)} "
                     f"({len(found)} of {len(wanted)} input tomograms)")
            self._source = (folder, found)
        return self._source

    def _readSpeciesParticlesTable(self, particlesStar):
        """ Particles of the M species in the input tomograms, as a table
        with rlnTomoName, rlnCoordinateX/Y/Z (pixels of the tomogram) and
        the angles. M stores the positions in Angstroms from the corner of
        the tomogram, the same origin as Warp's pixel coordinates. """
        if self._speciesTable is not None:
            return self._speciesTable
        tomoTable = self._validateTomogramsStar(self._inputTomogramsStar)
        tomoLookup = self._buildTomoLookup(tomoTable)
        _, inSource = self._populationSource(tomoTable)
        species = m_species.SpeciesParticles(self.project.join(particlesStar))
        table = Table(['rlnTomoName'] + WARP_COORD_COLUMNS
                      + ['rlnAngleRot', 'rlnAngleTilt', 'rlnAnglePsi'])
        otherSource = Counter()
        for _i, name, xyz, angles, _subset in species.rows():
            name = self._normalizeTomoName(name)
            tomoRow = tomoLookup.get(name)
            if tomoRow is None:
                continue  # not one of the input tomograms
            if name not in inSource:
                # Input tomogram of another source of the population: its
                # tilt series refined by M are not the ones of this export
                otherSource[name] += 1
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
        if otherSource:
            self.log(f"WARNING: {sum(otherSource.values())} particles of "
                     f"{len(otherSource)} input tomograms are not exported: "
                     f"their tilt series are in another source of the "
                     f"population (one job per source is needed), e.g. "
                     f"{', '.join(sorted(otherSource)[:3])}")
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
                "Provide tomograms.star from a Warp CTF/reconstruction (emw-warp-ctfrec) job."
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

    def _buildAllCoordinates(self, particlesTable, tomoTable):
        """Build Warp input coordinates and copy required tomostar files."""
        outStarFile = self.join('all_coordinates.star')
        self.log(f"Writing output star file: {Color.bold(outStarFile)}")
        self._tomoLookup = self._buildTomoLookup(tomoTable)
        self._exportedParticleLookup = {}

        totalPts = 0
        totalTomograms = 0
        outTM = self.mkdir(self.TM)
        copiedTomostars = set()
        currentTomo = None

        with StarFile(outStarFile, 'w') as sfOut:
            newTable = None

            for tomoKey, tomoRow, row, particleId in self._iterExportedParticles(
                    particlesTable, tomoTable):
                if tomoKey != currentTomo:
                    currentTomo = tomoKey
                    totalTomograms += 1
                    tomostar = self.project.join(tomoRow.wrpTomostar)
                    if tomostar not in copiedTomostars:
                        dst = os.path.join(outTM, os.path.basename(tomostar))
                        if not os.path.exists(dst):
                            shutil.copy(tomostar, dst)
                        copiedTomostars.add(tomostar)

                self._exportedParticleLookup[(tomoKey, particleId)] = row._asdict()
                warpRow = self._particleToWarpRow(row, tomoRow)
                if newTable is None:
                    newTable = Table(list(warpRow.keys()))
                    sfOut.writeTimeStamp()
                    sfOut.writeHeader('particles', newTable)
                sfOut.writeRowValues(warpRow)
                totalPts += 1

        if totalPts == 0:
            raise Exception("No particles left to export after filtering.")

        return totalPts, totalTomograms

    def _collectExportedTomoNames(self, particlesTable, tomoTable):
        """Return normalized tomogram names kept after the particle-count filter."""
        return {
            tomoKey
            for tomoKey, _tomoRow, _row, _particleId in self._iterExportedParticles(
                particlesTable, tomoTable)
        }

    def _writeRefinedTiltSeries(self, batch, particlesTable, tomoTable):
        """ Write the tilt series with particles to export as M refined them
        (image warp and defocus of every tilt), in the RELION data model:
        tomograms.star will point to them, not to the ones of the input. """
        names = self._collectExportedTomoNames(particlesTable, tomoTable)
        self.log("Writing the tilt series refined by M in the RELION data model.")
        relion_convert.write_refined_tilt_series(
            self, batch, self.join(self.TS),
            self.project.join(self._inputTomogramsStar), names)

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

    def _postprocessParticlesStar(self, ptsFn):
        """Fix paths, tomogram names, and restore Relion 5 centered coordinates."""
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
                                    rowDict[label] = self.join(rowDict[label])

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

    def _writeWarpRelionSet(self):
        """ Keep the RELION set written by Warp as warp_particles.star,
        warp_tomograms.star and warp_optimisation_set.star, only with the
        paths made relative to the project: none of the corrections of
        optimisation_set.star is applied to it (tomogram names, centered
        coordinates, rlnTomoTiltSeriesPixelSize). The tilt series of this set are
        described by Warp itself, with the alignment and CTF that it used to
        extract the particles (our tomograms.star describes the ones of the
        input tomograms or, from an M population, the ones refined by M
        written with relion_convert). Its coordinates and defocus refer to
        the volume defined in warp_tomograms.star, so the three files must
        be used together.
        """
        warpTomoFn = self.join('particles_tomograms.star')
        warpPtsFn = self.join('particles_original.star')
        if not (os.path.exists(warpTomoFn) and os.path.exists(warpPtsFn)):
            return

        def _out(name):
            return self.join(f'{WARP_SET_PREFIX}{name}.star')

        def _rewrite(fnIn, fnOut, pathLabels):
            with StarFile(fnIn) as sf, StarFile(fnOut, 'w') as sfOut:
                sfOut.writeTimeStamp()
                for tn in sf.getTableNames():
                    table = sf.getTable(tn, guessType=False)
                    labels = [c for c in pathLabels
                              if c in table.getColumnNames()]
                    newTable = Table(table.getColumnNames())
                    for row in table:
                        rowDict = row._asdict()
                        for label in labels:
                            rowDict[label] = self.join(rowDict[label])
                        newTable.addRowValues(**rowDict)
                    sfOut.writeTable(tn, newTable, computeFormat='right',
                                     singleRow=(tn == 'general'))

        _rewrite(warpPtsFn, _out('particles'), ['rlnImageName', 'rlnCtfImage'])
        _rewrite(warpTomoFn, _out('tomograms'), ['rlnTomoTiltSeriesName'])

        values = {'rlnTomoParticlesFile': _out('particles'),
                  'rlnTomoTomogramsFile': _out('tomograms')}
        with StarFile(_out('optimisation_set'), 'w') as sfOut:
            sfOut.writeTable('optimisation_set', Table.fromDict(values),
                             timeStamp=True)
        self.log(f"RELION set as written by Warp: "
                 f"{Color.bold(_out('optimisation_set'))}")

    def _removeUnusedWarpOutputs(self):
        """Remove Warp outputs that are not needed downstream."""
        for fn in UNUSED_WARP_OUTPUTS:
            path = self.join(fn)
            if os.path.exists(path):
                os.remove(path)
                self.log(f"Removed unused Warp output: {Color.bold(fn)}")


if __name__ == '__main__':
    WarpExportParticles.main()
