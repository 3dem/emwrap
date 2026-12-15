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
from collections import Counter

from emtools.utils import FolderManager, Color
from emtools.jobs import Args
from emtools.metadata import StarFile, Table

from .warp import WarpBasePipeline
from . import m_species
from . import relion_convert


def input_warp_folder(tomostars):
    """ Warp job folder of the tomostar files of a tomograms.star (its
    wrpTomostar column, project paths). All of them must be of one job.

    Returns:
        The folder (<job>/warp_tomostar/<name>.tomostar -> <job>).
    """
    folders = Counter(os.path.dirname(os.path.dirname(str(t)))
                      for t in tomostars if t)
    if not folders:
        raise Exception(
            "The CTF can only be taken from the input if it is the "
            "tomograms.star of a Warp reconstruction job (it has no "
            "wrpTomostar column to locate the tilt series): give tomograms "
            "or an M population, or estimate the CTF.")
    if len(folders) > 1:
        listing = ', '.join(f"{f} ({n})" for f, n in sorted(folders.items()))
        raise Exception(
            f"The input tomograms come from {len(folders)} Warp jobs: "
            f"{listing}. One job reconstructs the tilt series of one Warp "
            f"job: run one job per Warp job, with a subset of the tomograms.")
    return next(iter(folders))


def input_pixel_size(rows, join=None):
    """ Pixel size (A) of the tomograms of a tomograms.star, from its first
    row: the one in the header of the tomogram or, if it can not be read,
    binning times tilt-series pixel size (less exact: the binning is rounded).
    None if the row has neither (e.g. tilt series without tomograms).

    Args:
        join: function giving the full path of a project path.
    """
    for row in rows:
        tomogram = getattr(row, 'rlnTomoReconstructedTomogram', None)
        if tomogram:
            try:
                import mrcfile
                path = join(tomogram) if join else tomogram
                with mrcfile.open(path, header_only=True, permissive=True) as mrc:
                    ps = round(float(mrc.voxel_size.x), 4)
                if ps > 0:
                    return ps
            except Exception:
                pass
        binning = getattr(row, 'rlnTomoTomogramBinning', None)
        if binning in (None, ''):
            return None
        return round(float(binning) * float(row.rlnTomoTiltSeriesPixelSize), 3)
    return None


class WarpReconstruct(WarpBasePipeline):
    """ Tomograms of tilt series with Warp: CTF estimation (ts_ctf) and
    reconstruction (ts_reconstruct).

    The input is a set of aligned tilt series or the tomograms.star of a
    previous job, to reconstruct them again. The CTF ('ctf_origin') is:

    - Estimated (the default): ts_ctf and ts_reconstruct are run on the tilt
      series of the input job.
    - Taken from the input: only ts_reconstruct is run. The tilt series are
      those of the Warp job of the input tomograms (e.g. to get tomograms at
      another pixel size) or, when a population is given, those of the
      source of that population, as refined by M.

    With a population, the output tomograms.star describes the tilt series
    as M refined them: they are written again in the RELION data model (image
    warp and defocus of every tilt, see relion_convert), so that RELION and
    the jobs after this one use the refinement of M.

    Without a pixel size, the one of the input tomograms is used.
    """
    name = 'emw-warp-reconstruct'
    ANGPIX = 'ts_reconstruct.angpix'
    CTF_ESTIMATE, CTF_INPUT = '0', '1'

    def _populationInput(self):
        return str(self._args.get('input_population', '') or '').strip()

    def _estimateCtf(self):
        """ Whether the CTF is estimated: also when 'ctf_origin' is not given
        (jobs saved before the choice existed, steps of the on-the-fly job).
        """
        origin = str(self._args.get('ctf_origin', '') or '').strip()
        return origin != self.CTF_INPUT

    def _checkCtfOrigin(self):
        """ M refines the CTF: it is not estimated again on its tilt series. """
        if self._populationInput() and self._estimateCtf():
            raise Exception(
                "With an M population the CTF is the one refined by M: set "
                "CTF to 'From the input' (CTF tab), or leave the population "
                "empty to estimate the CTF.")

    def _inputWarpFolder(self, tsAllTable):
        """ Warp folder with the tilt series and their CTF, and the names to
        reconstruct: the source of the population or, without one, the Warp
        job of the input tomograms. """
        names = [row.rlnTomoName for row in tsAllTable]
        if population := self._populationInput():
            populationFile = self.projectFile(population)
            if not os.path.isfile(populationFile):
                raise Exception(f"Input population not found: {population}")
            sources = m_species.population_sources(populationFile)
            # (input_source is not in the form: only needed if two sources
            # had tilt series with the same name)
            name, folder, found = m_species.choose_source(
                sources, names,
                str(self._args.get('input_source', '') or '').strip())
            self.log(f"Population source: {Color.green(name)} "
                     f"({len(found)} of {len(names)} input tilt series)")
            if missing := sorted(set(names) - found):
                self.log(f"WARNING: {len(missing)} input tilt series are not in "
                         f"the source (not refined by M) and will not be "
                         f"reconstructed: {', '.join(missing)}")
                others = {n: c for n, c in m_species.sources_with(
                    sources, missing).items() if n != name}
                if others:
                    self.log(f"Other sources of the population hold some of "
                             f"them (one job per source is needed): {others}")
            return folder, [n for n in names if n in found]

        folder = input_warp_folder(
            getattr(row, 'wrpTomostar', None) for row in tsAllTable)
        return self.projectFile(folder), names

    def _importTiltSeriesWithCtf(self, batch, inputTs):
        """ Import the tilt series whose CTF is taken from the input. """
        tsAllTable = StarFile.getTableFromFile('global', inputTs)
        warpFolder, names = self._inputWarpFolder(tsAllTable)
        self.log(f"Warp folder: {Color.bold(warpFolder)}")
        self.log(f"Tilt series to reconstruct: {Color.green(len(names))}")

        self._importInputs(warpFolder, keys=['fs', 'fss', 'ts', 'tss', 'tm'])
        # The reconstruction folder of the input is a link: the tomograms
        # of the previous job must not be overwritten
        self._removeImportedTsReconstruction()
        self.filterTomostars(self.path, names)
        if self._populationInput():
            # Before the reconstruction, so that a tilt series that can not
            # be written for RELION stops the job at the start
            self.log("Writing the tilt series refined by M in the RELION "
                     "data model.")
            relion_convert.write_refined_tilt_series(
                self, batch, self.join(self.TS), inputTs, names)

    def runBatch(self, batch, **kwargs):
        inputTs = kwargs['inputTs']
        estimateCtf = self._estimateCtf()
        self.log(f"Input: {Color.bold(inputTs)}")
        self.log(f"CTF: {'estimated' if estimateCtf else 'from the input'}")

        if kwargs.get('importInputs', True):
            if estimateCtf:
                inputFolder = FolderManager(os.path.dirname(inputTs))
                self._importInputs(inputFolder)
                self._removeImportedTsReconstruction()
            else:
                self._importTiltSeriesWithCtf(batch, inputTs)

        ctf_subargs = self.get_subargs('ts_ctf', '--')
        if estimateCtf:
            # Run ts_ctf
            args = Args({
                'WarpTools': 'ts_ctf',
                '--settings': self.TSS,
                '--voltage': int(self.acq.voltage),
                '--cs': self.acq.cs,
                '--amplitude': self.acq.amplitude_contrast,
                '--auto_hand': 8
            })
            if self.gpuList:
                args['--device_list'] = self.gpuList
            args.update(ctf_subargs)
            self.batch_execute('ts_ctf', batch, args)

        # Run ts_reconstruct
        args = Args({
            'WarpTools': 'ts_reconstruct',
            '--settings': self.TSS
        })
        if self.gpuList:
            args['--device_list'] = self.gpuList
        reconstruct_subargs = self.get_subargs('ts_reconstruct', '--')
        # ('Processes per device' of the form is ts_ctf.perdevice)
        if '--perdevice' not in reconstruct_subargs and '--perdevice' in ctf_subargs:
            reconstruct_subargs['--perdevice'] = ctf_subargs['--perdevice']
        args.update(reconstruct_subargs)
        self.batch_execute('ts_reconstruct', batch, args)
        self.updateBatchInfo(batch)

    def _output(self, batch):
        """ Register output STAR files. """
        self.log("Registering output STAR files.")
        tsAllTable = StarFile.getTableFromFile('global', self.inputTs)

        newTsStarFile = batch.join('tomograms.star')

        extraLabels = [
            'rlnTomoReconstructedTomogram',
            'rlnTomoTomogramBinning',
            'rlnDefocus',
            'rlnTomoSizeX',
            'rlnTomoSizeY',
            'rlnTomoSizeZ',
            'rlnTomoReconstructedTomogramHalf1',
            'rlnTomoReconstructedTomogramHalf2',
            'wrpTomostar'
        ]
        newPs = self.reconstructPs()
        failedStarFile = batch.join('failed_tilt_series.star')
        # An input that is already a tomograms.star has these columns: they
        # are replaced by those of the new tomograms, not duplicated. With a
        # population, also the columns of the tilt series refined by M
        columns = relion_convert.refined_columns(
            [c for c in tsAllTable.getColumnNames()
             if c not in extraLabels] + extraLabels,
            self._refinedTiltSeries())
        newTsAllTable = Table(columns)
        failedTable = Table(columns)
        for tsRow in tsAllTable:
            tsDict = tsRow._asdict()
            if not self._isOutputTs(tsDict):
                continue
            ok, _ = self.updateCtfRecTsDict(tsDict, newPs)
            if not ok:
                self.log(f"WARNING: Missing reconstructed tomogram for TS {tsDict['rlnTomoName']}")
                # The columns of the reconstruction are not set for it: an
                # input that is a tomograms.star must not leave there the
                # tomogram of the previous job
                for c in extraLabels:
                    tsDict[c] = ''
            table = newTsAllTable if ok else failedTable
            table.addRowValues(**tsDict)

        if len(failedTable) > 0:
            self.write_ts_table('global', failedTable, failedStarFile)

        self.checkOutputTs(newTsAllTable, failedTable, 'tomograms')
        self.write_ts_table('global', newTsAllTable, newTsStarFile)

        outputNodes = [[newTsStarFile, 'TomogramGroupMetadata.star.relion.tomo.Tomograms']]
        self.writeRelionOutputNodes(outputNodes)
        self.updateBatchInfo(batch)

    def _refinedTiltSeries(self):
        """ Columns of tomograms.star of the tilt series refined by M (see
        relion_convert.refined_tilt_series), if they were written. """
        if not hasattr(self, '_refined'):
            self._refined = {}
            if self._populationInput():
                self._refined = relion_convert.refined_tilt_series(
                    self.join(relion_convert.REFINED_STAR))
        return self._refined

    def updateCtfRecTsDict(self, tsDict, newPs=None):
        """ Also point the tilt series to its description as refined by M. """
        result = super().updateCtfRecTsDict(tsDict, newPs)
        tsDict.update(self._refinedTiltSeries().get(tsDict['rlnTomoName'], {}))
        return result

    def _isOutputTs(self, tsDict):
        """ Whether an input tilt series (row as a dict) was asked to be
        reconstructed: with a population, those that are not in its source
        are left out of the output, not failed. """
        if not self._populationInput():
            return True
        return os.path.exists(
            self.join(self.TM, tsDict['rlnTomoName'] + '.tomostar'))

    def _removeImportedTsReconstruction(self):
        """Drop a previous reconstruction folder linked during input import."""
        recpath = self.join(self.TS, 'reconstruction')
        if os.path.lexists(recpath):
            self.log(f"Removing previous reconstruction imported from input: {recpath}")
            if os.path.islink(recpath):
                os.unlink(recpath)
            else:
                raise ValueError(f"Reconstruction path {recpath} is not a link")

    def _setPixelSize(self):
        """ Without a pixel size, use the one of the input tomograms. """
        if str(self._args.get(self.ANGPIX, '') or '').strip():
            return
        ps = input_pixel_size(
            StarFile.getTableFromFile('global', self._args['input_tiltseries']),
            join=self.projectFile)
        if not ps:
            raise Exception(
                "Give the reconstruction voxel size: the input has no "
                "tomograms to take it from (no rlnTomoTomogramBinning).")
        self.log(f"Reconstruction voxel size: {Color.green(ps)} A/px, "
                 f"the one of the input tomograms")
        self._args[self.ANGPIX] = ps

    def prerun(self):
        if not self._args.get('input_tiltseries'):
            raise Exception("The input tilt series or tomograms are required.")
        self._checkCtfOrigin()
        self._setPixelSize()
        self.prerunTs()


if __name__ == '__main__':
    WarpReconstruct.main()
