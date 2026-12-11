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
from emtools.jobs import Args
from emtools.metadata import StarFile, Table

from .warp import WarpBasePipeline


class WarpCtfReconstruct(WarpBasePipeline):

    """ Script to run warp_ts_aretomo. """
    name = 'emw-warp-ctfrec'

    def runBatch(self, batch, **kwargs):
        inputTs = kwargs['inputTs']
        tsAllTable = StarFile.getTableFromFile('global', inputTs)
        # N = len(tsAllTable)
        # ps = tsAllTable[0].rlnTomoTiltSeriesPixelSize
        # # FIXME: Avoid use of rlnTiltSeriesAligned, since it might not be availabe and it is not part of the data model
        # x, y, n = Image.get_dimensions(tsAllTable[0].rlnTiltSeriesAligned)

        if kwargs.get('importInputs', True):
            inputFolder = FolderManager(os.path.dirname(inputTs))
            self._importInputs(inputFolder)
            self._removeImportedTsReconstruction()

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

        ctf_subargs = self.get_subargs('ts_ctf', '--')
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
        # are replaced by those of the new tomograms, not duplicated
        columns = self._outputColumns(
            [c for c in tsAllTable.getColumnNames()
             if c not in extraLabels] + extraLabels)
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

    def _outputColumns(self, columns):
        """ Columns of the output tomograms.star: the ones of the input and
        of the reconstruction, for subclasses that set others. """
        return columns

    def _isOutputTs(self, tsDict):
        """ Whether an input tilt series (row as a dict) was asked to be
        reconstructed: if not, it is left out of the output, not failed. """
        return True

    def _removeImportedTsReconstruction(self):
        """Drop a previous reconstruction folder linked during input import."""
        recpath = self.join(self.TS, 'reconstruction')
        if os.path.lexists(recpath):
            self.log(f"Removing previous reconstruction imported from input: {recpath}")
            if os.path.islink(recpath):
                os.unlink(recpath)
            else:
                raise ValueError(f"Reconstruction path {recpath} is not a link")

    def prerun(self):
        self.prerunTs()


if __name__ == '__main__':
    WarpCtfReconstruct.main()
