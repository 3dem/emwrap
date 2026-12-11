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

from emtools.utils import Color
from emtools.jobs import Args
from emtools.metadata import StarFile

from .warp_ctfrec import WarpCtfReconstruct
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
            "The input must be the tomograms.star of a Warp reconstruction "
            "job: it has no wrpTomostar column to locate the tilt series.")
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
    None if the row has neither.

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


class WarpReconstruct(WarpCtfReconstruct):
    """ Reconstruct again the tomograms of a Warp reconstruction job, without
    estimating the CTF again. Only ts_reconstruct is run.

    The tilt series are those of the Warp job of the input tomograms (e.g.
    to get tomograms at another pixel size) or, when a population is given,
    those of the source of that population, as refined by M. Without a pixel
    size, the one of the input tomograms is used.

    With a population, the output tomograms.star describes the tilt series
    as M refined them: they are written again in the RELION data model (image
    warp and defocus of every tilt, see relion_convert), so that RELION and
    the jobs after this one use the refinement of M.
    """
    name = 'emw-warp-reconstruct'
    ANGPIX = 'ts_reconstruct.angpix'

    def _get_acquisition_input_star(self):
        return self._args.get('input_tomograms')

    def _populationInput(self):
        return str(self._args.get('input_population', '') or '').strip()

    def _inputWarpFolder(self, tsAllTable):
        """ Warp folder of the input tilt series and the names to reconstruct. """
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

    def runBatch(self, batch, **kwargs):
        inputTs = kwargs['inputTs']
        tsAllTable = StarFile.getTableFromFile('global', inputTs)
        warpFolder, names = self._inputWarpFolder(tsAllTable)
        self.log(f"Input tomograms: {Color.bold(inputTs)}")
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

        args = Args({
            'WarpTools': 'ts_reconstruct',
            '--settings': self.TSS
        })
        if self.gpuList:
            args['--device_list'] = self.gpuList
        args.update(self.get_subargs('ts_reconstruct', '--'))
        self.batch_execute('ts_reconstruct', batch, args)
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

    def _outputColumns(self, columns):
        return relion_convert.refined_columns(columns,
                                              self._refinedTiltSeries())

    def updateCtfRecTsDict(self, tsDict, newPs=None):
        """ Also point the tilt series to its description as refined by M. """
        result = super().updateCtfRecTsDict(tsDict, newPs)
        tsDict.update(self._refinedTiltSeries().get(tsDict['rlnTomoName'], {}))
        return result

    def _isOutputTs(self, tsDict):
        """ Input tilt series that are not in the population source were not
        asked to be reconstructed: they are left out, not failed. """
        return os.path.exists(
            self.join(self.TM, tsDict['rlnTomoName'] + '.tomostar'))

    def _setPixelSize(self):
        """ Without a pixel size, use the one of the input tomograms. """
        if str(self._args.get(self.ANGPIX, '') or '').strip():
            return
        ps = input_pixel_size(
            StarFile.getTableFromFile('global', self._args['input_tomograms']),
            join=self.projectFile)
        if not ps:
            raise Exception(
                "The pixel size of the input tomograms is not in the input "
                "(no rlnTomoTomogramBinning): give the reconstruction voxel size.")
        self.log(f"Reconstruction voxel size: {Color.green(ps)} A/px, "
                 f"the one of the input tomograms")
        self._args[self.ANGPIX] = ps

    def prerun(self):
        if not self._args.get('input_tomograms'):
            raise Exception("The input tomograms are required.")
        # (the base class reads the input from 'input_tiltseries')
        self._args['input_tiltseries'] = self._args['input_tomograms']
        self._setPixelSize()
        self.prerunTs()


if __name__ == '__main__':
    WarpReconstruct.main()
