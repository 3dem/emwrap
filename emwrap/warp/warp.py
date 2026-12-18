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
import re
import shutil
import numpy as np
from collections import defaultdict
from glob import glob
import mrcfile
import tifffile

from emtools.utils import FolderManager, Path
from emtools.metadata import (StarFile, Table, RelionStar, WarpXml, Imod,
                              WarpPopulation, Mdoc)
from emtools.jobs import Batch, Args
from emtools.image import Image
from emwrap.base import ProcessingPipeline


class WarpBasePipeline(ProcessingPipeline):
    """ Base class to organize common functions/properties of different
    Warp pipelines.
    """
    PROGRAM = 'WARP'  # Key used in the config for getting the launcher
    FRAMES = 'frames'
    MDOCS = 'mdocs'
    FS = 'warp_frameseries'
    FSS = f'{FS}.settings'
    TS = 'warp_tiltseries'
    TSS = f'{TS}.settings'
    TM = 'warp_tomostar'
    M = 'm'
    M_IMPORT_EXCLUDES = ('versions', 'sources')
    # Image data folders of the M sources, linked instead of copied
    M_SOURCES_LINKED_FOLDERS = ('tiltstack', 'reconstruction', 'powerspectrum',
                                'average', 'thumbnails', 'denoising',
                                'particleseries', 'frames')
    WARP_PARTICLES_STAR = 'warp_particles.star'
    WARP_FOLDERS = [FS, TS, TM]

    # Known failures of the alignment programs (AreTomo2/3, IMOD) found in
    # the Warp log of each tilt series (warp_tiltseries/logs/<ts>.log),
    # (pattern in lower case, explanation), checked in this order
    ALIGNMENT_ERRORS = [
        ('no kernel image is available for execution on the device',
         "the alignment program was not compiled for this GPU architecture "
         "(e.g. AreTomo2 builds only support GPUs up to Ampere, not "
         "Blackwell RTX PRO 6000): use AreTomo3 for the alignment or run "
         "on a queue with supported GPUs"),
        ('out of memory',
         "the alignment program ran out of GPU memory: reduce the "
         "processes per device or use a larger alignment pixel size"),
        ('no cuda-capable device',
         "no GPU was available to the alignment program"),
        ('command not found',
         "the alignment program could not be found: check its launcher"),
        ('no such file or directory',
         "a file needed by the alignment program could not be found: "
         "check its launcher"),
        ('core dumped',
         "the alignment program crashed"),
        ('assertion',
         "the alignment program crashed"),
        ('could not find',
         "the alignment program did not write its output"),
    ]

    INPUTS = {
        'fs': FS,
        'fss': FSS,
        'ts': TS,
        'tss': TSS,
        'tm': TM,
        FRAMES: FRAMES,
        MDOCS: MDOCS,
        M: M
    }

    FRAME_STATE_KEYS = {'fs', 'fss', FRAMES}
    TILT_STATE_KEYS = {'ts', 'tss', 'tm'}

    STATE_KEYS = (
        'fs', 'fss',
        'ts', 'tss',
        'tm',
        FRAMES, MDOCS
    )
    WARP_SPECIFIC_STATE_KEYS = {'fs', 'fss', 'ts', 'tss', 'tm'}

    @classmethod
    def detectState(cls, folder):
        """Return Warp state keys found in ``folder``.

        Generic ``frames`` or ``mdocs`` folders alone are not enough to
        identify a Warp job. At least one Warp-specific state path must be
        present.
        """
        fm = folder if isinstance(folder, FolderManager) else FolderManager(folder)
        keys = {
            key
            for key in cls.STATE_KEYS
            if os.path.exists(fm.join(cls.INPUTS[key]))
        }
        return keys if keys & cls.WARP_SPECIFIC_STATE_KEYS else set()

    @classmethod
    def validateState(cls, keys):
        """Return ``(hasFrameState, hasTiltState)`` for detected Warp keys.

        Partial frame- or tilt-series state is treated as invalid because
        WarpTools would otherwise resolve relative settings paths against an
        incomplete job structure.
        """
        keys = set(keys)
        framePresent = cls.FRAME_STATE_KEYS & keys
        tiltPresent = cls.TILT_STATE_KEYS & keys

        if framePresent and not cls.FRAME_STATE_KEYS.issubset(keys):
            missing = cls.FRAME_STATE_KEYS - keys
            raise Exception(
                "Incomplete Warp frame-series state. Missing: "
                + ', '.join(sorted(missing))
            )

        if tiltPresent and not cls.TILT_STATE_KEYS.issubset(keys):
            missing = cls.TILT_STATE_KEYS - keys
            raise Exception(
                "Incomplete Warp tilt-series state. Missing: "
                + ', '.join(sorted(missing))
            )

        hasFrames = cls.FRAME_STATE_KEYS.issubset(keys)
        hasTilts = cls.TILT_STATE_KEYS.issubset(keys)

        if not hasFrames and not hasTilts:
            raise Exception("No usable Warp state was found.")

        return hasFrames, hasTilts

    @classmethod
    def importInputs(cls, inputFolder, outputFolder, keys=None,
                     mutable=False, gain=None):
        """Copy/link Warp inputs from a previous job folder into another one.

        Settings files are copied. ``warp_tiltseries`` and ``warp_tomostar``
        are shallow-copied: root files are copied, nested directories are
        linked and ``logs`` folders are recreated empty. ``mdocs`` is copied
        so it can be edited without touching the previous job. ``m`` is
        rsync-ed, with ``sources`` copied except its image data folders
        (MCore rewrites the source metadata in place), and every other
        input is linked.
        Existing destinations are replaced.

        Args:
            inputFolder: previous Warp job folder.
            outputFolder: destination folder, created if missing.
            keys: ``INPUTS`` keys to import, by default all except ``m``.
            mutable: shallow-copy ``warp_frameseries`` too. Required before
                commands such as ``WarpTools change_selection`` that modify
                the per-item XML files stored at its root.
            gain: optional gain file to link into ``outputFolder``.

        Returns:
            The set of imported keys.
        """
        if keys is None:
            keys = [k for k in cls.INPUTS if k != cls.M]

        inputFolder = getattr(inputFolder, 'path', inputFolder)
        outputFolder = getattr(outputFolder, 'path', outputFolder)

        if not os.path.isdir(inputFolder):
            raise Exception(f"Input Warp folder does not exist: {inputFolder}")

        inputPaths = {k: os.path.join(inputFolder, cls.INPUTS[k]) for k in keys}
        if missing := [p for p in inputPaths.values() if not os.path.exists(p)]:
            raise Exception("Missing expected paths: " + str(missing))

        os.makedirs(outputFolder, exist_ok=True)

        def _replace(dst):
            if os.path.islink(dst) or os.path.isfile(dst):
                os.unlink(dst)
            elif os.path.isdir(dst):
                shutil.rmtree(dst)

        def _link(src, folder=outputFolder):
            dst = os.path.join(folder, os.path.basename(src))
            _replace(dst)
            os.symlink(os.path.relpath(src, folder), dst)

        def _copyFile(src):
            _replace(os.path.join(outputFolder, os.path.basename(src)))
            shutil.copy(src, outputFolder)

        def _copyFolder(src):
            dst = os.path.join(outputFolder, os.path.basename(src))
            _replace(dst)
            os.makedirs(dst)
            for fn in os.listdir(src):
                path = os.path.join(src, fn)
                if not os.path.isdir(path):
                    shutil.copy(path, dst)
                elif fn.endswith('logs'):
                    os.mkdir(os.path.join(dst, fn))
                else:
                    _link(path, dst)

        def _copySources(src, dst):
            """ Private copy of the M sources metadata: MCore rewrites the
            tilt-series XML files, the .source file and its versions in
            place, so a link would let every downstream refinement modify
            the population of the previous jobs. Only the image data
            folders (and folders that were already links) are linked. """
            os.makedirs(dst, exist_ok=True)
            for fn in os.listdir(src):
                path = os.path.join(src, fn)
                if os.path.islink(path):
                    target = os.path.realpath(path)
                    dstPath = os.path.join(dst, fn)
                    _replace(dstPath)
                    os.symlink(os.path.relpath(target, os.path.realpath(dst)),
                               dstPath)
                elif not os.path.isdir(path):
                    shutil.copy(path, dst)
                elif fn == 'logs':
                    os.makedirs(os.path.join(dst, fn), exist_ok=True)
                elif fn in cls.M_SOURCES_LINKED_FOLDERS:
                    _link(path, dst)
                else:
                    _copySources(path, os.path.join(dst, fn))

        def _copyMFolder(src):
            dst = os.path.join(outputFolder, cls.M)
            os.makedirs(dst, exist_ok=True)
            excludes = [arg for name in cls.M_IMPORT_EXCLUDES
                        for arg in ('--exclude', name)]
            Path.rsync(src, dst, *excludes)
            if os.path.exists(sources := os.path.join(src, 'sources')):
                dstSources = os.path.join(dst, 'sources')
                _replace(dstSources)
                _copySources(sources, dstSources)

        for key, src in inputPaths.items():
            if src.endswith('.settings'):
                _copyFile(src)
            elif key == cls.M:
                _copyMFolder(src)
            elif key == cls.MDOCS:
                dst = os.path.join(outputFolder, cls.MDOCS)
                _replace(dst)
                shutil.copytree(src, dst)
            elif key in ('ts', 'tm') or (key == 'fs' and mutable):
                _copyFolder(src)
            else:
                _link(src)

        if gain:
            _link(gain)

        return set(keys)

    @classmethod
    def filterTomostars(cls, folder, tomoNames):
        """Keep only selected ``*.tomostar`` files in ``warp_tomostar``.
        ``warp_tomostar`` is already imported as a private shallow copy before
        this method is called. Filtering it in place keeps downstream WarpTools
        tilt-series discovery consistent with the requested subset while
        leaving any other files or linked subdirectories untouched.

        Args:
            folder: job folder containing ``warp_tomostar``.
            tomoNames: iterable of ``rlnTomoName`` values to keep.

        Returns:
            The set of removed tomostar file names.
        """
        folder = getattr(folder, 'path', folder)
        tomostarFolder = os.path.join(folder, cls.TM)

        if not os.path.isdir(tomostarFolder):
            raise Exception(
                f"Missing Warp tomostar folder: {tomostarFolder}"
            )

        keep = {f'{name}.tomostar' for name in tomoNames}
        existing = {
            fn for fn in os.listdir(tomostarFolder)
            if fn.endswith('.tomostar')
        }

        if missing := sorted(keep - existing):
            raise Exception(
                "Missing expected Warp tomostar file(s): "
                + ', '.join(missing)
            )

        removed = existing - keep
        for fileName in sorted(removed):
            os.unlink(os.path.join(tomostarFolder, fileName))

        return removed

    @classmethod
    def changeSelectionArgs(cls, settings, inputData,
                            select=False, deselect=False):
        """Build arguments for ``WarpTools change_selection``.

        Exactly one of ``select`` and ``deselect`` must be True.
        ``inputData`` may be a single path or a sequence of paths.
        """
        if bool(select) == bool(deselect):
            raise ValueError(
                "Exactly one of 'select' or 'deselect' must be True."
            )

        if isinstance(inputData, str):
            inputData = [inputData]

        inputData = [
            str(path).strip()
            for path in (inputData or [])
            if str(path).strip()
        ]

        if not inputData:
            raise ValueError(
                "change_selection requires at least one input data path."
            )

        args = Args({
            'WarpTools': 'change_selection',
            '--settings': settings,
            '--input_data': inputData,
        })
        args['--select' if select else '--deselect'] = ''
        return args

    @classmethod
    def frameSelectionPath(cls, moviePath):
        """Return a frame-series --input_data path for change_selection."""
        return os.path.join(
            cls.FRAMES,
            os.path.basename(str(moviePath))
        )

    @classmethod
    def tiltSeriesSelectionPath(cls, tomoName):
        """Return a tilt-series --input_data path for change_selection."""
        return os.path.join(
            cls.TM,
            f'{tomoName}.tomostar'
        )

    def _get_acquisition_input_star(self):
        """Return a Relion STAR file path used to load acquisition metadata."""
        return (self._args.get('input_tiltseries')
                or self._args.get('input_tomograms'))

    def __init__(self, args, output):
        ProcessingPipeline.__init__(self, args, output)
        gpus = self._args.get('gpus', '')
        if gpus is not None and gpus != '':
            gpus = str(gpus).strip()
        else:
            gpus = ''
        self.gpuList = self.get_gpu_list(gpus) if gpus else []
        inputStar = self._get_acquisition_input_star()
        self.acq = self.loadAcquisition(inputStar)
        if gainFile := self.acq.get('gain', None):
            self.gain = os.path.basename(gainFile)
        else:
            self.gain = None

    def _importInputs(self, inputFolder, keys=None, dest=None, mutable=False):
        """ Import Warp inputs (see ``importInputs``) from a previous job
        folder into this job folder, or into its ``dest`` subfolder.
        Paths are resolved from the project root, and the acquisition gain
        is linked only when importing into the job root.
        """
        def _abs(path):
            return self.projectFile(getattr(path, 'path', path))

        gain = None if dest else self.acq.get('gain', None)
        self.log(f"{self.name}: Importing Warp inputs from "
                 f"{getattr(inputFolder, 'path', inputFolder)}")
        return self.importInputs(_abs(inputFolder), _abs(dest or self.path),
                                 keys=keys, mutable=mutable,
                                 gain=_abs(gain) if gain else None)

    def prerunTs(self):
        """ Common operations for tilt-series prerun implementation in subclasses. """
        self.inputTs = self._args['input_tiltseries']
        batch = Batch(id=self.name, path=self.path)
        if not self._register_output_only():
            self.log("Running Warp commands.")
            self.runBatch(batch, inputTs=self.inputTs)
        else:
            self.log("Received special argument 'register_output_only', "
                     "only generating STAR files. ")

        self._output(batch)

    def write_ts_table(self, tableName, table, starFile):
        self.log(f"Writing: {starFile}")
        # Written then renamed: the file is read while the job runs (by the
        # on-the-fly jobs after it, for one), and must never be seen half written
        tmpFile = starFile + '.tmp'
        with StarFile(tmpFile, 'w') as sfOut:
            sfOut.writeTable(tableName, table, computeFormat='left', timeStamp=True)
        os.replace(tmpFile, starFile)

    def checkOutputTs(self, goodTable, failedTable, label='tilt-series'):
        """ Validate the output tilt-series of a job: log a warning with the
        failed ones and raise an exception (the job is marked as failed)
        if no output was produced. """
        nGood, nFailed = len(goodTable), len(failedTable)
        total = nGood + nFailed
        if nFailed:
            names = ', '.join(r.rlnTomoName for r in failedTable)
            self.log(f"WARNING: {nFailed} of {total} {label} failed: {names}")
        if not nGood:
            raise Exception(f"No output {label} were produced "
                            f"({nFailed} of {total} failed), "
                            f"check {self.join('run.out')}")
        self.log(f"Output {label}: {nGood} of {total}")

    def appendGlobalTsRow(self, starFile, rowDict):
        """Append one global row; all rows must share the same columns."""
        rowDict = dict(rowDict)
        if os.path.exists(starFile):
            table = StarFile.getTableFromFile('global', starFile)
            colNames = set(table.getColumnNames())
            rowKeys = set(rowDict.keys())
            if rowKeys != colNames:
                missing = sorted(colNames - rowKeys)
                extra = sorted(rowKeys - colNames)
                parts = []
                if missing:
                    parts.append(f"missing columns: {missing}")
                if extra:
                    parts.append(f"extra columns: {extra}")
                raise ValueError(
                    f"Column mismatch appending to {starFile}: {'; '.join(parts)}"
                )
            table.addRowValues(**rowDict)
        else:
            table = Table.fromDict(rowDict)
        self.write_ts_table('global', table, starFile)

    def targetPs(self, inputPs):
        """ Return target pixel size from create_settings.bin_angpix, or inputPs. """
        v = (self._args.get('create_settings.bin_angpix', '') or
             self._args.get('mctf.create_settings.bin_angpix', '') or 0)
        return float(v) or inputPs

    def eerUpsampling(self):
        """ Return the EER upsampling factor (1, 2 or 4) from eerSampling. """
        v = (self._args.get('eerSampling', '') or
             self._args.get('mctf.eerSampling', '') or 1)
        return int(v)

    def mctfPs(self, inputPs, movieFn):
        """ Return (angpix, binAngpix) used by Mctf create_settings.

        EER movies upsampled by a factor U are processed at inputPs / U
        (Warp renders them in super-resolution when the gain is U times
        larger than the movies, see eerGain). Binning to the target pixel size
        (create_settings.bin_angpix) is applied after upsampling, e.g.
            4k @ 1 A/px -> upsample 2x -> 8k @ 0.5 A/px -> bin 2x -> 4k @ 1 A/px
            4k @ 1 A/px -> upsample 4x -> 16k @ 0.25 A/px -> bin 2x -> 8k @ 0.5 A/px
        binAngpix is the pixel size of the output averages; it is equal to
        angpix when no binning is applied (Warp can not bin below 1x).
        """
        up = self.eerUpsampling() if Path.getExt(movieFn) == '.eer' else 1
        angpix = float(inputPs) / up
        binAngpix = max(self.targetPs(angpix), angpix)
        return angpix, binAngpix

    def eerGainName(self, gainFile):
        """ Name of the upsampled EER gain created in the job folder. """
        base, ext = os.path.splitext(os.path.basename(gainFile))
        return f"{base}_eer{self.eerUpsampling()}x{ext}"

    def eerGain(self, gainFile, movieFn):
        """ Return the gain to use with movieFn, upsampling it for EER.

        Warp renders EER frames at the size of the gain reference
        (4k: native, 8k: 2x and 16k: 4x super-resolution), so the gain
        must match the eerSampling factor. A gain with the physical size
        of the movies is upsampled by pixel replication into the job
        folder (keeping its format); a gain that already matches is
        returned as is.
        """
        up = self.eerUpsampling()
        if Path.getExt(movieFn) != '.eer':
            return gainFile
        if not gainFile:
            if up > 1:
                raise Exception("EER upsampling requires a gain reference.")
            return gainFile

        mx, my = Image.get_dimensions(movieFn)[:2]
        gx, gy = Image.get_dimensions(gainFile)[:2]
        if (gx, gy) == (mx * up, my * up):
            return gainFile
        if up == 1 or (gx, gy) != (mx, my):
            expected = {f"{mx}x{my}", f"{mx * up}x{my * up}"}
            raise Exception(f"Gain size {gx}x{gy} does not match EER movies "
                            f"{mx}x{my} with upsampling {up}x "
                            f"(expected {' or '.join(sorted(expected))}).")

        outFn = self.join(self.eerGainName(gainFile))
        if os.path.exists(outFn):  # Created in a previous run
            return outFn

        self.log(f"{self.name}: Upsampling gain {gainFile} ({gx}x{gy}) "
                 f"{up}x -> {outFn}")
        # EPU .gain files are LZW compressed TIFFs, decoded by tifffile
        # through imagecodecs
        data = np.asarray(Image.get_array(gainFile), dtype=np.float32).squeeze()
        data = np.repeat(np.repeat(data, up, axis=0), up, axis=1)
        # Write to a temporary file first, to not reuse a partial gain
        tmpFn = outFn + '.tmp'
        if Path.getExt(outFn) in ('.mrc', '.mrcs'):
            with mrcfile.new(tmpFn, data=data, overwrite=True):
                pass
        else:  # .gain or .tif(f), written as TIFF with the same compression
            with tifffile.TiffFile(gainFile) as tif:
                compression = tif.pages[0].compression
            tifffile.imwrite(tmpFn, data, compression=compression)
        os.replace(tmpFn, outFn)
        return outFn

    def eerGainOutput(self):
        """ Upsampled EER gain created in this job folder, or None. """
        if gain := self.acq.get('gain', None):
            gainFn = self.join(self.eerGainName(gain))
            if os.path.exists(gainFn):
                return gainFn
        return None

    def updateMctfTsDict(self, tsDict, mdocFile, mdocsFm):
        """ Update tsDict with MCTF Relion labels and build the enriched TS table.

        Args:
            tsDict: tilt-series row as a dict (updated in place on success / missing movies)
            mdocFile: source mdoc path for this TS
            mdocsFm: FolderManager where mdocs are copied

        Returns:
            (ok, newTsTable, dims) — ok is False when the TS should go to the
            failed table; newTsTable is the enriched frame table when ok;
            dims are average micrograph dimensions when found.
        """
        def _float(v):
            return round(float(v), 2)

        tsName = tsDict['rlnTomoName']
        tsStarFile = self.join('tilt_series', tsName + '.star')

        if not mdocFile or not os.path.exists(mdocFile):
            self.log(f"Mdoc {mdocFile} not found for TS {tsName}, skipping...")
            return False, None, None

        tsTable = StarFile.getTableFromFile(tsName, tsDict['rlnTomoTiltSeriesStarFile'], guessType=False)
        _, newPs = self.mctfPs(tsDict['rlnMicrographOriginalPixelSize'],
                               tsTable[0].rlnMicrographMovieName)

        # Each input movie must have xml + average mrc (same idea as WarpAreTomo
        # requiring aligned stack per TS). Collect missing before building output.
        missing = []
        for frameRow in tsTable:
            moviePrefix = Path.removeBaseExt(frameRow.rlnMicrographMovieName)
            movieMrc = moviePrefix + '.mrc'
            movieXml = self.join(self.FS, moviePrefix + '.xml')
            movieAvgMrc = self.join(self.FS, 'average', movieMrc)
            if not os.path.exists(movieXml):
                missing.append((moviePrefix, 'xml', movieXml))
            if not os.path.exists(movieAvgMrc):
                missing.append((moviePrefix, 'average mrc', movieAvgMrc))

        tsDict.update({
            'rlnTomoTiltSeriesPixelSize': newPs,
            'rlnTomoTiltSeriesStarFile': tsStarFile
        })
        # Downstream jobs must use the same (upsampled) gain
        if gain := self.eerGainOutput():
            tsDict['rlnMicrographGainName'] = gain
        dstMdocFile = mdocsFm.join(f'{tsName}.mdoc')
        shutil.copy(mdocFile, dstMdocFile)
        tsDict['rlnTomoMdocFile'] = dstMdocFile

        if missing:
            for moviePrefix, reason, path in missing:
                self.log(f"ERROR: Missing {reason} for movie {moviePrefix}: {path}")
            tsDict['rlnTomoTiltSeriesStarFile'] = "None"
            return False, None, None

        extra_cols = [
            'rlnCtfPowerSpectrum', 'rlnMicrographName', 'rlnMicrographMetadata',
            'rlnAccumMotionTotal', 'rlnAccumMotionEarly', 'rlnAccumMotionLate',
            'rlnCtfImage', 'rlnDefocusU', 'rlnDefocusV', 'rlnCtfAstigmatism', 'rlnDefocusAngle',
            'rlnCtfFigureOfMerit', 'rlnCtfMaxResolution', 'rlnCtfIceRingDensity',
            'rlnMicrographNameEven', 'rlnMicrographNameOdd'
        ]

        filesMap = {
            'rlnMicrographName': 'average',
            'rlnCtfPowerSpectrum': 'powerspectrum',
            'rlnCtfImage': 'powerspectrum',
            'rlnMicrographNameEven': 'average/even',
            'rlnMicrographNameOdd': 'average/odd'
        }
        
        filesMapExtra = {
            'rlnMicrographNameEven': 'average/even',
            'rlnMicrographNameOdd': 'average/odd'
        }

        if all(os.path.exists(self.join(self.FS, v)) for v in filesMapExtra.values()):
            filesMap.update(filesMapExtra)
            extra_cols.extend(filesMapExtra.keys())
            
        newTsTable = Table(tsTable.getColumnNames() + extra_cols)
        dims = None
        deselected = []
        for frameRow in tsTable:
            moviePrefix = Path.removeBaseExt(frameRow.rlnMicrographMovieName)
            movieMrc = moviePrefix + '.mrc'
            # Tilts deselected in Warp are skipped by ts_import, so they
            # should not be part of the tilt-series STAR either
            movieXml = WarpXml(self.join(self.FS, moviePrefix + '.xml'))
            if not movieXml.isSelected():
                deselected.append(moviePrefix)
                continue
            frameDict = frameRow._asdict()
            for k, v in filesMap.items():
                movieFn = self.join(self.FS, v, movieMrc)
                frameDict[k] = movieFn if os.path.exists(movieFn) else ""
            frameDict['rlnMicrographMetadata'] = "None"

            avgMrcPath = frameDict['rlnMicrographName']
            if dims is None and os.path.exists(avgMrcPath):
                dims = Image.get_dimensions(avgMrcPath)

            defocusDict = defaultdict(lambda: 0)

            # xml and average mrc already validated for whole TS above
            ctf = movieXml.getDict('Movie', 'CTF', 'Param')

            defocusDict['rlnDefocusU'] = _float(float(ctf['Defocus']) * 10000)  # Convert to Angstroms
            defocusDict['rlnCtfAstigmatism'] = _float(float(ctf['DefocusDelta']) * 10000)  # Convert to Angstroms
            defocusDict['rlnDefocusV'] = _float(defocusDict['rlnDefocusU'] + defocusDict['rlnCtfAstigmatism'])
            defocusDict['rlnDefocusAngle'] = _float(ctf['DefocusAngle'])
            # Warp has no figure of merit or ice ring density; those stay 0
            if ctfRes := movieXml.get('Movie', '@CTFResolutionEstimate'):
                defocusDict['rlnCtfMaxResolution'] = _float(ctfRes)

            # Warp only has the trajectory: early and late motion are not
            # reported (0), see WarpXml.getMovieMotion
            motion = {'rlnAccumMotionTotal': 0, 'rlnAccumMotionEarly': 0, 'rlnAccumMotionLate': 0}
            try:
                motion['rlnAccumMotionTotal'] = movieXml.getMovieMotion()
            except (KeyError, ValueError) as e:
                # One movie without its motion must not fail the batch; 0
                # is what readers take as not reported
                self.log(f"WARNING: no motion for {moviePrefix}: {e}")

            for k in extra_cols:
                if k in motion:
                    frameDict[k] = _float(motion[k])
                elif k.startswith('rlnDefocus') or k.startswith('rlnCtf') and k not in frameDict:
                    frameDict[k] = defocusDict[k]

            newTsTable.addRowValues(**frameDict)

        if deselected:
            self.log(f"TS {tsName}: skipping {len(deselected)} tilt(s) "
                     f"deselected in Warp: {', '.join(deselected)}")
        if not len(newTsTable):
            self.log(f"ERROR: All tilts are deselected in Warp for TS {tsName}")
            return False, None, dims

        return True, newTsTable, dims

    def alignmentPs(self):
        """ Return alignment output pixel size from job args. """
        key = getattr(self, 'output_angpix', 'ts_aretomo.angpix')
        v = (self._args.get(key, '') or
             self._args.get('wat.ts_aretomo.angpix', '') or 0)
        return float(v)

    def alignmentFiles(self, tsName):
        """Return IMOD transform and tilt-angle files for alignment."""
        imodDir = self.join(
            self.TS, 'tiltstack', tsName, f'{tsName}_Imod'
        )
        return (
            os.path.join(imodDir, f'{tsName}_st.xf'),
            os.path.join(imodDir, f'{tsName}_st.tlt')
        )

    def alignedTS(self, tsName):
        return self.join(self.TS, 'tiltstack', tsName, f"{tsName}_aligned.mrc")

    def alignmentLog(self, tsName):
        """ Warp log of the alignment program run for this tilt series. """
        return self.join(self.TS, 'logs', f'{tsName}.log')

    def alignmentError(self, tsName):
        """ Explain why the alignment of a tilt series failed, from the
        known errors (ALIGNMENT_ERRORS) found in its Warp log.

        Returns:
            A message with the explanation and the log line found, or
            None if the log does not exist or has no known error.
        """
        logFile = self.alignmentLog(tsName)
        if not os.path.exists(logFile):
            return None
        with open(logFile, errors='replace') as f:
            lines = [line.strip() for line in f]
        for pattern, explanation in self.ALIGNMENT_ERRORS:
            for line in lines:
                if pattern in line.lower():
                    # Remove the Warp timestamp at the start of the line
                    msg = re.sub(r'^\d{4}-\d\d-\d\d [\d:.]+\s*', '', line)
                    return f"{explanation} ('{msg}' in {logFile})"
        return None

    def parseAlignmentParams(self, tsDict, ps):
        """ Parse AreTomo alignment parameters from .st.aln into Relion convention. """
        tsName = tsDict['rlnTomoName']     
        xfFile, tltFile = self.alignmentFiles(tsName)

        self.log(f"Parsing alignments for tomo: {tsName} from: {xfFile}, pixel size: {ps}")

        tlt_angles = Imod.get_angles_from_tlt(tltFile)
        xf_alignments = Imod.get_alignment_from_xf(xfFile)
        
        alignments = RelionStar.alignments_from_imod(tlt_angles, xf_alignments, ps)
        for aln in alignments:
            del aln['tilt']
            del aln['rlnCtfScalefactor']
            aln['rlnTomoYTilt'] *= -1 

        return alignments

    def _tomostarTilts(self, tsName, tsTable):
        """ Return the rows of ``tsTable`` whose movies are listed in the
        tomostar file of ``tsName``, or all rows if there is no tomostar. """
        tomostar = self.join(self.TM, tsName + '.tomostar')
        if not os.path.exists(tomostar):
            return list(tsTable)

        tmTable = StarFile.getTableFromFile('', tomostar, guessType=False)
        movies = {os.path.basename(r.wrpMovieName) for r in tmTable}
        rows = [r for r in tsTable
                if os.path.basename(r.rlnMicrographMovieName) in movies]
        if skipped := len(tsTable) - len(rows):
            self.log(f"TS {tsName}: {skipped} tilt(s) not in {tomostar}, "
                     f"keeping {len(rows)} / {len(tsTable)}")
        return rows

    def _unusedTilts(self, tsName):
        """ Return the movie names (without extension) of the tilts with
        UseTilt=False in the Warp tilt-series XML of ``tsName``. """
        tsXml = self.join(self.TS, tsName + '.xml')
        if not os.path.exists(tsXml):
            return set()

        xml = WarpXml(tsXml)
        try:
            useTilt = xml.getValues(xml.root, 'UseTilt')
            moviePath = xml.getValues(xml.root, 'MoviePath')
        except KeyError:
            return set()

        return {Path.removeBaseExt(m)
                for m, use in zip(moviePath, useTilt) if use != 'True'}

    def updateAlignTsDict(self, tsDict, newPs=None):
        """ Update tsDict with alignment labels and write the enriched TS star.

        Args:
            tsDict: tilt-series row as a dict (updated in place)
            newPs: alignment pixel size; defaults to alignmentPs()

        Returns:
            (ok, dims) — ok is False when the aligned stack is missing;
            dims are aligned-stack dimensions when found.
        """
        ok, dims, newTsTable = self.alignTsTable(tsDict, newPs)
        if ok:
            self.write_ts_table(tsDict['rlnTomoName'], newTsTable,
                                tsDict['rlnTomoTiltSeriesStarFile'])
        return ok, dims

    def alignTsTable(self, tsDict, newPs=None):
        """ Update tsDict with alignment labels (as updateAlignTsDict) and
        return the enriched TS table without writing anything, so it can
        also be read while the job runs (e.g. EMhub's alignment progress).
        Input files are opened from the project root (workingDir), not from
        the current folder.

        Returns:
            (ok, dims, table) — table is None when not ok.
        """
        if newPs is None:
            newPs = self.alignmentPs()

        tsName = tsDict['rlnTomoName']
        inputTsStar = tsDict['rlnTomoTiltSeriesStarFile']
        tsStarFile = self.join('tilt_series', tsName + '.star')
        tsAligned = self.alignedTS(tsName)

        ok = os.path.exists(tsAligned)
        dims = None
        if not ok:
            self.log(f"ERROR: Missing expected aligned TS: {tsAligned}")
            if reason := self.alignmentError(tsName):
                self.log(f"ERROR: Alignment of TS {tsName} failed: {reason}")
            tsDict.update({
                'rlnTomoTiltSeriesStarFile': tsStarFile,
                'rlnTiltSeriesAligned': "None"
            })
            return False, None, None

        xfFile, tltFile = self.alignmentFiles(tsName)
        
        if not os.path.exists(xfFile) or not os.path.exists(tltFile):
            self.log(f"ERROR: Missing IMOD alignment files for TS {tsName}: "
                     f"{xfFile}, {tltFile}")
            tsDict.update({
                'rlnTomoTiltSeriesStarFile': tsStarFile,
                'rlnTiltSeriesAligned': tsAligned
            })
            return False, None, None

        dims = Image.get_dimensions(tsAligned)
        tsDict.update({
            'rlnTomoTiltSeriesStarFile': tsStarFile,
            'rlnTiltSeriesAligned': tsAligned
        })

        # Generate the proper metadata star file for this row
        tsTable = StarFile.getTableFromFile(tsName, self.projectFile(inputTsStar),
                                            guessType=False)
        # ts_import skips tilts whose frame series are deselected in
        # warp_frameseries (e.g. tilts excluded by a subset job), so keep
        # only the tilts that made it into the tomostar
        tiltRows = self._tomostarTilts(tsName, tsTable)
        alignments = self.parseAlignmentParams(tsDict, newPs)
        if len(alignments) != len(tiltRows):
            self.log(f"ERROR: Alignment count mismatch for TS {tsName}: "
                     f"{len(alignments)} alignments vs {len(tiltRows)} tilts")
            return False, dims, None
        newTsTable = Table(tsTable.getColumnNames() + RelionStar.TOMO_ALIGNMENT_COLUMNS)
        # Alignments from AreTomo are sorted from negative to positive tilt angle
        # so we need to sort the TS metadata to match that order
        sortedRows = sorted(tiltRows, key=lambda r: float(r.rlnTomoNominalStageTiltAngle))
        # The IMOD files still contain the tilts disabled by Warp during
        # alignment (UseTilt=False), so drop them after matching alignments
        unused = self._unusedTilts(tsName)
        for aln, tiltRow in zip(alignments, sortedRows):
            if Path.removeBaseExt(tiltRow.rlnMicrographMovieName) in unused:
                continue
            tiltRowDict = tiltRow._asdict()
            tiltRowDict.update(aln)
            newTsTable.addRowValues(**tiltRowDict)

        if unused:
            self.log(f"TS {tsName}: skipping {len(unused)} tilt(s) disabled "
                     f"in Warp: {', '.join(sorted(unused))}")
        if not len(newTsTable):
            self.log(f"ERROR: All tilts are disabled in Warp for TS {tsName}")
            return False, dims, None

        return ok, dims, newTsTable

    def reconstructPs(self):
        """ Return reconstruction output pixel size from job args. """
        v = (self._args.get('ts_reconstruct.angpix', '') or
             self._args.get('ctfrec.ts_reconstruct.angpix', '') or 0)
        return float(v)

    def updateCtfRecTsDict(self, tsDict, newPs=None):
        """ Update tsDict with CTF/reconstruction Relion labels.

        Args:
            tsDict: tilt-series row as a dict (updated in place)
            newPs: reconstruction pixel size; defaults to reconstructPs()

        Returns:
            (ok, dims) — ok is False when the reconstructed tomogram is missing;
            dims are tomogram dimensions when found.
        """
        def _float(v):
            return round(float(v), 3)

        if newPs is None:
            newPs = self.reconstructPs()

        tsName = tsDict['rlnTomoName']
        recpath = self.join(self.TS, 'reconstruction')

        def _rec(*p):
            return os.path.join(recpath, *p)

        # FIXME: validate for missing tomograms
        tomoFile = ''
        for tfn in glob(_rec(f'{tsName}_*.mrc')):
            base = os.path.basename(tfn)
            suffix = '_' + base.split('_')[-1]
            if base.replace(suffix, '') == tsName:
                tomoFile = base
                break

        ok = bool(tomoFile)
        dims = None
        binning = None
        if ok:
            t, te, to = _rec(tomoFile), _rec('even', tomoFile), _rec('odd', tomoFile)
            dims = Image.get_dimensions(t)
            binning = _float(newPs / float(tsDict['rlnTomoTiltSeriesPixelSize']))
        else:
            t, te, to = '', '', ''

        xmlFile = self.join(self.TS, tsName + '.xml')
        if os.path.exists(xmlFile):
            ctf = WarpXml(xmlFile).getDict('TiltSeries', 'CTF', 'Param')
            defocus = _float(ctf['Defocus'])
        else:
            defocus = 999

        # FIXME: validate for missing tomostar files
        tomostar = self.join(self.TM, tsName + '.tomostar')
        tssFile = self.join(self.TSS)
        if not os.path.exists(tssFile):
            self.log(f"ERROR: Missing {self.TSS} needed for tomogram metadata")
            return False, None

        # For Relion tomogram.star, we need the original tomogram dimensions
        tssXml = WarpXml(tssFile)
        d = tssXml.getDict('Settings', 'Tomo', 'Param')
        # {'DimensionsX': '4400', 'DimensionsY': '6000', 'DimensionsZ': '1000'}
        # Warp dimensions are in pixels of the TS settings --angpix (the
        # original pixel size), Relion expects them in rlnTomoTiltSeriesPixelSize
        # pixels, they differ when Mctf binned or upsampled (EER) the movies.
        tssPs = float(tssXml.getDict('Settings', 'Import', 'Param')['PixelSize'])
        scale = tssPs / float(tsDict['rlnTomoTiltSeriesPixelSize'])

        def _size(axis):
            return int(round(float(d[f'Dimensions{axis}']) * scale))

        if not ok:
            self.log(f"ERROR: Missing reconstructed tomogram for TS {tsName} in {recpath}")
            return False, None

        tsDict.update({
            'rlnTomoReconstructedTomogram': t,
            'rlnTomoTomogramBinning': binning,
            'rlnDefocus': defocus,
            'rlnTomoSizeX': _size('X'),
            'rlnTomoSizeY': _size('Y'),
            'rlnTomoSizeZ': _size('Z'),
            'rlnTomoReconstructedTomogramHalf1': te,
            'rlnTomoReconstructedTomogramHalf2': to,
            'wrpTomostar': tomostar
        })
        return ok, dims

    def get_launcher_arg(self, argName, varName):
        return self._args.get(argName, None) or ProcessingPipeline.get_launcher(varName)

    def _get_launcher(self):
        return self.get_launcher_arg('launcher_warp', 'WARP')
    
    def get_subargs(self, key, extra_name=None, prefix='--'):
        subargs = self._args.subset(key, prefix, filters=['remove_false', 'remove_empty'])
        if extra_name:
            extra = Args.fromString(self._args.get(extra_name, ''))
            subargs.update(extra)
        return subargs

    def execute_checked(self, label, batch, args, **kwargs):
        """Run a program and raise if it failed to run or exited non-zero
        (batch_execute already checks it by default, kept for clarity). """
        kwargs['check'] = True
        return self.batch_execute(label, batch, args, **kwargs)


class WarpBasePopulationPipeline(WarpBasePipeline):
    """Base for Warp pipelines that take a single population path and produce
    an output population (e.g. MCore, EstimateWeights, MTools resample).
    """
    # Whether the output population must differ from the input one. Only the
    # programs that refine the species can require this: EstimateWeights and
    # resample_trajectories update the population without rewriting it.
    VALIDATE_POPULATION_UPDATED = False

    # Digest of the input population, taken right after it is copied into the
    # job folder and before the program modifies it in place.
    _input_digest = None

    def _population_arg_from_args(self):
        """Return the population STAR path from job parameters, if any."""
        for key, value in self._args.items():
            if key.endswith('.population') and value:
                return str(value).strip()
        return None

    def _split_population(self, population):
        """Split the population path into input folder and relative population."""
        return population.split('/m/')

    def _get_acquisition_input_star(self):
        pop_arg = self._population_arg_from_args()
        if pop_arg and '/m/' in pop_arg:
            input_warp, pop_file = self._split_population(pop_arg)
            pop_path = os.path.join(input_warp, self.M, pop_file)
            if self.projectExists(pop_path):
                for rel in (f'{self.M}/{self.WARP_PARTICLES_STAR}',
                            self.WARP_PARTICLES_STAR):
                    star = os.path.join(input_warp, rel)
                    if self.projectExists(star):
                        self.log(
                            f"Using acquisition metadata from population "
                            f"input: {self.toProjectPath(star)}"
                        )
                        return self.toProjectPath(star)
        return super()._get_acquisition_input_star()

    def _setup_population_input(self, subargs, population_key='--population', alt_key=None):
        """Parse population from subargs, set self.population, import inputs.
        Returns the population file path (e.g. 'm/name.population').
        """
        pop_arg = subargs.pop(population_key, None)
        if alt_key is not None:
            pop_arg = pop_arg or subargs.pop(alt_key, None)
        if not pop_arg:
            raise ValueError("--population is required.")
        input_warp, self.population = self._split_population(pop_arg)
        population_file = os.path.join('m', self.population)
        self.log(f"Input Warp folder: {input_warp}, population: {self.population}")
        self._importInputs(input_warp, keys=['m'])
        self._input_digest = WarpPopulation(self.join(population_file)).digest()
        return population_file

    def execute_population_batch(self, label, batch, args, **kwargs):
        """Run a program on the population, failing the job if it did not run.

        The input population is copied into the job folder before the program
        runs and is modified in place, so a program that crashes leaves a
        complete-looking population behind. Neither batch.call nor
        batch.execute raise on failure, so both have to be checked here for
        the job to be marked as failed.
        """
        return self.execute_checked(label, batch, args, **kwargs)

    def _validate_population_updated(self, population_file):
        """Fail when the program left the input population untouched."""
        digest = WarpPopulation(population_file).digest()
        if digest == self._input_digest:
            raise Exception(
                f"Population {self.population} is identical to the input one, "
                f"so the refinement did not update it. "
                f"Check {self.join('run.out')} for errors.")
        self.log(f"Population updated: {self._input_digest} -> {digest}")

    def _output(self, batch):
        """Register output population."""
        self.log("Registering output population.")
        population_file = batch.join(self.M, self.population)

        if not os.path.isfile(population_file):
            raise Exception(f"Population file not found: {population_file}")

        if self.VALIDATE_POPULATION_UPDATED:
            self._validate_population_updated(population_file)

        self.writeRelionOutputNodes([[population_file, 'WarpPopulation']])
        self.updateBatchInfo(batch)

    def prerun(self):
        batch = Batch(id=self.name, path=self.path)
        self.runBatch(batch)
        self._output(batch)


class WarpBaseTsAlign(WarpBasePipeline):
    """ Base class for all Warp TS alignment wrappers:
        ts_aretomo, ts_aretomo3
        ts_etomo_patches, ts_etomo_fiducials.
    It will run:
        - ts_import -> mdocs
        - create_settings -> warp_tiltseries.settings
        - run the specific alignment step
    """

    def _getInfo(self, tsAllTable):
        """ Load input or output information. """
        first = tsAllTable[0]
        ps = first.rlnTomoTiltSeriesPixelSize
        # Raw/original (unbinned) pixel size, needed because WarpTools'
        # create_settings expects --angpix to be the raw pixel size and
        # --bin_angpix the (possibly binned) processing pixel size; the
        # --tomo_dimensions value is always given in raw/unbinned pixels.
        # Falls back to ps if the original pixel size column is missing.
        # NOTE: Keep the original pixel size even when EER upsampling makes
        # the tilt images finer (e.g. 8k @ 0.595 from 4k @ 1.19): Warp takes
        # the image size from the movie header (always 4k for EER) times
        # --angpix, so a finer --angpix shrinks the field of view.
        rawPs = getattr(first, 'rlnMicrographOriginalPixelSize', None) or ps
        tsTable = StarFile.getTableFromFile(first.rlnTomoName, first.rlnTomoTiltSeriesStarFile, guessType=False)
        N = len(tsAllTable)
        n = len(tsTable)
        movieFn = tsTable[0].rlnMicrographMovieName
        dim = Image.get_dimensions(movieFn)
        self.log(f"get_dimensions: {dim}")
        x = dim[0]
        y = dim[1]
        tilt_axis = getattr(tsTable[0], 'rlnTomoNominalTiltAxisAngle', None)
        return N, x, y, n, ps, rawPs, tilt_axis

    def runAlignment(self, batch):
        """ Abstract method that should be implemented in subclasses. """
        raise Exception("Missing implementation in base class.")

    @classmethod
    def fromJobFolder(cls, projectRoot, jobDir):
        """ Instance of the job in jobDir (absolute) of the project at
        projectRoot, from its job.star, to read its outputs from anywhere
        (e.g. from EMhub while the job runs): it does not run nor write
        anything, and does not log. """
        from emwrap.base.job_star import read_job_params

        params = dict(read_job_params(jobDir))
        params['working_dir'] = projectRoot
        # Only validated by the constructor, the compute scratch might not
        # exist where this is used
        params['scratch_dir'] = jobDir
        params.pop('gpus', None)
        if inputTs := params.get('input_tiltseries'):
            params['input_tiltseries'] = os.path.join(projectRoot, inputTs)
        job = cls(params, jobDir)
        job.log = lambda *args, **kwargs: None
        return job

    def alignmentProgress(self, tsName=None):
        """ The alignment of each input tilt series so far (only tsName if
        given), without writing anything: a list of (tsDict, table) in the
        input order. For an aligned tilt series, tsDict is its row of the
        output STAR (see alignTsTable) and table the rows of its tilt series
        STAR; otherwise (not aligned yet, or failed) tsDict is its input row
        and table None.
        """
        tsAllTable = StarFile.getTableFromFile(
            'global', self._args['input_tiltseries'], guessType=False)
        newPs = self.alignmentPs()
        progress = []
        for tsRow in tsAllTable:
            if tsName is not None and tsRow.rlnTomoName != tsName:
                continue
            tsDict = tsRow._asdict()
            ok, _, table = self.alignTsTable(tsDict, newPs)
            progress.append((tsDict, table) if ok else (tsRow._asdict(), None))
        return progress

    def _copyMdocTilts(self, tsRow, src, dst):
        """ Copy the mdoc ``src`` to ``dst`` keeping only the tilts whose
        movies are in the tilt-series STAR file of ``tsRow``. Tilts with
        missing or corrupted movies (skipped by the import) have no frame
        series, and WarpTools ts_import fails for the whole series (and then
        crashes) if the mdoc references them.
        """
        tsStar = getattr(tsRow, 'rlnTomoTiltSeriesStarFile', None)
        if not tsStar or not os.path.exists(tsStar):
            shutil.copy(src, dst)
            return
        tsTable = StarFile.getTableFromFile(tsRow.rlnTomoName, tsStar,
                                            guessType=False)
        movies = {os.path.basename(r.rlnMicrographMovieName) for r in tsTable}
        mdoc = Mdoc.parse(src)
        removed = [k for k, s in mdoc.zsections()
                   if Mdoc.getSubFrameBase(s) not in movies]
        for k in removed:
            del mdoc[k]
        mdoc.write(dst)
        if removed:
            self.log(f"TS {tsRow.rlnTomoName}: removed {len(removed)} tilt(s) "
                     f"not in {tsStar} from the mdoc")

    def _importMdocs(self, inputFolder, tsAllTable):
        """ Create the ``mdocs`` folder with copies of the mdoc files of the
        tilt series in the input STAR only. Files are copied, not linked,
        so they can be edited without touching the previous job.

        The input ``mdocs`` folder may contain more tilt series than the
        input STAR (e.g. after a subset job). ts_import would then parse
        every mdoc, including those whose frames were deselected, which
        can leave WarpTools stuck.
        """
        srcFolder = self.projectFile(inputFolder.join(self.MDOCS))
        dstFolder = self.projectFile(self.join(self.MDOCS))
        if os.path.islink(dstFolder) or os.path.isfile(dstFolder):
            os.unlink(dstFolder)
        elif os.path.isdir(dstFolder):
            shutil.rmtree(dstFolder)
        os.makedirs(dstFolder)

        missing = []
        for tsRow in tsAllTable:
            mdocFile = getattr(tsRow, 'rlnTomoMdocFile', None)
            mdocName = (os.path.basename(mdocFile) if mdocFile
                        else f'{tsRow.rlnTomoName}.mdoc')
            src = os.path.join(srcFolder, mdocName)
            if not os.path.exists(src):
                missing.append(src)
                continue
            self._copyMdocTilts(tsRow, src, os.path.join(dstFolder, mdocName))

        if missing:
            raise Exception("Missing expected mdoc file(s): " + ', '.join(missing))

        self.log(f"Copied {len(tsAllTable)} mdoc file(s) from "
                 f"{inputFolder.join(self.MDOCS)}")

    def runBatch(self, batch, importInputs=True, **kwargs):
        # Input run folder from the Motion correction and CTF job
        inputTs = kwargs['inputTs']
        tsAllTable = StarFile.getTableFromFile('global', inputTs, guessType=False)
        N, x, y, n, ps, rawPs, tilt_axis = self._getInfo(tsAllTable)
        self.writeInfo()

        inputFolder = FolderManager(os.path.dirname(inputTs))

        # FIXME: Add validations if the input star exists and required warp folders
        batch.mkdir(self.TS)
        batch.mkdir(self.TM)

        # Link input frameseries folder, settings and gain reference
        if importInputs:
            self._importInputs(inputFolder, keys=['fs', 'fss', 'frames'])
            self._importMdocs(inputFolder, tsAllTable)

        # Run ts_import
        args = Args({
            'WarpTools': 'ts_import',
            '--frameseries': self.FS,
            '--tilt_exposure': self.acq['total_dose'],
            '--output': self.TM,
            '--mdocs': 'mdocs'
        })
        subargs = self.get_subargs('ts_import', '--')
        if tilt_axis not in (None, ''):
            subargs['--override_axis'] = tilt_axis
            self.log(f"Using tilt axis angle from input STAR: {tilt_axis}")
        if ts_import_extra := self._args.get('extra_ts_import', None):
            subargs.update(Args.fromString(ts_import_extra))

        args.update(subargs)
        self.batch_execute('ts_import', batch, args)

        # Run create_settings
        # NOTE: --angpix must be the raw/original (unbinned) pixel size and
        # --bin_angpix the (possibly binned) tilt-series pixel size, mirroring
        # WarpMotionCtf._create_settings. WarpTools scales --tomo_dimensions
        # (given in raw/unbinned pixels) by --angpix, so passing the binned
        # ps as --angpix here previously produced a VolumeDimensionsAngstrom
        # inflated by the binning factor (e.g. 2x per axis / 8x in volume
        # when motion correction binned by 2).
        args = Args({
            'WarpTools': 'create_settings',
            '--folder_data': self.TM,
            '--extension': "*.tomostar",
            '--folder_processing': self.TS,
            '--output': self.TSS,
            '--angpix': rawPs,
            '--exposure': self.acq['total_dose']
        })
        if float(ps) > float(rawPs):
            args['--bin_angpix'] = ps
        subargs = self.get_subargs('create_settings', '--')

        args.update(subargs)
        self.batch_execute('create_settings', batch, args)

        self.runAlignment(batch)

        self.updateBatchInfo(batch)

    def _only_output(self):
        """ Mainly for debugging purposes. """
        return '--emwrap_output_only' in self._args.get('extra_ts_import', '')

    def _output(self, batch):
        """ Register output STAR files. """
        batch.mkdir('tilt_series')
        self.log("Registering output STAR files.")
        tsAllTable = StarFile.getTableFromFile('global', self.inputTs, guessType=False)
        newPs = self.alignmentPs()

        newTsStarFile = batch.join('aligned_tilt_series.star')
        failedStarFile = batch.join('failed_tilt_series.star')

        newTsAllTable = Table(tsAllTable.getColumnNames() + ['rlnTiltSeriesAligned'])
        failedTable = Table(newTsAllTable.getColumnNames())

        dims = 0, 0, 0
        for tsRow in tsAllTable:
            tsDict = tsRow._asdict()
            ok, tsDims = self.updateAlignTsDict(tsDict, newPs)
            if tsDims is not None and tsDims[2] > dims[2]:
                dims = tsDims
            table = newTsAllTable if ok else failedTable
            table.addRowValues(**tsDict)

        outputNodes = [[newTsStarFile, 'TomogramGroupMetadata.star.emwrap.tsalign']]

        if len(failedTable) > 0:
            self.write_ts_table('global', failedTable, failedStarFile)
            outputNodes.append([failedStarFile, 'TomogramGroupMetadata.star.emwrap.tsalign-failed'])

        self.checkOutputTs(newTsAllTable, failedTable, 'aligned tilt-series')
        self.write_ts_table('global', newTsAllTable, newTsStarFile)

        self.writeRelionOutputNodes(outputNodes)
        self.updateBatchInfo(batch)

    def prerun(self):
        self.prerunTs()
