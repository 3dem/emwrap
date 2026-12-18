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

""" Tilt analysis (emw-tilt-analyze) of aligned tilt series: the same tilts
of the motion corrected ones plus their alignment, also when the tilts are
the images of a stack as AreTomo3 writes them (no datasets nor GPUs
needed, the tilt averages are small random images):

    python -m unittest emwrap.tests.test_tilt_analyze
"""

import json
import os
import shutil
import tempfile
import unittest

import mrcfile
import numpy as np

from emtools.metadata import StarFile, Table

from emwrap.base.config import ProcessingConfig
from emwrap.base.tilt_analyze import TiltAnalyzePipeline
from emwrap.base.tilt_thumbnails import TiltThumbnailWriter

TS = 'TS_01'
INPUT_JOB = 'WarpTsAlign/job002'
ANGLES = [-6, -3, 0, 3, 6]
ALIGNMENT = ['rlnTomoXTilt', 'rlnTomoYTilt', 'rlnTomoZRot',
             'rlnTomoXShiftAngst', 'rlnTomoYShiftAngst']


class TestTiltAnalyzeAligned(unittest.TestCase):
    def setUp(self):
        self.cwd = os.getcwd()
        self.tmp = tempfile.mkdtemp(prefix='emwrap_tilt_analyze_')
        os.chdir(self.tmp)
        self.output = 'EMwrap/job003'
        for folder in ['tilt_series', 'average']:
            os.makedirs(os.path.join(INPUT_JOB, folder))
        os.makedirs(self.output)

    def tearDown(self):
        os.chdir(self.cwd)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _writeInput(self, aligned):
        """ Tilt series of an input job, with the alignment of each tilt
        and the aligned stack of the tilt series if aligned. """
        rng = np.random.default_rng(1)
        columns = ['rlnTomoTiltMovieIndex', 'rlnMicrographMovieName',
                   'rlnTomoNominalStageTiltAngle', 'rlnCtfPowerSpectrum',
                   'rlnMicrographName', 'rlnAccumMotionTotal', 'rlnDefocusU',
                   'rlnDefocusV', 'rlnCtfMaxResolution']
        tsTable = Table(columns + (ALIGNMENT if aligned else []))
        for i, angle in enumerate(ANGLES):
            avg = os.path.join(INPUT_JOB, 'average', f'{TS}_{i:03d}.mrc')
            with mrcfile.new(avg, overwrite=True) as mrc:
                mrc.set_data(rng.normal(size=(128, 128)).astype(np.float32))
            values = [i + 1, f'data/{TS}_{i:03d}.eer', angle, 'None', avg,
                      5.0, 20000, 19000, 6.0]
            if aligned:
                values += [0.0, angle, 85.0, 1.5 * i, -2.0 * i]
            tsTable.addRowValues(*values)
        tsStar = os.path.join(INPUT_JOB, 'tilt_series', f'{TS}.star')
        with StarFile(tsStar, 'w') as sf:
            sf.writeTable(TS, tsTable)

        columns = ['rlnTomoName', 'rlnTomoTiltSeriesStarFile', 'rlnTomoTiltSeriesPixelSize']
        values = [TS, tsStar, 1.5]
        if aligned:
            columns.append('rlnTiltSeriesAligned')
            values.append(os.path.join(INPUT_JOB, f'{TS}_aligned.mrc'))
        globalTable = Table(columns)
        globalTable.addRowValues(*values)
        name = 'aligned_tilt_series.star' if aligned else 'tilt_series.star'
        inputStar = os.path.join(INPUT_JOB, name)
        with StarFile(inputStar, 'w') as sf:
            sf.writeTable('global', globalTable)
        return inputStar, tsStar

    def _analyze(self, inputStar):
        TiltAnalyzePipeline({'input_tiltseries': inputStar, 'threads': 1,
                             'wait.timeout': 1, 'wait.sleep': 1}, self.output).run()
        self.assertTrue(os.path.exists(os.path.join(self.output, 'RELION_JOB_EXIT_SUCCESS')))
        outputStar = os.path.join(self.output, TiltAnalyzePipeline.OUTPUT_STAR)
        analysis = StarFile.getTableFromFile('analysis', outputStar, guessType=False)[0]
        rows = StarFile.getTableFromFile('global', outputStar, guessType=False)
        return analysis, rows

    def test_aligned_tilt_series(self):
        inputStar, tsStar = self._writeInput(aligned=True)
        analysis, rows = self._analyze(inputStar)
        self.assertEqual(analysis.emwInputTiltSeries, inputStar)
        self.assertEqual([(r.rlnTomoName, r.rlnTomoTiltSeriesStarFile, int(r.emwTilts))
                          for r in rows], [(TS, tsStar, len(ANGLES))])
        # The jpegs of every tilt and the image measures of the tilt series
        thumbnails = analysis.emwThumbnailsFolder
        for i in range(len(ANGLES)):
            for suffix in ['', '_medium']:
                self.assertTrue(os.path.exists(
                    os.path.join(thumbnails, f'{TS}_{i:03d}{suffix}.jpg')))
        with open(rows[0].emwImageQcFile) as f:
            self.assertTrue(json.load(f))

    def test_same_analysis_as_before_alignment(self):
        """ The alignment is not used: same measures with and without it. """
        measures = []
        for aligned in [False, True]:
            inputStar, _ = self._writeInput(aligned)
            _, rows = self._analyze(inputStar)
            with open(rows[0].emwImageQcFile) as f:
                measures.append(json.load(f))
            shutil.rmtree(self.output)
            os.makedirs(self.output)
        self.assertEqual(measures[0], measures[1])

    def _writeStackInput(self):
        """ Aligned tilt series as AreTomo3 writes them: the tilt averages
        are the images of the tilt series stack ('N@stack'), without a
        power spectrum each. """
        job = 'Aretomo3/job002'
        os.makedirs(os.path.join(job, 'tilt_series', TS))
        stack = os.path.join(job, 'tilt_series', TS, f'{TS}.mrcs')
        rng = np.random.default_rng(1)
        data = rng.normal(size=(len(ANGLES), 128, 128)).astype(np.float32)
        # Each tilt brighter than the one before, to tell them apart
        data += np.arange(len(ANGLES), dtype=np.float32)[:, None, None] * 10
        with mrcfile.new(stack, overwrite=True) as mrc:
            mrc.set_data(data)
        tsTable = Table(['rlnTomoTiltMovieIndex', 'rlnMicrographMovieName',
                         'rlnTomoNominalStageTiltAngle', 'rlnCtfPowerSpectrum',
                         'rlnMicrographName', 'rlnCtfImage', 'rlnDefocusU'] + ALIGNMENT)
        for i, angle in enumerate(ANGLES):
            tsTable.addRowValues(i + 1, f'data/{TS}_{i:03d}.eer', angle, '""',
                                 f'{i + 1}@{stack}', f'{i + 1}@{stack[:-5]}_CTF.mrcs',
                                 20000, 0.0, angle, 85.0, 1.5 * i, -2.0 * i)
        tsStar = os.path.join(job, 'tilt_series', f'{TS}.star')
        with StarFile(tsStar, 'w') as sf:
            sf.writeTable(TS, tsTable)
        globalTable = Table(['rlnTomoName', 'rlnTomoTiltSeriesStarFile',
                             'rlnTomoTiltSeriesPixelSize', 'rlnTiltSeriesAligned'])
        globalTable.addRowValues(TS, tsStar, 1.5, stack)
        inputStar = os.path.join(job, 'aligned_tilt_series.star')
        with StarFile(inputStar, 'w') as sf:
            sf.writeTable('global', globalTable)
        return inputStar, stack, data

    def test_stack_tilts(self):
        """ AreTomo3: a jpeg per image of the stack, named after it. """
        inputStar, stack, data = self._writeStackInput()
        analysis, rows = self._analyze(inputStar)
        self.assertEqual(int(rows[0].emwTilts), len(ANGLES))
        thumbnails = analysis.emwThumbnailsFolder
        names = [f'{TS}_s{i + 1:03d}' for i in range(len(ANGLES))]
        for i, name in enumerate(names):
            self.assertEqual(TiltThumbnailWriter.tilt_name(f'{i + 1}@{stack}'), name)
            for suffix in ['', '_medium']:
                self.assertTrue(os.path.exists(os.path.join(thumbnails, f'{name}{suffix}.jpg')))
            np.testing.assert_array_equal(
                TiltThumbnailWriter.read_tilt(f'{i + 1}@{stack}'), data[i])
        self.assertEqual(sorted(f for f in os.listdir(thumbnails) if f.endswith('.jpg')),
                         sorted(f'{n}{s}.jpg' for n in names for s in ['', '_medium']))
        # The measures of each tilt go by the same name
        with open(rows[0].emwImageQcFile) as f:
            self.assertEqual([t['name'] for t in json.load(f)['tilts']], names)
        with self.assertRaises(ValueError):
            TiltThumbnailWriter.read_tilt(f'{len(ANGLES) + 1}@{stack}')

    def test_tilt_names(self):
        name = TiltThumbnailWriter.tilt_name
        self.assertEqual(name('Warp/job002/average/TS_01_003_9.0.mrc'), 'TS_01_003_9.0')
        self.assertEqual(name('12@Aretomo3/job015/tilt_series/TS_01/TS_01.mrcs'), 'TS_01_s012')
        self.assertEqual(name('000012@a/TS_01_EVN.mrcs'), 'TS_01_EVN_s012')
        self.assertEqual(name(''), '')
        self.assertEqual(TiltThumbnailWriter.source_file('3@a/b.mrcs'), 'a/b.mrcs')
        self.assertEqual(TiltThumbnailWriter.source_file('a/b.mrc'), 'a/b.mrc')

    def test_form_accepts_both(self):
        form = ProcessingConfig.get_job_form('emw-tilt-analyze')
        param = next(p for s in form['sections'] for p in s['params']
                     if p.get('name') == 'input_tiltseries')
        self.assertEqual([c.strip() for c in param['pointerClass'].split(',')],
                         ['TiltSeries', 'TiltSeriesAligned'])


if __name__ == '__main__':
    unittest.main()
