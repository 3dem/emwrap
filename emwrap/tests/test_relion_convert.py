# **************************************************************************
# *
# * Authors:      Daniel Marchan Torres (danielmarchan3@gmail.com)
# *
# * This program is free software; you can redistribute it and/or modify
# * it under the terms of the GNU General Public License as published by
# * the Free Software Foundation; either version 3 of the License, or
# * (at your option) any later version.
# *
# **************************************************************************

""" Tilt series of Warp XML files written in the RELION data model. """

import os
import tempfile
import unittest
from unittest import mock

from emtools.metadata import StarFile, Table

from emwrap.warp import relion_convert as rc


def _grid(name, values):
    nodes = ''.join(f'<Node X="0" Y="0" Z="{i}" Value="{v}" />'
                    for i, v in enumerate(values))
    return (f'<{name} Width="1" Height="1" Depth="{len(values)}">'
            f'{nodes}</{name}>')


def _xml(path, defocus, delta, angle, movies=('a', 'b')):
    """ Warp tilt-series file with the tilts 'movies', in that order. """
    moviePath = '\n'.join(f'../warp_frameseries/{m}.eer' for m in movies)
    with open(path, 'w') as f:
        f.write('<TiltSeries>' + f'<MoviePath>{moviePath}</MoviePath>'
                + _grid('GridCTF', defocus)
                + _grid('GridCTFDefocusDelta', delta)
                + _grid('GridCTFDefocusAngle', angle) + '</TiltSeries>')


def _write(path, tableName, columns, rows):
    table = Table(columns)
    for row in rows:
        table.addRowValues(*row)
    with StarFile(path, 'w') as sf:
        sf.writeTable(tableName, table)


TS_COLUMNS = ['rlnMicrographMovieName', 'rlnMicrographName', 'rlnTomoYTilt',
              'rlnDefocusU', 'rlnDefocusV', 'rlnDefocusAngle', 'rlnCtfAstigmatism',
              'rlnTomoDeformationCoefficients']


PROGRAMS = {'RELION_WARP_CONVERT': {'launcher': 'convert.sh'},
            'MISSALIGNMENT': {'launcher': 'missalignment.sh'},
            'WARP': {'launcher': 'warp.sh'}}


class FakePipeline:
    """ Runs a fake converter: writes the files that the real one would. """
    def __init__(self, project):
        self.project = project
        self.commands = []

    def get_launcher(self, program):
        return f'{program}.sh'

    def log(self, *args, **kwargs):
        pass

    def batch_execute(self, label, batch, args, launcher=None):
        self.commands.append((label, dict(args), launcher))
        outputStar = args['--output-star']
        tsFolder = os.path.join(os.path.dirname(outputStar), 'tilt_series')
        os.makedirs(tsFolder, exist_ok=True)
        table = StarFile.getTableFromFile('global', args['--input-star'],
                                          guessType=False)
        rows = []
        for row in table:
            tsStar = os.path.join(tsFolder, f'{row.rlnTomoName}.star')
            _write(tsStar, row.rlnTomoName, TS_COLUMNS, [
                ('frames/a.eer', os.path.join(self.project, 'frames/a.mrc'),
                 '60.0', '1.0', '2.0', '3.0', '1.0', '[0.5,-0.25]'),
                ('frames/b.eer', os.path.join(self.project, 'frames/b.mrc'),
                 '-57.0', '1.0', '2.0', '3.0', '1.0', '[0.1,0.2]')])
            rows.append((row.rlnTomoName, tsStar, '3', '3', 'spline'))
        _write(outputStar, 'global',
               ['rlnTomoName', rc.TS_STAR_COLUMN] + rc.DEFORMATION_COLUMNS,
               rows)

    def _relative(self, values):
        return {k: (os.path.relpath(v, self.project)
                    if isinstance(v, str) and os.path.isabs(v) else v)
                for k, v in values.items()}

    relativizePaths = _relative

    def relativizeStar(self, starFile):
        table = StarFile.getTableFromFile('global', starFile, guessType=False)
        new = Table(table.getColumnNames())
        for row in table:
            new.addRowValues(**self._relative(row._asdict()))
        with StarFile(starFile, 'w') as sf:
            sf.writeTable('global', new)


class FakeBatch:
    def __init__(self, path):
        self.path = path

    def join(self, *p):
        return os.path.join(self.path, *p)


class TestXmlDefocus(unittest.TestCase):
    def test_defocus(self):
        with tempfile.TemporaryDirectory() as tmp:
            fn = os.path.join(tmp, 'TS_1.xml')
            _xml(fn, [2.5, 2.6], [0.2, 0.1], [2.0, -11.4])
            defocus = rc.xml_defocus(fn)
            # By the movie of the tilt (no folder, no extension). Warp:
            # micrometers, U and V = defocus +- half the astigmatism
            self.assertEqual(sorted(defocus), ['a', 'b'])
            for value, expected in zip(defocus['a'] + defocus['b'],
                                       [26000, 24000, 2.0, 26500, 25500, -11.4]):
                self.assertAlmostEqual(value, expected, places=3)
            # A single value is the one of every tilt
            _xml(fn, [2.5], [0.2], [2.0], movies='abc')
            defocus = rc.xml_defocus(fn)
            self.assertEqual(len(defocus), 3)
            self.assertAlmostEqual(defocus['c'][1], 24000, places=3)
            # Not one value per tilt, no CTF grids or no tilts: nothing to write
            _xml(fn, [2.5, 2.6], [0.2, 0.1], [2.0, 2.0], movies='abc')
            self.assertIsNone(rc.xml_defocus(fn))
            with open(fn, 'w') as f:
                f.write('<TiltSeries><MoviePath>a.eer\nb.eer</MoviePath></TiltSeries>')
            self.assertIsNone(rc.xml_defocus(fn))
            with open(fn, 'w') as f:
                f.write('<TiltSeries></TiltSeries>')
            self.assertIsNone(rc.xml_defocus(fn))
            # Two tilts that can not be told apart
            _xml(fn, [2.5, 2.6], [0.2, 0.1], [2.0, 2.0], movies='aa')
            with self.assertRaises(ValueError):
                rc.xml_defocus(fn)


class TestConvertedTable(unittest.TestCase):
    def _table(self):
        table = Table(TS_COLUMNS)
        table.addRowValues('frames/a.eer', 'a.mrc', '60.0', '1.0', '2.0', '3.0', '1.0', '[0.5]')
        table.addRowValues('frames/b.eer', 'b.mrc', '-57.0', '1.0', '2.0', '3.0', '1.0', '[0.1]')
        return table

    def test_tilt_sign(self):
        rows = list(rc.fix_converted_table(self._table()))
        self.assertEqual([float(r.rlnTomoYTilt) for r in rows], [-60.0, 57.0])
        # Nothing else changes
        self.assertEqual(rows[0].rlnDefocusU, '1.0')
        self.assertEqual(rows[1].rlnTomoDeformationCoefficients, '[0.1]')

    def test_defocus(self):
        # The tilts of the XML file in another order, and one more (a tilt
        # not used): each tilt of the table gets the defocus of its movie
        defocus = {'b': (26500.0, 25500.0, -11.4), 'x': (1.0, 1.0, 0.0),
                   'a': (26000.0, 24000.0, 2.0)}
        rows = list(rc.fix_converted_table(self._table(), defocus=defocus))
        self.assertEqual([float(r.rlnDefocusU) for r in rows], [26000, 26500])
        self.assertEqual([float(r.rlnDefocusV) for r in rows], [24000, 25500])
        self.assertEqual([float(r.rlnDefocusAngle) for r in rows], [2.0, -11.4])
        self.assertEqual([float(r.rlnCtfAstigmatism) for r in rows], [2000, 1000])
        # A tilt that is not in the XML file
        with self.assertRaises(ValueError) as ctx:
            rc.fix_converted_table(self._table(), defocus={'a': (1.0, 1.0, 0.0)})
        self.assertIn('Tilt b', str(ctx.exception))

    def test_defocus_by_micrograph(self):
        """ Without the movie column, the tilt is found by its micrograph;
        without any of them the defocus can not be given. """
        table = Table(TS_COLUMNS[1:])
        table.addRowValues('avg/b.mrc', '-57.0', '1.0', '2.0', '3.0', '1.0', '[0.1]')
        defocus = {'a': (26000.0, 24000.0, 2.0), 'b': (26500.0, 25500.0, -11.4)}
        rows = list(rc.fix_converted_table(table, defocus=defocus))
        self.assertEqual(float(rows[0].rlnDefocusU), 26500)
        with self.assertRaises(ValueError):
            rc.fix_converted_table(Table(['rlnTomoYTilt']), defocus=defocus)

    def test_no_tilt_column(self):
        with self.assertRaises(ValueError):
            rc.fix_converted_table(Table(['rlnMicrographName']))


class TestConverterLauncher(unittest.TestCase):
    """ The converter is a program of its own; installations without it in
    the configuration use the launcher of Miss-Alignment. """

    def _launcher(self, programs, args=None, **kwargs):
        pipeline = FakePipeline('.')
        if args is not None:
            pipeline._args = args
        with mock.patch.object(rc.ProcessingConfig, 'get_programs',
                               return_value=programs):
            return rc.converter_launcher(pipeline, **kwargs)

    def test_launcher_of_the_job(self):
        """ The launcher given in the form goes first. """
        args = {rc.CONVERTER_LAUNCHER_ARG: ' my_convert.sh '}
        self.assertEqual(self._launcher(PROGRAMS, args, fallback='my_miss.sh'),
                         'my_convert.sh')
        self.assertEqual(self._launcher({}, args), 'my_convert.sh')
        # Left empty: the one of the configuration
        self.assertEqual(
            self._launcher(PROGRAMS, {rc.CONVERTER_LAUNCHER_ARG: ''}),
            'RELION_WARP_CONVERT.sh')

    def test_own_program(self):
        self.assertEqual(self._launcher(PROGRAMS), 'RELION_WARP_CONVERT.sh')
        # Also for a job with its own Miss-Alignment launcher
        self.assertEqual(self._launcher(PROGRAMS, fallback='my_miss.sh'),
                         'RELION_WARP_CONVERT.sh')

    def test_missalignment_environment(self):
        programs = {k: v for k, v in PROGRAMS.items()
                    if k != rc.CONVERTER_PROGRAM}
        self.assertEqual(self._launcher(programs), 'MISSALIGNMENT.sh')
        self.assertEqual(self._launcher(programs, fallback='my_miss.sh'),
                         'my_miss.sh')
        # A program without launcher is not a configured one
        programs[rc.CONVERTER_PROGRAM] = {'launcher': ''}
        self.assertEqual(self._launcher(programs), 'MISSALIGNMENT.sh')

    def test_not_configured(self):
        with self.assertRaises(Exception) as ctx:
            self._launcher({'WARP': {'launcher': 'warp.sh'}})
        self.assertIn('RELION_WARP_CONVERT', str(ctx.exception))
        self.assertIn('MISSALIGNMENT', str(ctx.exception))


class TestRefinedTiltSeries(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.object(rc.ProcessingConfig, 'get_programs',
                                    return_value=PROGRAMS)
        patcher.start()
        self.addCleanup(patcher.stop)
        self._tmp = tempfile.TemporaryDirectory()
        self.project = os.path.realpath(self._tmp.name)
        self.cwd = os.getcwd()
        os.chdir(self.project)
        self.job = 'WarpReconstruct/job002'
        os.makedirs(self.job)
        os.makedirs('Rec/job001/warp_tiltseries')
        self.xmlFolder = 'Rec/job001/warp_tiltseries'
        _xml(f'{self.xmlFolder}/TS_2.xml', [2.5], [0.2], [2.0])
        # (the tilts of TS_1 in the opposite order of the converted file)
        _xml(f'{self.xmlFolder}/TS_1.xml', [2.6, 2.5], [0.1, 0.2], [-11.4, 2.0],
             movies='ba')
        self.inputStar = 'Rec/job001/tomograms.star'
        _write(self.inputStar, 'global',
               ['rlnTomoName', rc.TS_STAR_COLUMN, 'rlnTomoHand'],
               [(f'TS_{i}', f'Align/job000/tilt_series/TS_{i}.star', '-1')
                for i in (1, 2, 3)])

    def tearDown(self):
        os.chdir(self.cwd)
        self._tmp.cleanup()

    def test_write_and_read(self):
        pipeline = FakePipeline(self.project)
        batch = FakeBatch(self.job)
        star = rc.write_refined_tilt_series(
            pipeline, batch, self.xmlFolder, self.inputStar, ['TS_1', 'TS_2'])
        self.assertEqual(star, f'{self.job}/{rc.REFINED_STAR}')

        # The converter with its own launcher and only the tilt series
        # asked for, its input removed afterwards
        label, args, launcher = pipeline.commands[0]
        self.assertEqual(launcher, 'RELION_WARP_CONVERT.sh')
        self.assertIn('export', args)
        self.assertTrue(os.path.isabs(args['--run-directory']))
        self.assertFalse(os.path.exists(args['--input-star']))

        refined = rc.refined_tilt_series(star)
        self.assertEqual(sorted(refined), ['TS_1', 'TS_2'])
        tsStar = f'{self.job}/tilt_series/TS_1.star'
        self.assertEqual(refined['TS_1'], {
            rc.TS_STAR_COLUMN: tsStar,
            'rlnTomoDeformationGridSizeX': '3',
            'rlnTomoDeformationGridSizeY': '3',
            'rlnTomoDeformationType': 'spline'})

        rows = list(StarFile.getTableFromFile('TS_1', tsStar, guessType=False))
        self.assertEqual(rows[0].rlnMicrographName, 'frames/a.mrc')
        self.assertEqual([float(r.rlnTomoYTilt) for r in rows], [-60.0, 57.0])
        self.assertEqual([float(r.rlnDefocusU) for r in rows], [26000, 26500])
        self.assertEqual(rows[0].rlnTomoDeformationCoefficients, '[0.5,-0.25]')
        rows = list(StarFile.getTableFromFile(
            'TS_2', f'{self.job}/tilt_series/TS_2.star', guessType=False))
        self.assertEqual([float(r.rlnDefocusV) for r in rows], [24000, 24000])

        # Columns of the tomograms.star: the missing ones are added
        self.assertEqual(
            rc.refined_columns(['rlnTomoName', rc.TS_STAR_COLUMN], refined),
            ['rlnTomoName', rc.TS_STAR_COLUMN] + rc.DEFORMATION_COLUMNS)
        columns = ['rlnTomoName', rc.TS_STAR_COLUMN] + rc.DEFORMATION_COLUMNS
        self.assertEqual(rc.refined_columns(columns, refined), columns)
        self.assertEqual(rc.refined_columns(columns, {}), columns)

    def test_join(self):
        """ The tilt series of two sources of a population in one list. """
        columns = ['rlnTomoName', rc.TS_STAR_COLUMN, 'rlnTomoDeformationType']
        a, b = f'{self.job}/a.star', f'{self.job}/b.star'
        _write(a, 'global', columns,
               [('TS_1', f'{self.job}/sources/A/tilt_series/TS_1.star', 'spline'),
                ('TS_2', f'{self.job}/sources/A/tilt_series/TS_2.star', 'spline')])
        _write(b, 'global', columns,
               [('TS_3', f'{self.job}/sources/B/tilt_series/TS_3.star', 'spline')])
        star = rc.join_refined_tilt_series([a, b], f'{self.job}/{rc.REFINED_STAR}')
        refined = rc.refined_tilt_series(star)
        self.assertEqual(sorted(refined), ['TS_1', 'TS_2', 'TS_3'])
        self.assertEqual(refined['TS_3'][rc.TS_STAR_COLUMN],
                         f'{self.job}/sources/B/tilt_series/TS_3.star')

        _write(b, 'global', columns[:2],
               [('TS_3', f'{self.job}/sources/B/tilt_series/TS_3.star')])
        with self.assertRaises(Exception) as ctx:
            rc.join_refined_tilt_series([a, b], f'{self.job}/other.star')
        self.assertIn('do not have the columns', str(ctx.exception))

    def test_missing(self):
        pipeline = FakePipeline(self.project)
        with self.assertRaises(Exception):
            rc.write_refined_tilt_series(
                pipeline, FakeBatch(self.job), self.xmlFolder, self.inputStar,
                ['TS_1', 'TS_9'])
        self.assertEqual(rc.refined_tilt_series('nothing.star'), {})

    def _refine(self, names=('TS_1',)):
        rc.write_refined_tilt_series(
            FakePipeline(self.project), FakeBatch(self.job), self.xmlFolder,
            self.inputStar, list(names))
        return list(StarFile.getTableFromFile(
            names[0], f'{self.job}/tilt_series/{names[0]}.star', guessType=False))

    def test_defocus_with_unused_tilts(self):
        """ The XML file has a tilt that the tilt series does not (not used
        by Warp): the others get their defocus. """
        _xml(f'{self.xmlFolder}/TS_1.xml', [2.7, 2.5, 2.6], [0.0, 0.2, 0.1],
             [0.0, 2.0, -11.4], movies='cab')
        rows = self._refine()
        self.assertEqual([float(r.rlnDefocusU) for r in rows], [26000, 26500])
        self.assertEqual([float(r.rlnTomoYTilt) for r in rows], [-60.0, 57.0])

    def test_defocus_not_available(self):
        """ A tilt series whose defocus can not be taken from the XML file
        stops the job: it is not left with the defocus of the input. """
        # No value per tilt
        _xml(f'{self.xmlFolder}/TS_1.xml', [2.5, 2.6, 2.7], [0.2] * 3, [2.0] * 3)
        with self.assertRaises(Exception) as ctx:
            self._refine()
        self.assertIn('TS_1', str(ctx.exception))
        # A tilt of the tilt series that is not in the XML file
        _xml(f'{self.xmlFolder}/TS_1.xml', [2.5, 2.6], [0.2] * 2, [2.0] * 2,
             movies='ac')
        with self.assertRaises(Exception) as ctx:
            self._refine()
        self.assertIn('Tilt b', str(ctx.exception))


if __name__ == '__main__':
    unittest.main()
