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
Tilt series of a Warp folder (their XML files) written in the RELION data
model, with ``relion-warp-convert export``.

The converter takes a RELION tilt-series set (or tomograms.star) and the XML
files, and writes a new set with the alignment of the XML files: tilt angle,
tilt-axis angle and shifts of every tilt, and the image warp (GridMovementX/Y)
as the spline deformation of RELION (rlnTomoDeformation columns), which
RELION applies in Extract subtomos and Reconstruct particle.

It is used after Miss-Alignment and after M. M also refines the defocus and
the astigmatism of every tilt, which the converter does not write: they are
read here from the XML files (see ``xml_defocus``) and given to every tilt
by the name of its movie, not by its position in the file.

Not written, because RELION has no model for them: the stage angles of every
tilt refined by M (GridAngleX/Y/Z: in Warp they rotate the particle in a tilt
without moving it) and the magnification correction.

The converter is a program of its own (https://github.com/3dem/relion-warp-convert,
it only needs warpylib): its launcher is the one given in the form of the job
or the one of RELION_WARP_CONVERT in EMWRAP_CONFIG['programs'], see
``converter_launcher``.
"""

import os

from emtools.utils import Color, Path
from emtools.jobs import Args
from emtools.metadata import StarFile, Table, WarpXml

from emwrap.base import ProcessingConfig


CONVERTER = 'relion-warp-convert'
# Program of EMWRAP_CONFIG['programs'] with the launcher of the converter,
# and parameter of the jobs to give another one
CONVERTER_PROGRAM = 'RELION_WARP_CONVERT'
CONVERTER_LAUNCHER_ARG = 'launcher_relion_warp_convert'
# Used when the converter has no program of its own: it is often installed
# in the environment of Miss-Alignment (as its README suggests)
CONVERTER_FALLBACK_PROGRAM = 'MISSALIGNMENT'

TS_STAR_COLUMN = 'rlnTomoTiltSeriesStarFile'
# Columns of the 'global' table that the converter sets with the image warp
DEFORMATION_COLUMNS = [
    'rlnTomoDeformationGridSizeX',
    'rlnTomoDeformationGridSizeY',
    'rlnTomoDeformationType',
]
# Tilt series written from the XML files of an M source (job folder)
REFINED_STAR = 'refined_tilt_series.star'
# Columns of a tilt-series STAR file with the movie of every tilt (the first
# one found is used), to find the tilt in the XML file (its MoviePath)
TILT_MOVIE_COLUMNS = ['rlnMicrographMovieName', 'rlnMicrographName']


def tilt_key(movie):
    """ What identifies a tilt in the XML file and in the tilt-series STAR
    file: the name of its movie, without folder and extension. """
    return Path.removeBaseExt(str(movie).strip())


def _tilt_movies(xml):
    """ Keys (see tilt_key) of the tilts of a Warp tilt-series XML file, in
    the order of the file (the one of its grids). """
    text = xml.get(xml.root, 'MoviePath', default='')
    if isinstance(text, dict):
        text = text.get('#text', '')
    return [tilt_key(line) for line in (text or '').splitlines()
            if line.strip()]


def _tilt_values(xml, name, nTilts):
    """ Values of a Warp grid of a tilt series, one per tilt, or None if the
    grid does not hold one value per tilt (or the same for all). """
    grid = xml.getGrid('TiltSeries', name)
    depth, height, width = grid.shape
    if height != 1 or width != 1:
        return None
    values = grid[:, 0, 0]
    if depth == 1:
        return [float(values[0])] * nTilts
    return [float(v) for v in values] if depth == nTilts else None


def xml_defocus(xmlFile):
    """ Defocus of every tilt in a Warp tilt-series XML file, as Warp writes
    it for RELION: {tilt (see tilt_key): (rlnDefocusU, rlnDefocusV,
    rlnDefocusAngle)}, in Angstroms and degrees. All the tilts of the file,
    also the ones not used (UseTilt False).

    Warp keeps the defocus (GridCTF) and the astigmatism (GridCTFDefocusDelta)
    in micrometers: U and V are the defocus plus and minus half the
    astigmatism. Returns None if the file does not have a value per tilt.
    """
    xml = WarpXml(xmlFile)
    tilts = _tilt_movies(xml)
    if not tilts:
        return None
    if len(set(tilts)) != len(tilts):
        raise ValueError(f"Tilts with the same movie name in {xmlFile}")
    try:
        defocus = _tilt_values(xml, 'GridCTF', len(tilts))
        delta = _tilt_values(xml, 'GridCTFDefocusDelta', len(tilts))
        angle = _tilt_values(xml, 'GridCTFDefocusAngle', len(tilts))
    except KeyError:
        return None
    if defocus is None or delta is None or angle is None:
        return None
    return {tilt: ((d + a / 2) * 1e4, (d - a / 2) * 1e4, ang)
            for tilt, d, a, ang in zip(tilts, defocus, delta, angle)}


def fix_converted_table(table, defocus=None, fixPaths=None):
    """ Table of a tilt series written by the converter, as RELION needs it:
    - rlnTomoYTilt with the opposite sign (Warp's tilt angles are inverted).
    - Paths made relative to the project ('fixPaths': function of a row dict).
    - With 'defocus' (see xml_defocus), the defocus of every tilt: the one
      of the tilt of the XML file with the same movie, whatever the order
      of the tilts in both files and the tilts that only the XML file has.
    """
    columns = table.getColumnNames()
    if 'rlnTomoYTilt' not in columns:
        raise ValueError("Tilt-series STAR file without rlnTomoYTilt")
    movieColumn = None
    if defocus is not None:
        movieColumn = next(
            (c for c in TILT_MOVIE_COLUMNS if c in columns), None)
        if movieColumn is None:
            raise ValueError(
                f"Tilt-series STAR file without the movie of every tilt "
                f"({TILT_MOVIE_COLUMNS[0]}), needed to give each tilt its "
                f"defocus")

    newTable = Table(columns)
    for row in table:
        values = row._asdict()
        if defocus is not None:
            tilt = tilt_key(values[movieColumn])
            if tilt not in defocus:
                raise ValueError(
                    f"Tilt {tilt} is not in the XML file ({len(defocus)} "
                    f"tilts): its defocus can not be set")
        if fixPaths is not None:
            values = fixPaths(values)
        values['rlnTomoYTilt'] = -float(values['rlnTomoYTilt'])
        if defocus is not None:
            u, v, angle = defocus[tilt]
            values.update(rlnDefocusU=round(u, 2), rlnDefocusV=round(v, 2),
                          rlnDefocusAngle=round(angle, 3))
            if 'rlnCtfAstigmatism' in columns:
                values['rlnCtfAstigmatism'] = round(abs(u - v), 2)
        newTable.addRowValues(**values)
    return newTable


def _write_table(tableName, table, starFile):
    """ Written then renamed: the file must never be seen half written. """
    tmpFile = starFile + '.tmp'
    with StarFile(tmpFile, 'w') as sf:
        sf.writeTable(tableName, table, computeFormat='left', timeStamp=True)
    os.replace(tmpFile, starFile)


def converter_launcher(pipeline, fallback=None):
    """ Launcher of relion-warp-convert: the one given in the form of the
    job ('launcher_relion_warp_convert') or the one of its own program in
    EMWRAP_CONFIG['programs'] (RELION_WARP_CONVERT). If that program is not
    defined, 'fallback' (a launcher) or the launcher of Miss-Alignment, for
    the installations that have the converter in its environment. """
    args = getattr(pipeline, '_args', None) or {}
    if launcher := str(args.get(CONVERTER_LAUNCHER_ARG, '') or '').strip():
        return launcher

    programs = ProcessingConfig.get_programs()

    def _defined(program):
        return bool(programs.get(program, {}).get('launcher', ''))

    if _defined(CONVERTER_PROGRAM):
        return pipeline.get_launcher(CONVERTER_PROGRAM)
    if fallback:
        return fallback
    if _defined(CONVERTER_FALLBACK_PROGRAM):
        return pipeline.get_launcher(CONVERTER_FALLBACK_PROGRAM)
    raise Exception(
        f"No launcher for {CONVERTER}: define the program "
        f"{CONVERTER_PROGRAM} in EMWRAP_CONFIG['programs'] (or "
        f"{CONVERTER_FALLBACK_PROGRAM}, if the converter is installed in "
        f"its environment).")


def export_to_relion(pipeline, batch, xmlFolder, inputStar, outputStar,
                     launcher=None, defocus=False):
    """ Write the tilt series of 'inputStar' with the alignment of the XML
    files of 'xmlFolder' (a folder of XML files or a Miss-Alignment run):
    'outputStar' and one STAR file per tilt series in the 'tilt_series'
    folder next to it, with paths relative to the project.

    With 'defocus', the defocus of every tilt is also taken from the XML
    files (tilt series refined by M), matching the tilts by their movie. A
    tilt series whose defocus can not be taken stops the job: its output
    would have the tilt series of M with the CTF of before M. Returns the
    number of tilt series.
    """
    launcher = launcher or converter_launcher(pipeline)
    args = Args({
        CONVERTER: '',
        'export': '',
        '--run-directory': os.path.abspath(xmlFolder),
        '--input-star': os.path.abspath(inputStar),
        '--output-star': os.path.abspath(outputStar),
    })
    pipeline.log(f"Running {CONVERTER} export: run_directory={xmlFolder}, "
                 f"input_star={inputStar}, output_star={outputStar}")
    pipeline.batch_execute('relion_warp_convert_export', batch, args,
                           launcher=launcher)
    if not os.path.isfile(outputStar):
        raise FileNotFoundError(
            f"{CONVERTER} export finished but did not create: {outputStar}")

    # The converter writes absolute paths (it is given absolute arguments)
    pipeline.relativizeStar(outputStar)

    table = StarFile.getTableFromFile('global', outputStar, guessType=False)
    for row in table:
        name = row.rlnTomoName
        starFile = getattr(row, TS_STAR_COLUMN)
        tsTable = StarFile.getTableFromFile(name, starFile, guessType=False)
        if tsTable is None or len(tsTable) == 0:
            raise ValueError(f"Empty tilt-series STAR file of {name}: {starFile}")
        tsDefocus = None
        if defocus:
            xmlFile = os.path.join(xmlFolder, f'{name}.xml')
            tsDefocus = xml_defocus(xmlFile)
            if tsDefocus is None:
                raise Exception(
                    f"The defocus of the tilt series {name} can not be "
                    f"taken from its XML file (no value per tilt): {xmlFile}")
        try:
            newTable = fix_converted_table(tsTable, defocus=tsDefocus,
                                           fixPaths=pipeline.relativizePaths)
        except ValueError as e:
            raise Exception(f"Tilt series {name} ({starFile}): {e}")
        _write_table(name, newTable, starFile)

    pipeline.log(f"Tilt series written in the RELION data model: "
                 f"{Color.green(len(table))}"
                 + (", with the defocus of every tilt of the XML files"
                    if defocus else ""))
    return len(table)


def write_refined_tilt_series(pipeline, batch, xmlFolder, inputStar, names):
    """ Write in the job folder the tilt series 'names' of 'inputStar' as M
    refined them (XML files of 'xmlFolder'): image warp and defocus of every
    tilt. Returns the STAR file (REFINED_STAR), read by refined_tilt_series.
    """
    names = set(names)
    inputTable = StarFile.getTableFromFile('global', inputStar, guessType=False)
    subset = Table(inputTable.getColumnNames())
    for row in inputTable:
        if row.rlnTomoName in names:
            subset.addRow(row)
    if len(subset) < len(names):
        raise Exception(f"{len(names) - len(subset)} tilt series to convert "
                        f"are not in {inputStar}")

    # Only the tilt series asked for are given to the converter
    subsetStar = batch.join('tmp_refined_input.star')
    with StarFile(subsetStar, 'w') as sf:
        sf.writeTable('global', subset)
    outputStar = batch.join(REFINED_STAR)
    try:
        export_to_relion(pipeline, batch, xmlFolder, subsetStar, outputStar,
                         defocus=True)
    finally:
        os.remove(subsetStar)
    return outputStar


def join_refined_tilt_series(starFiles, outputStar):
    """ Write in 'outputStar' the tilt series of several files written by
    write_refined_tilt_series (one per source of a population), which keep
    their STAR files where they are. """
    joined = None
    for starFile in starFiles:
        table = StarFile.getTableFromFile('global', starFile, guessType=False)
        if joined is None:
            joined = Table(table.getColumnNames())
        elif table.getColumnNames() != joined.getColumnNames():
            raise Exception(
                f"The tilt series of {starFile} do not have the columns of "
                f"{starFiles[0]}: {table.getColumnNames()}")
        for row in table:
            joined.addRow(row)
    _write_table('global', joined, outputStar)
    return outputStar


def refined_tilt_series(starFile):
    """ {tilt series name: {column: value}} with the columns of the 'global'
    table to set in a tomograms.star for the tilt series of 'starFile'
    (written by write_refined_tilt_series): their STAR file and their image
    warp. Empty if the file does not exist. """
    if not os.path.isfile(starFile):
        return {}
    table = StarFile.getTableFromFile('global', starFile, guessType=False)
    columns = [TS_STAR_COLUMN] + [c for c in DEFORMATION_COLUMNS
                                  if c in table.getColumnNames()]
    return {row.rlnTomoName: {c: getattr(row, c) for c in columns}
            for row in table}


def refined_columns(columns, refined):
    """ 'columns' of a 'global' table plus the ones that 'refined' (see
    refined_tilt_series) sets and are missing. """
    new = {c for values in refined.values() for c in values}
    return list(columns) + [c for c in [TS_STAR_COLUMN] + DEFORMATION_COLUMNS
                            if c in new and c not in columns]
