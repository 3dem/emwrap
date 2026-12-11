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

""" Particles picked by hand on tomograms (emw-manual-pick and its wizard,
ManualPickWizard): a small set of positions chosen by a person, e.g. to
build a first reference from the data. The wizard only picks: the set is
written by the job.

Picks of a tomogram (a row of the 'picks' table, COLUMNS):
    picks: "x,y,z[,label[,confident]]; ..." (format_picks / parse_picks):
        the position in voxels of the tomogram (one decimal), an optional
        label (one of the 'labels' of the job, e.g. the view of the
        particle; empty: none) and whether the pick is a confident one
        (1 / 0, 1 by default).

Voxels. A position is in voxels of the reconstructed tomogram as the
viewers and the jobs take the coordinates of a set (EMhub's coords3d,
emw-warp-export_particles):

    voxel = centred position (A) / pixel size + size / 2
    centred position (A) = (voxel - size / 2) * pixel size

per axis, with the size (rlnTomoSize* / rlnTomoTomogramBinning) and the
pixel size (rlnTomoTiltSeriesPixelSize * rlnTomoTomogramBinning) of the
tomogram's row (tomogram_geometry). The voxel i spans [i, i + 1) and the
coordinate i is drawn at its center, so a point clicked at the position h
of a section is the coordinate h - 0.5.

Input: the tomograms to pick on (tomograms.star), or a coordinates /
particles set (optimisation_set.star): its tomograms and, while the
'picks' table is empty, its particles as the picks (starting_picks: their
positions with the refinement shifts, their emwPickLabel / emwPickConfident
if any), e.g. to go on with the picks of another emw-manual-pick job, to
bring in a set made by hand, or to clean the picks of a picker.

Output of the job:
    particles.star: the picks (table 'particles'): rlnTomoName,
        rlnCenteredCoordinate(X/Y/Z)Angst, rlnAngle(Rot/Tilt/Psi) = 0,
        emwPickLabel (None without one) and emwPickConfident (1 / 0). Only
        those of 'output_labels' (empty: all) and, with 'only_confident',
        the confident ones.
    tomograms.star: a copy of the input one.
    optimisation_set.star (TomoCoordinates): both, e.g. for
        emw-warp-export_particles. That job does not keep the label
        columns, so a set with only some picks (e.g. the clear ones of one
        label) is another job with 'output_labels' / 'only_confident'.
    info.json summary: the picks per tomogram and per label, written and
        left out.
"""

import math
import os
import shutil
from collections import OrderedDict

from emtools.utils import Color
from emtools.metadata import StarFile, Table, RelionStar

from emwrap.base import ProcessingPipeline
from emwrap.base.apply_mask import tomogram_dims
from emwrap.base.mask_draw import (_Row, read_table_rows, tomogram_rows,
                                   tomograms_star)
from emwrap.base.subset_ts import OUTPUT_NODE_LABELS
from emwrap.base.wizards import to_bool, to_float

COLUMNS = ('tomo', 'picks')
AXES = ('x', 'y', 'z')
LABEL_COLUMN = 'emwPickLabel'
CONFIDENT_COLUMN = 'emwPickConfident'
# The label of a pick without one in particles.star (a value is needed)
NO_LABEL = 'None'
DEFAULT_LABELS = 'top, side, unsure'
PARTICLES_COLUMNS = [
    'rlnTomoName',
    'rlnCenteredCoordinateXAngst',
    'rlnCenteredCoordinateYAngst',
    'rlnCenteredCoordinateZAngst',
    'rlnAngleRot',
    'rlnAngleTilt',
    'rlnAnglePsi',
    LABEL_COLUMN,
    CONFIDENT_COLUMN,
]
# A pick is in the box up to this many voxels outside of it
BOX_TOLERANCE = 0.5


# ---------------------- Labels and picks text ------------------------------

def parse_labels(text):
    """ The labels of a comma separated list (or a list), without repeats,
    in its order; [] for an empty one. Raise ValueError with the list of
    errors: a label is a word without ',' or ';' and is not 'None'. """
    items = text if isinstance(text, (list, tuple)) else str(text or '').split(',')
    labels, errors = [], []
    for item in items:
        label = str(item).strip()
        if not label or label in labels:
            continue
        if any(c in label for c in ',;') or len(label.split()) > 1 or label == NO_LABEL:
            errors.append(f"Label '{label}': a label is one word, without ',' or ';', "
                          f"and not '{NO_LABEL}'")
            continue
        labels.append(label)
    if errors:
        raise ValueError(errors)
    return labels


def _num(v):
    return f"{round(float(v), 1):g}"


def _confident(value):
    """ True / False of a confident value (1 / 0, yes / no, a bool); True
    for an empty one. """
    if isinstance(value, bool):
        return value
    text = str(value if value is not None else '').strip().lower()
    if text in ('', '1', 'yes', 'true'):
        return True
    if text in ('0', 'no', 'false'):
        return False
    raise ValueError(value)


def format_picks(picks):
    """ The picks [{'x', 'y', 'z', 'label', 'confident'}] as text:
    "x,y,z,label,confident; ..." (0.1 voxel, confident 1 / 0), in their
    order. """
    return '; '.join(
        f"{_num(p['x'])},{_num(p['y'])},{_num(p['z'])},{p.get('label') or ''},"
        f"{1 if p.get('confident', True) else 0}"
        for p in picks)


def parse_picks(text):
    """ The picks of format_picks text ("x,y,z[,label[,confident]]; ..."):
    [{'x', 'y', 'z', 'label', 'confident'}] (label '' without one,
    confident a bool), or raise ValueError with the list of errors. A list
    (e.g. from the wizard) is returned with its values checked the same
    way. """
    if isinstance(text, (list, tuple)):
        items = []
        for p in text:
            if not isinstance(p, dict):
                raise ValueError([f"Pick '{str(p)[:30]}': expected x, y, z, label, confident"])
            items.append(([p.get(a) for a in AXES], p.get('label'), p.get('confident', True),
                          ','.join(str(p.get(a)) for a in AXES)))
    else:
        items = []
        for part in (p.strip() for p in str(text or '').split(';')):
            if not part:
                continue
            values = [v.strip() for v in part.split(',')]
            if not 3 <= len(values) <= 5:
                raise ValueError([f"Pick '{part[:30]}': expected 'x,y,z[,label[,confident]]'"])
            values += [''] * (5 - len(values))
            items.append((values[:3], values[3], values[4], part[:30]))
    picks, errors = [], []
    for xyz, label, confident, text in items:
        try:
            xyz = [float(v) for v in xyz]
        except (TypeError, ValueError):
            errors.append(f"Pick '{text}': x, y and z should be numbers")
            continue
        if not all(math.isfinite(v) for v in xyz):
            errors.append(f"Pick '{text}': x, y and z should be numbers")
            continue
        label = str(label if label is not None else '').strip()
        if label == NO_LABEL:
            label = ''
        if any(c in label for c in ',;') or len(label.split()) > 1:
            errors.append(f"Pick '{text}': the label '{label}' should be one word, "
                          f"without ',' or ';'")
            continue
        try:
            confident = _confident(confident)
        except ValueError:
            errors.append(f"Pick '{text}': confident should be 1 or 0, got '{confident}'")
            continue
        picks.append({'x': round(xyz[0], 1), 'y': round(xyz[1], 1), 'z': round(xyz[2], 1),
                      'label': label, 'confident': confident})
    if errors:
        raise ValueError(errors)
    return picks


def picks_row(name, picks):
    """ The table row (COLUMNS) of the picks of a tomogram. """
    return {'tomo': name, 'picks': format_picks(picks)}


# ---------------------- Voxels <-> centred Angstrom ------------------------

def tomogram_geometry(row, dims=None):
    """ (size, pixel size) of the reconstructed tomogram of a tomograms.star
    row (a dict): its size in voxels (X, Y, Z: rlnTomoSize* / binning, as
    the jobs and the viewers take the coordinates; else dims, e.g. of its
    file) and its pixel size (A). Raise ValueError if unknown. """
    r = _Row(row)
    name = row.get('rlnTomoName', '')
    angpix = RelionStar.getTomoPixelSize(r)
    if not angpix > 0:
        raise ValueError(f"{name}: no pixel size (rlnTomoTiltSeriesPixelSize) in the "
                         f"tomograms set.")
    if all(row.get(f'rlnTomoSize{a}') not in (None, '') for a in 'XYZ'):
        size = [RelionStar.reconstructedTomoSize(r, f'rlnTomoSize{a}') for a in 'XYZ']
    elif dims:
        size = [float(d) for d in dims]
    else:
        raise ValueError(f"{name}: no size (rlnTomoSizeX/Y/Z) in the tomograms set, and "
                         f"its tomogram was not found.")
    return size, angpix


def voxel_to_centered(voxel, size, angpix):
    """ The centred position (A, from the tomogram center) of a position in
    voxels (x, y, z) of a tomogram of `size` voxels of `angpix` A. """
    return [(float(v) - s / 2) * angpix for v, s in zip(voxel, size)]


def centered_to_voxel(centered, size, angpix):
    """ The position in voxels of a centred position (A): the inverse of
    voxel_to_centered. """
    return [float(c) / angpix + s / 2 for c, s in zip(centered, size)]


def in_box(pick, dims):
    """ Whether a pick is in the tomogram box of dims (X, Y, Z voxels), up
    to BOX_TOLERANCE voxels outside of it. """
    return all(-BOX_TOLERANCE <= pick[a] < d + BOX_TOLERANCE for a, d in zip(AXES, dims))


def check_picks(name, picks, dims, labels=None):
    """ The errors of the picks of the tomogram `name` of dims (X, Y, Z):
    those outside its box and, with the labels of the job (a list, also an
    empty one), those with another label. """
    errors = []
    outside = [p for p in picks if not in_box(p, dims)]
    if outside:
        shown = '; '.join(f"{_num(p['x'])},{_num(p['y'])},{_num(p['z'])}" for p in outside[:5])
        errors.append(f"{name}: {len(outside)} pick{'s' if len(outside) > 1 else ''} outside "
                      f"the tomogram ({' x '.join(str(d) for d in dims)} voxels): {shown}"
                      + (' ...' if len(outside) > 5 else ''))
    if labels is not None:
        unknown = sorted({p['label'] for p in picks if p['label'] and p['label'] not in labels})
        if unknown:
            errors.append(f"{name}: label{'s' if len(unknown) > 1 else ''} "
                          f"{', '.join(unknown)} not in the labels of the job "
                          f"({', '.join(labels) or 'none'}).")
    return errors


def starting_picks(optimisationSet, rows, join=None):
    """ The particles of a coordinates / particles set (optimisation_set.star)
    as picks, {tomoName: [pick]} in the order of the set: their positions
    in voxels of their tomograms (rows: tomogram_rows of its tomograms.star),
    as the jobs take them (coordinates_compare.tomo_positions, with the
    refinement shifts), with their label and confident (LABEL_COLUMN,
    CONFIDENT_COLUMN) if the set has them. Also return the warnings (the
    particles of tomograms that are not in the set's tomograms). """
    from emwrap.base.coordinates_compare import tomo_positions

    join = join or (lambda p: p)
    optRow = RelionStar.readTomoOptimisationSet(join(optimisationSet))[0]
    ptsStar = optRow._asdict().get('rlnTomoParticlesFile') or ''
    if not ptsStar or not os.path.exists(join(ptsStar)):
        raise ValueError(f"{optimisationSet}: its particles were not found "
                         f"({ptsStar or 'no rlnTomoParticlesFile'}).")
    table = StarFile.getTableFromFile('particles', join(ptsStar))
    if not table or not len(table):
        return OrderedDict(), []
    byName = {r['rlnTomoName']: r for r in rows}
    geometry, warnings = {}, []
    for name, r in byName.items():
        try:
            geometry[name] = tomogram_geometry(r)
        except ValueError:
            continue
    # Pixel coordinates (rlnCoordinateX/Y/Z) are centred with the same sizes
    tomograms = {n: {'pixel_size': a, 'size': [s * a for s in size]}
                 for n, (size, a) in geometry.items()}
    centered = table.hasAllColumns(RelionStar.TOMO_PARTICLES_CENTERED_COORD_COLUMNS)
    missing = list(OrderedDict.fromkeys(
        r.rlnTomoName for r in table if r.rlnTomoName not in geometry))
    if missing:
        table = _rows_table(table, [r for r in table if r.rlnTomoName in geometry])
    labels = table.getColumnValues(LABEL_COLUMN) if table.hasColumn(LABEL_COLUMN) else None
    confident = (table.getColumnValues(CONFIDENT_COLUMN)
                 if table.hasColumn(CONFIDENT_COLUMN) else None)
    picks = OrderedDict()
    positions = tomo_positions(table, None if centered else tomograms) if len(table) else {}
    for name, (indexes, pos, _) in positions.items():
        size, angpix = geometry[name]
        out = picks.setdefault(name, [])
        for i, p in zip(indexes, pos):
            x, y, z = centered_to_voxel(p, size, angpix)
            label = str(labels[i - 1]).strip() if labels is not None else ''
            try:
                conf = _confident(confident[i - 1]) if confident is not None else True
            except ValueError:
                conf = True
            out.append({'x': round(x, 1), 'y': round(y, 1), 'z': round(z, 1),
                        'label': '' if label == NO_LABEL else label, 'confident': conf})
    if missing:
        warnings.append(f"The particles of {len(missing)} tomogram"
                        f"{'s' if len(missing) > 1 else ''} of {optimisationSet} are left "
                        f"out, not in its tomograms: {', '.join(missing[:10])}"
                        + (' ...' if len(missing) > 10 else ''))
    return picks, warnings


def _rows_table(table, rows):
    """ A table with the columns of `table` and the given rows. """
    out = Table(table.getColumnNames())
    for r in rows:
        out.addRow(r)
    return out


# ---------------------- The job --------------------------------------------

class ManualPickPipeline(ProcessingPipeline):
    """ emw-manual-pick: the set of the particles picked by hand on a set
    of tomograms (see the module doc). """
    name = 'emw-manual-pick'

    def __init__(self, args, output):
        ProcessingPipeline.__init__(self, args, output)
        a = self._args
        if not a.get('input_tomograms'):
            raise Exception("Missing required parameter 'input_tomograms'.")
        self.inTomoStar, self.inCoordinates = tomograms_star(
            a['input_tomograms'], self.projectFile)
        try:
            self.rows = read_table_rows(a.get('picks'))
            self.labels = parse_labels(a.get('labels', DEFAULT_LABELS))
            self.outputLabels = parse_labels(a.get('output_labels', ''))
        except ValueError as e:
            raise Exception('\n'.join(e.args[0]) if isinstance(e.args[0], list) else str(e))
        self.onlyConfident = to_bool(a.get('only_confident', False))
        diameter = to_float(a.get('particle_diameter'))
        self.diameter = diameter if diameter and diameter > 0 else None

    def _picks(self, rows):
        """ {tomoName: [pick]} of the 'picks' table, in the order of the
        tomograms (rows: tomogram_rows); without rows, the particles of the
        input coordinates. Raise an Exception with all the errors. """
        byName = OrderedDict((r['rlnTomoName'], r) for r in rows)
        errors, picks = [], {}
        if not self.rows and self.inCoordinates:
            try:
                picks, warnings = starting_picks(self.inCoordinates, rows, self.projectFile)
            except ValueError as e:
                raise Exception(str(e))
            for w in warnings:
                self.log(Color.warn(w))
            self.log(f"No picks in the form: the {sum(len(p) for p in picks.values())} "
                     f"particles of {Color.bold(self.inCoordinates)} are the picks")
        for row in self.rows:
            name = str(row.get('tomo') or '').strip()
            if name not in byName:
                errors.append(f"{name or '(no name)'}: not a tomogram of the input.")
                continue
            if name in picks:
                errors.append(f"{name}: two rows of picks (one per tomogram).")
                continue
            try:
                picks[name] = parse_picks(row.get('picks'))
            except ValueError as e:
                errors += [f"{name}: {m}" for m in e.args[0]]
        self.geometry = {}
        for name, tomoPicks in picks.items():
            if name not in byName or not tomoPicks:
                continue
            r = byName[name]
            dims = tomogram_dims(_Row(r), self.project)
            try:
                self.geometry[name] = tomogram_geometry(r, dims)
            except ValueError as e:
                errors.append(str(e))
                continue
            dims = dims or [int(round(s)) for s in self.geometry[name][0]]
            errors += check_picks(name, tomoPicks, dims)
        if errors:
            raise Exception('\n'.join(errors))
        return OrderedDict((n, picks[n]) for n in byName if picks.get(n))

    def _written(self, pick):
        """ Whether a pick is written: of the output labels (all without
        them) and, with 'only_confident', a confident one. """
        if self.outputLabels and pick['label'] not in self.outputLabels:
            return False
        return pick['confident'] or not self.onlyConfident

    def prerun(self):
        tomoStar = self.projectFile(self.inTomoStar)
        if not os.path.exists(tomoStar):
            raise Exception(f"The input tomograms were not found: {self.inTomoStar}")
        rows, _ = tomogram_rows(tomoStar)
        self.log(f"Tomograms: {len(rows)} ({self.inTomoStar})")
        picks = self._picks(rows)
        total = sum(len(p) for p in picks.values())
        if not total:
            raise Exception("No picks: open the 'Pick particles' wizard of the job (the "
                            "wand of the Picks table) and pick the particles.")
        unknown = sorted({p['label'] for tp in picks.values() for p in tp
                          if p['label'] and p['label'] not in self.labels})
        if unknown:
            self.log(Color.warn(f"Labels of the picks that are not in the labels of the "
                                f"job ({', '.join(self.labels) or 'none'}): "
                                f"{', '.join(unknown)}"))

        table = Table(columns=PARTICLES_COLUMNS)
        perTomo, perLabel = [], OrderedDict()
        for name, tomoPicks in picks.items():
            size, angpix = self.geometry[name]
            written = 0
            for p in tomoPicks:
                label = p['label'] or NO_LABEL
                counts = perLabel.setdefault(label, {'picks': 0, 'written': 0})
                counts['picks'] += 1
                if not self._written(p):
                    continue
                written += 1
                counts['written'] += 1
                x, y, z = voxel_to_centered([p[a] for a in AXES], size, angpix)
                table.addRowValues(name, f"{x:.3f}", f"{y:.3f}", f"{z:.3f}",
                                   '0.000', '0.000', '0.000', label,
                                   1 if p['confident'] else 0)
            perTomo.append({'tomo': name, 'picks': len(tomoPicks), 'written': written})
            self.log(f"{Color.bold(name)}: {len(tomoPicks)} picks, {written} written")
        nWritten = len(table)
        what = []
        if self.outputLabels:
            what.append(f"labels: {', '.join(self.outputLabels)}")
        if self.onlyConfident:
            what.append("only the confident ones")
        self.log(f"Picks: {Color.green(total)}, written: {Color.green(nWritten)}"
                 + (f" ({'; '.join(what)})" if what else ''))
        if not nWritten:
            raise Exception(f"None of the {total} picks is written ({'; '.join(what)}): "
                            f"change 'Labels to write' / 'Only the confident picks?'.")
        self._writeOutputs(tomoStar, table, total, perTomo, perLabel)

    def _writeOutputs(self, tomoStar, table, total, perTomo, perLabel):
        outTomoStar = self.join('tomograms.star')
        outParticlesStar = self.join('particles.star')
        outOptimisationStar = self.join('optimisation_set.star')
        # The input tomograms as they are (all the tables and rows)
        shutil.copyfile(tomoStar, outTomoStar)
        with StarFile(outParticlesStar, 'w') as sf:
            sf.writeTable('particles', table, computeFormat='left', timeStamp=True)
        with StarFile(outOptimisationStar, 'w') as sf:
            values = {'rlnTomoParticlesFile': self.fixOutputPath('particles.star'),
                      'rlnTomoTomogramsFile': self.fixOutputPath('tomograms.star')}
            sf.writeTable('optimisation_set', Table.fromDict(values),
                          computeFormat='left', timeStamp=True)
        self.info['summary'] = {
            'tomograms': len(perTomo), 'picks': total, 'written': len(table),
            'left_out': total - len(table),
            'output_labels': self.outputLabels, 'only_confident': self.onlyConfident,
            'per_tomogram': perTomo,
            'per_label': [dict(label=k, **v) for k, v in perLabel.items()]}
        self.writeRelionOutputNodes([
            [self.toProjectPath(outOptimisationStar), OUTPUT_NODE_LABELS['TomoCoordinates']],
            [self.toProjectPath(outTomoStar), OUTPUT_NODE_LABELS['Tomograms']],
        ])
        self.writeInfo()


if __name__ == '__main__':
    ManualPickPipeline.main()
