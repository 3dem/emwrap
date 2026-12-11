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

""" Masks of tomograms drawn as contours (emw-mask-draw and its wizard,
MaskDrawWizard): one mask per tomogram, e.g. the nuclear region, drawn from
scratch or correcting an existing one (a predicted mask of emw-maskseg).
The wizard only draws: the masks are computed by the job.

Drawing of a tomogram (a row of the 'drawings' table, COLUMNS):
    contours: closed polygons, each one on a slice of the tomogram along Z,
        Y or X, with its points in voxels of that section (voxel i spans
        [i, i + 1)), written "z240: x,y x,y x,y; y515: x,z ...; x100: z,y
        ..." (format_contours / parse_contours): the coordinates of a Z
        section are x, y; of a Y section x, z; of an X section z, y (as
        emflow's VolumeSlices). One contour per slice at most.
    borders: the lower and upper borders of the lamella, straight lines
        drawn on Y or X sections, written "low y515: x,z x,z; high x500:
        z,y z,y" (format_borders / parse_borders; the points in the
        coordinates of the section, as the contours). The lines of a border
        make a plane z = a + gx x + gy y (least squares through their ends;
        without lines across X or Y, the plane does not tilt along it), and
        the mask is above the lower one and below the upper one.
    mode: how the region of the contours makes the mask (MODES):
        draw      the region (the input mask is replaced)
        add       the input mask plus the region
        subtract  the input mask without the region
        keep      the input mask (e.g. only cut to the borders)
        accept    the input mask as it is, accepted (e.g. for the training
                  of emw-maskseg: only the drawn and accepted masks are
                  used); without borders it is not written again
        none      no mask for this tomogram

Region of the contours. Each contour gives the signed distance of the
points of its slice to its edges (negative inside). Between two contours of
the same axis the distance is interpolated linearly along that axis, so the
shape changes smoothly from one to the other; beyond the first and the last
contour it is that of the nearest one (the region goes on to the borders or
the box). The region of an axis is where the distance is <= 0, at the voxel
centers. With contours on several axes, the region is where all of them
are: each view bounds the shape (as the borders do).

Output of the job:
    masks/<tomoName>.mrc: the drawn masks on the tomogram grid (int8, 1 =
        mask, the pixel size of the tomogram), as emw-apply-mask.
    tomograms.star: the input tomograms with the column emwTomoMask: the
        drawn masks, and the input masks of the others (unless 'Keep the
        masks of the tomograms not drawn' is No), for emw-apply-mask, the
        pickers, the viewers and emw-maskseg.
    drawn.json: per drawn tomogram, its mode, contours, borders and the
        fraction of the tomogram in the mask.

The masks are computed in 'cpus' processes, in two steps: the signed
distances of the contours (one contour per process, saved in sdf/), then
the chunks of Z slices of each tomogram (each process writes its chunk into
the mask file), so a single tomogram also uses all of them.
"""

import json
import math
import os
import re

import numpy as np

from emtools.utils import Color
from emtools.metadata import StarFile, Table, RelionStar

from emwrap.base import ProcessingPipeline
from emwrap.base.apply_mask import (MASK_COLUMN, NO_MASK, read_mask, index_map,
                                    tomogram_dims)
from emwrap.base.job_resources import count_job_cpus
from emwrap.base.subset_ts import OUTPUT_NODE_LABELS
from emwrap.base.wizards import to_bool

MODES = ('draw', 'add', 'subtract', 'keep', 'accept', 'none')
# The modes that need contours, and those that need an input mask
CONTOUR_MODES = ('draw', 'add', 'subtract')
BASE_MODES = ('add', 'subtract', 'keep', 'accept')
COLUMNS = ('tomo', 'mode', 'borders', 'contours')
SIDES = ('low', 'high')
AXES = ('x', 'y', 'z')
# The axes (horizontal, vertical) of the points of a section along each axis
SECTION = {'z': ('x', 'y'), 'y': ('x', 'z'), 'x': ('z', 'y')}
# Smallest chunk of Z slices drawn by a process
MIN_CHUNK = 32


# ---------------------- Contours text --------------------------------------

def format_contours(contours):
    """ The contours [{'axis', 'index', 'points': [[h, v], ...]}] as text:
    "z240: x,y x,y; y515: x,z ..." (0.1 voxel), sorted by axis and slice. """
    out = []
    for c in sorted(contours, key=lambda c: ('zyx'.index(c['axis']), c['index'])):
        pts = ' '.join(f"{_num(h)},{_num(v)}" for h, v in c['points'])
        out.append(f"{c['axis']}{int(c['index'])}: {pts}")
    return '; '.join(out)


def _num(v):
    return f"{round(float(v), 1):g}"


def parse_contours(text):
    """ The contours of format_contours text ("240: ..." is a Z slice):
    [{'axis', 'index', 'points'}], or raise ValueError with the list of
    errors. A list (e.g. from the wizard) is returned with its values as
    numbers. """
    if isinstance(text, list):
        items = [(c.get('axis', 'z'), c.get('index', c.get('z')), c.get('points') or [])
                 for c in text]
    else:
        items = []
        for part in (p.strip() for p in str(text or '').split(';')):
            if not part:
                continue
            m = re.match(r'^([xyzXYZ]?)\s*(-?\d+)\s*:\s*(.*)$', part)
            if not m:
                raise ValueError([f"Contour '{part[:30]}': expected 'z240: x,y x,y ...'"])
            label = f"{m.group(1) or 'z'}{m.group(2)}"
            pts = []
            for p in m.group(3).split():
                xy = p.split(',')
                if len(xy) != 2:
                    raise ValueError([f"Contour {label}: point '{p}' is not two numbers"])
                pts.append(xy)
            items.append(((m.group(1) or 'z').lower(), m.group(2), pts))
    contours, errors = [], []
    for axis, index, pts in items:
        label = f"{axis}{index}"
        if axis not in AXES:
            errors.append(f"Contour {label}: the axis should be x, y or z")
            continue
        try:
            index = int(index)
            pts = [[float(h), float(v)] for h, v in pts]
        except (TypeError, ValueError):
            errors.append(f"Contour {label}: the slice and points should be numbers")
            continue
        if pts and not np.isfinite(np.array(pts)).all():
            errors.append(f"Contour {label}: the points should be numbers")
            continue
        contours.append({'axis': axis, 'index': index, 'points': pts})
    if errors:
        raise ValueError(errors)
    return sorted(contours, key=lambda c: ('zyx'.index(c['axis']), c['index']))


def format_borders(borders):
    """ The borders [{'side', 'axis', 'index', 'points': [[h, v], [h, v]]}]
    as text: "low y515: x,z x,z; high x500: z,y z,y". """
    return '; '.join(
        f"{b['side']} {b['axis']}{int(b['index'])}: "
        + ' '.join(f"{_num(h)},{_num(v)}" for h, v in b['points'])
        for b in sorted(borders, key=lambda b: (SIDES.index(b['side']), b['axis'], b['index'])))


def parse_borders(text):
    """ The borders of format_borders text (or a list, from the wizard), or
    raise ValueError with the list of errors. """
    if isinstance(text, list):
        items = [(b.get('side'), b.get('axis'), b.get('index'), b.get('points') or [])
                 for b in text]
    else:
        items = []
        for part in (p.strip() for p in str(text or '').split(';')):
            if not part:
                continue
            m = re.match(r'^(\w+)\s+([a-zA-Z])\s*(-?\d+)\s*:\s*(.*)$', part)
            if not m:
                raise ValueError([f"Border '{part[:30]}': expected 'low y515: x,z x,z'"])
            items.append((m.group(1).lower(), m.group(2).lower(), m.group(3),
                          [p.split(',') for p in m.group(4).split()]))
    borders, errors = [], []
    for side, axis, index, pts in items:
        label = f"{side} {axis}{index}"
        if side not in SIDES or axis not in ('x', 'y'):
            errors.append(f"Border {label}: expected 'low' or 'high' and a Y or X slice")
            continue
        try:
            index = int(index)
            pts = [[float(h), float(v)] for h, v in pts]
        except (TypeError, ValueError):
            errors.append(f"Border {label}: the slice and points should be two numbers")
            continue
        if len(pts) != 2 or not np.isfinite(np.array(pts)).all():
            errors.append(f"Border {label}: a line has two points")
            continue
        borders.append({'side': side, 'axis': axis, 'index': index, 'points': pts})
    if errors:
        raise ValueError(errors)
    return borders


def border_points(b):
    """ The ends of a border line as (x, y, z) voxels: on a Y section the
    points are x, z; on an X section z, y. """
    c = b['index'] + 0.5
    if b['axis'] == 'y':
        return [(h, c, v) for h, v in b['points']]
    return [(c, v, h) for h, v in b['points']]


def border_plane(borders):
    """ (a, gx, gy) of the plane z = a + gx x + gy y through the ends of the
    lines (least squares); gx (gy) is 0 when all the ends have the same x
    (y), e.g. lines on Y sections only. """
    P = np.array([p for b in borders for p in border_points(b)], dtype=np.float64)
    cols = [np.ones(len(P))] + [P[:, i] for i in (0, 1) if np.ptp(P[:, i]) > 1e-6]
    used = [i for i in (0, 1) if np.ptp(P[:, i]) > 1e-6]
    coef = np.linalg.lstsq(np.stack(cols, axis=1), P[:, 2], rcond=None)[0]
    g = dict(zip(used, coef[1:]))
    return float(coef[0]), float(g.get(0, 0.0)), float(g.get(1, 0.0))


class Borders:
    """ The lower and upper border planes of a drawing, on the Z slices of
    a tomogram of dims (X, Y, Z). """
    def __init__(self, borders, dims):
        xs, ys = np.arange(dims[0]) + 0.5, np.arange(dims[1]) + 0.5
        self.planes = {}
        for side in SIDES:
            lines = [b for b in borders if b['side'] == side]
            if lines:
                a, gx, gy = border_plane(lines)
                self.planes[side] = (a + gx * xs[None, :] + gy * ys[:, None]).astype(np.float32)
        if len(self.planes) == 2:
            # Whichever is drawn lower
            lo, hi = self.planes['low'], self.planes['high']
            self.planes = {'low': np.minimum(lo, hi), 'high': np.maximum(lo, hi)}

    def slice(self, k):
        """ Between the borders in the Z slice k (bool, Y x X), None without
        borders. """
        z, out = k + 0.5, None
        if 'low' in self.planes:
            out = self.planes['low'] <= z
        if 'high' in self.planes:
            inside = z <= self.planes['high']
            out = inside if out is None else out & inside
        return out


# ---------------------- Drawings -------------------------------------------

def parse_drawing(row, dims):
    """ The validated drawing of a table row (COLUMNS) of a tomogram of
    dims (X, Y, Z): {'mode', 'contours', 'borders'}. Other columns (e.g.
    z_min / z_max of older forms) are ignored.
    Raise ValueError with the list of errors. """
    name = str(row.get('tomo') or '').strip()
    errors = []
    mode = str(row.get('mode') or 'draw').strip().lower()
    if mode not in MODES:
        errors.append(f"{name}: mode '{mode}' should be one of {', '.join(MODES)}")
    try:
        contours = parse_contours(row.get('contours'))
    except ValueError as e:
        errors += [f"{name}: {m}" for m in e.args[0]]
        contours = []
    size = dict(zip(AXES, dims))
    seen = set()
    for c in contours:
        label = f"{c['axis'].upper()} slice {c['index']}"
        if (c['axis'], c['index']) in seen:
            errors.append(f"{name}: two contours on {label} (one per slice)")
        seen.add((c['axis'], c['index']))
        if not 0 <= c['index'] < size[c['axis']]:
            errors.append(f"{name}: the contour on {label} is outside the tomogram "
                          f"(0-{size[c['axis']] - 1})")
        if len(c['points']) < 3:
            errors.append(f"{name}: the contour on {label} has less than 3 points")
    try:
        borders = parse_borders(row.get('borders'))
    except ValueError as e:
        errors += [f"{name}: {m}" for m in e.args[0]]
        borders = []
    for b in borders:
        n = dims[0] if b['axis'] == 'x' else dims[1]
        if not 0 <= b['index'] < n:
            errors.append(f"{name}: the {b['side']} border on {b['axis'].upper()} slice "
                          f"{b['index']} is outside the tomogram (0-{n - 1})")
        elif np.hypot(*np.subtract(*b['points'])) < 1:
            errors.append(f"{name}: the {b['side']} border on {b['axis'].upper()} slice "
                          f"{b['index']} is too short")
    if mode in CONTOUR_MODES and not contours:
        errors.append(f"{name}: draw at least one contour (mode '{mode}')")
    if errors:
        raise ValueError(errors)
    return {'mode': mode, 'contours': contours, 'borders': borders}


def drawing_row(name, drawing):
    """ The table row (COLUMNS) of a drawing (parse_drawing). """
    return {'tomo': name, 'mode': drawing['mode'],
            'borders': format_borders(drawing.get('borders') or []),
            'contours': format_contours(drawing['contours'])}


def contour_sdf(points, hs, vs):
    """ Signed distance (voxels) of the points (hs[j], vs[i]) of a section to
    the edges of a closed polygon (points h, v), negative inside (even-odd
    rule); a (len(vs), len(hs)) float32 array. """
    P = np.asarray(points, dtype=np.float64)
    # float32: exact enough for voxels, and half the time of float64
    H, V = np.meshgrid(np.asarray(hs, np.float32), np.asarray(vs, np.float32))
    d2 = np.full(H.shape, np.inf, np.float32)
    inside = np.zeros(H.shape, bool)
    for (h0, v0), (h1, v1) in zip(P, np.roll(P, -1, axis=0)):
        dh, dv = h1 - h0, v1 - v0
        L2 = dh * dh + dv * dv
        h0, v0, dh, dv = (np.float32(c) for c in (h0, v0, dh, dv))
        t = (np.zeros(H.shape, np.float32) if L2 == 0
             else np.clip(((H - h0) * dh + (V - v0) * dv) / np.float32(L2), 0, 1))
        np.minimum(d2, (H - h0 - t * dh) ** 2 + (V - v0 - t * dv) ** 2, out=d2)
        # Crossings of the ray to +h
        if dv != 0:
            inside ^= ((v0 > V) != (v1 > V)) & (H < h0 + (V - v0) * dh / dv)
    d = np.sqrt(d2)
    return np.where(inside, -d, d).astype(np.float32)


def interp_weights(pos, centers):
    """ The linear interpolation at pos between values at the sorted
    centers (the nearest one outside them): for each position the indices
    (i0, i1) of its two centers and their weights (w0, w1). """
    pos, c = np.asarray(pos, np.float64), np.asarray(centers, np.float64)
    j = np.searchsorted(c, pos, side='right')
    i0, i1 = np.clip(j - 1, 0, len(c) - 1), np.clip(j, 0, len(c) - 1)
    span = c[i1] - c[i0]
    t = np.where(span > 0, (pos - c[i0]) / np.where(span > 0, span, 1), 0.0)
    t = np.where(j == 0, 1.0, t)  # Before the first center: all of it (i1 = 0)
    return i0, i1, (1 - t).astype(np.float32), t.astype(np.float32)


def section_sdf(contour, dims):
    """ contour_sdf of a contour at the voxel centers of its section. """
    h, v = SECTION[contour['axis']]
    size = dict(zip(AXES, dims))
    return contour_sdf(contour['points'], np.arange(size[h]) + 0.5, np.arange(size[v]) + 0.5)


class ContourRegion:
    """ The region of the contours of a tomogram of dims (X, Y, Z), by Z
    slice (see the module doc): the signed distances of the contours of each
    axis on their sections, and the weights of their interpolation along
    it. sdfs: the signed distances of the contours, in their order, already
    computed (contour_sdf, e.g. by the processes of the job: section_sdf). """
    def __init__(self, contours, dims, sdfs=None):
        centers = {a: np.arange(n) + 0.5 for a, n in zip(AXES, dims)}
        if sdfs is None:
            sdfs = [section_sdf(c, dims) for c in contours]
        self.axes = {}
        for a in AXES:
            cs = sorted((i for i, c in enumerate(contours) if c['axis'] == a),
                        key=lambda i: contours[i]['index'])
            if cs:
                stack = np.stack([sdfs[i] for i in cs])
                self.axes[a] = (stack, interp_weights(
                    centers[a], [contours[i]['index'] + 0.5 for i in cs]))

    def slice(self, k):
        """ The region (bool, Y x X) in the Z slice k, None without contours.
        Each value mixes two contours (no matrix products: they would use
        the threads of BLAS, too many in the processes of the job). """
        out = None
        for a, (S, (i0, i1, w0, w1)) in self.axes.items():
            if a == 'z':      # S: n x Y x X
                d = w0[k] * S[i0[k]] + w1[k] * S[i1[k]]
            elif a == 'y':    # S: n x Z x X; one row per Y
                P = S[:, k, :]
                d = w0[:, None] * P[i0] + w1[:, None] * P[i1]
            else:             # S: n x Y x Z; one column per X
                P = S[:, :, k]
                d = (w0[:, None] * P[i0] + w1[:, None] * P[i1]).T
            inside = d <= 0
            out = inside if out is None else out & inside
        return out


def base_sampler(path, dims, angpix, maskAngpix=None):
    """ A function of the Z slice k returning the input mask there (bool,
    Y x X, >= 0.5): the mask on the tomogram grid (same box), or resampled
    by nearest neighbour with the same center (a mask on another box or
    pixel size, 0 outside of it). """
    data, headerAngpix = read_mask(path)
    shape = data.shape[::-1]
    if list(shape) == list(dims):
        return lambda k: np.asarray(data[k]) >= 0.5
    mAngpix = maskAngpix or headerAngpix or angpix
    ix, iy, iz = (index_map(n, angpix, m, mAngpix) for n, m in zip(dims, shape))
    okX, okY = ix >= 0, iy >= 0

    def _slice(k):
        out = np.zeros((dims[1], dims[0]), bool)
        if iz[k] >= 0:
            plane = np.asarray(data[iz[k]], dtype=np.float32)[np.ix_(iy[okY], ix[okX])]
            out[np.ix_(okY, okX)] = plane >= 0.5
        return out

    return _slice


def draw_mask(drawing, dims, base=None, k0=0, k1=None, sdfs=None):
    """ The Z slices k0 to k1 (excluded; None: to the end) of the mask (int8,
    z y x, 1 = mask) of a drawing (parse_drawing) of a tomogram of dims (X, Y,
    Z). base: the input mask (base_sampler), needed by the modes add,
    subtract and keep. sdfs: the signed distances of the contours (see
    ContourRegion), else computed here. """
    mode = drawing['mode']
    k1 = dims[2] if k1 is None else k1
    out = np.zeros((k1 - k0, dims[1], dims[0]), np.int8)
    if mode == 'none':
        return out
    if mode in BASE_MODES and base is None:
        raise ValueError(f"Mode '{mode}' needs the input mask of the tomogram")
    region = ContourRegion(drawing['contours'], dims, sdfs) if mode in CONTOUR_MODES else None
    borders = Borders(drawing.get('borders') or [], dims)
    for k in range(k0, k1):
        r = region.slice(k) if region else None
        if mode == 'draw':
            m = r
        else:
            m = base(k)
            if mode == 'add':
                m |= r
            elif mode == 'subtract':
                m &= ~r
        between = borders.slice(k)
        out[k - k0] = m if between is None else (m & between)
    return out


def sdf_task(task):
    """ The signed distance of a contour (section_sdf) saved to task['file']
    (.npy): the first step of the job, one contour per process. """
    np.save(task['file'], section_sdf(task['contour'], task['dims']))
    return task['file']


def draw_chunk(task):
    """ Draw the Z slices k0-k1 of a mask into its file (created with the
    whole box), with the signed distances of its contours (task['sdfs'],
    .npy files of sdf_task): the second step of the job. Return (tomo,
    voxels in the mask). """
    import mrcfile
    base = (base_sampler(task['base'], task['dims'], task['angpix'])
            if task.get('base') else None)
    sdfs = [np.load(f) for f in task['sdfs']] if task.get('sdfs') is not None else None
    chunk = draw_mask(task['drawing'], task['dims'], base, task['k0'], task['k1'], sdfs)
    with mrcfile.mmap(task['mask'], mode='r+') as mrc:
        mrc.data[task['k0']:task['k1']] = chunk
    return task['tomo'], int(chunk.sum(dtype=np.int64))


def read_table_rows(value):
    """ The rows of a TableParam value (e.g. 'drawings', or the 'picks' of
    emw-manual-pick): a list of rows, or its JSON text. """
    from emwrap.base.job_form import _parse_table_param_value
    if isinstance(value, str):
        return _parse_table_param_value(value) if value.strip() else []
    return list(value or [])


# The rows of the 'drawings' param (the name used by the mask jobs)
read_drawings = read_table_rows


def tomograms_star(inputStar, join=None):
    """ The tomograms.star of an input: the file itself (Tomograms), or the
    tomograms of an optimisation_set.star (TomoCoordinates / TomoParticles),
    whose path is project relative (join: its full path, e.g. of a wizard
    that is not run in the project folder). Also return the coordinates
    set (the optimisation set, or None). """
    full = join(inputStar) if join else inputStar
    if RelionStar.isTomoOptimisationSet(full):
        row = RelionStar.readTomoOptimisationSet(full)[0]
        tomoStar = row._asdict().get('rlnTomoTomogramsFile') or ''
        if not tomoStar:
            raise ValueError(f"{inputStar} has no tomograms (rlnTomoTomogramsFile).")
        return tomoStar, inputStar
    return inputStar, None


def tomogram_rows(starFile):
    """ The rows of the tomograms of a tomograms.star (as dicts), and its
    input masks {tomoName: path} (emwTomoMask, those not None). """
    rows = [r._asdict() for r in StarFile.getTableFromFile('global', starFile, guessType=False)]
    masks = {r['rlnTomoName']: r[MASK_COLUMN] for r in rows
             if (r.get(MASK_COLUMN) or NO_MASK) not in (NO_MASK, '')}
    return rows, masks


def write_tomograms(starFile, rows, masks):
    """ Write a tomograms.star: the rows (tomogram_rows) with the masks
    {tomoName: path} in the emwTomoMask column (None for the others), as
    the jobs that make masks do (emw-mask-draw, emw-maskseg). """
    columns = [c for c in (rows[0].keys() if rows else []) if c != MASK_COLUMN]
    out = Table(columns + [MASK_COLUMN])
    for r in rows:
        values = {c: r[c] for c in columns}
        values[MASK_COLUMN] = masks.get(r['rlnTomoName']) or NO_MASK
        out.addRowValues(**values)
    with StarFile(starFile, 'w') as sf:
        sf.writeTable('global', out, computeFormat='left', timeStamp=True)


class _Row:
    """ A tomograms.star row (dict) with attributes, for tomogram_dims. """
    def __init__(self, values):
        self.__dict__.update(values)

    def _asdict(self):
        return dict(self.__dict__)


# ---------------------- Drawing the masks ----------------------------------

def is_accepted(drawing):
    """ The input mask as it is (mode accept without borders): not drawn,
    the mask of the tomogram is its input mask. """
    return drawing['mode'] == 'accept' and not drawing.get('borders')


class MaskDrawer:
    """ The masks of the drawings of a set of tomograms (drawMasks), for the
    jobs that draw them: emw-mask-draw and emw-maskseg (its training masks).
    A mixin of a ProcessingPipeline with self.cpus (the processes). """

    def _drawn(self, rows, inputMasks, drawings):
        """ The validated drawings {tomoName: (drawing, dims, angpix)}. """
        byName = {r['rlnTomoName']: r for r in rows}
        drawn, errors = {}, []
        for d in drawings:
            name = str(d.get('tomo') or '').strip()
            if name not in byName:
                errors.append(f"{name or '(empty)'}: not a tomogram of the input")
                continue
            if name in drawn:
                errors.append(f"{name}: drawn twice")
                continue
            row = byName[name]
            dims = tomogram_dims(_Row(row), self.project)
            if not dims:
                errors.append(f"{name}: the size of the tomogram is unknown "
                              f"(no tomogram file nor rlnTomoSize).")
                continue
            try:
                drawing = parse_drawing(d, dims)
            except ValueError as e:
                errors += e.args[0]
                continue
            if drawing['mode'] in BASE_MODES and name not in inputMasks:
                errors.append(f"{name}: mode '{drawing['mode']}' needs an input mask "
                              f"({MASK_COLUMN}), the tomogram has none.")
                continue
            drawn[name] = (drawing, dims, RelionStar.getTomoPixelSize(_Row(row)))
        if errors:
            raise Exception('\n'.join(errors))
        return drawn

    def _sdfTasks(self, drawn):
        """ The signed distances to compute, one per contour: {tomo: [files]}
        (in the order of its contours) and the tasks. """
        os.makedirs(self.join('sdf'), exist_ok=True)
        files, tasks = {}, []
        for name, (drawing, dims, angpix) in drawn.items():
            if drawing['mode'] not in CONTOUR_MODES:
                continue
            files[name] = []
            for c in drawing['contours']:
                f = self.join('sdf', f"{name}_{c['axis']}{c['index']}.npy")
                files[name].append(f)
                tasks.append({'file': f, 'contour': c, 'dims': dims})
        return files, tasks

    def _tasks(self, drawn, inputMasks, sdfs):
        """ Create the mask files and return the chunks of Z slices to draw:
        about two per process, of at least MIN_CHUNK slices. """
        import mrcfile
        os.makedirs(self.join('masks'), exist_ok=True)
        toDraw = {n: v for n, v in drawn.items()
                  if v[0]['mode'] != 'none' and not is_accepted(v[0])}
        perTomo = max(1, math.ceil(2 * self.cpus / max(1, len(toDraw))))
        tasks = []
        for name, (drawing, dims, angpix) in toDraw.items():
            maskFile = self.join('masks', f'{name}.mrc')
            with mrcfile.new_mmap(maskFile, shape=tuple(dims[::-1]), mrc_mode=0,
                                  overwrite=True) as mrc:
                mrc.voxel_size = angpix or 1.0
            size = max(MIN_CHUNK, math.ceil(dims[2] / perTomo))
            base = (self.project.join(inputMasks[name])
                    if drawing['mode'] in BASE_MODES else None)
            for k0 in range(0, dims[2], size):
                tasks.append({'tomo': name, 'mask': maskFile, 'drawing': drawing,
                              'dims': dims, 'angpix': angpix, 'base': base,
                              'sdfs': sdfs.get(name),
                              'k0': k0, 'k1': min(dims[2], k0 + size)})
        return tasks

    def _draw(self, drawn, inputMasks):
        """ The two steps (sdf_task, then draw_chunk), in self.cpus processes
        if more than one: the voxels in the mask of each tomogram. """
        import multiprocessing
        import shutil
        pool = None
        if self.cpus > 1:
            # spawn: fresh workers; a fork of this (multithreaded) process can
            # deadlock on a lock held by one of its other threads
            pool = multiprocessing.get_context('spawn').Pool(self.cpus)
            self.log(f"Drawing in {Color.bold(self.cpus)} processes", flush=True)
        run = (lambda f, tasks: pool.imap_unordered(f, tasks)) if pool else map
        try:
            sdfs, tasks = self._sdfTasks(drawn)
            self.log(f"Signed distances of {len(tasks)} contours", flush=True)
            for _ in run(sdf_task, tasks):
                pass
            tasks = self._tasks(drawn, inputMasks, sdfs)
            self.log(f"Masks: {len(tasks)} chunks of Z slices", flush=True)
            voxels = {}
            for name, count in run(draw_chunk, tasks):
                voxels[name] = voxels.get(name, 0) + count
        finally:
            if pool:
                pool.close()
                pool.join()
        shutil.rmtree(self.join('sdf'), ignore_errors=True)
        return voxels

    def drawMasks(self, rows, inputMasks, drawings):
        """ Draw the masks of the drawings (the rows of a 'drawings' table)
        of the tomograms (tomogram_rows): masks/<tomoName>.mrc. Return
        {tomoName: mask} of the drawn tomograms (project path; None: no mask,
        mode none; the input mask of the accepted ones) and the results
        (per tomogram: mode, contours, borders and the fraction of the
        tomogram in the mask), in the order of the drawings. """
        drawn = self._drawn(rows, inputMasks, drawings)
        for name, (drawing, dims, angpix) in drawn.items():
            axes = ', '.join(f"{c['axis'].upper()} {c['index']}" for c in drawing['contours'])
            self.log(f"{Color.bold(name)}: {drawing['mode']}, {len(drawing['contours'])} "
                     f"contours ({axes or '-'}), {len(drawing['borders'])} border lines")
        voxels = self._draw(drawn, inputMasks)
        masks, results = {}, []
        for name, (drawing, dims, angpix) in drawn.items():
            result = {'tomo': name, 'mode': drawing['mode'],
                      'contours': len(drawing['contours']),
                      'borders': len(drawing['borders'])}
            if drawing['mode'] == 'none':
                masks[name] = None
                result['fraction'] = 0.0
            elif is_accepted(drawing):
                masks[name] = inputMasks[name]
                result['fraction'] = None
                self.log(f"{Color.bold(name)}: its input mask, accepted")
            else:
                masks[name] = self.fixOutputPath(os.path.join('masks', f'{name}.mrc'))
                result['fraction'] = round(voxels.get(name, 0) / float(np.prod(dims)), 4)
                self.log(f"{Color.bold(name)}: mask {result['fraction'] * 100:.1f}% of the "
                         f"tomogram" + (Color.warn('  <- empty') if not result['fraction'] else ''))
            results.append(result)
        return masks, results


# ---------------------- The job --------------------------------------------

class MaskDrawPipeline(ProcessingPipeline, MaskDrawer):
    """ emw-mask-draw: the drawn masks of a set of tomograms (see the module
    doc). """
    name = 'emw-mask-draw'

    def __init__(self, args, output):
        ProcessingPipeline.__init__(self, args, output)
        a = self._args
        # Tomograms, or coordinates / particles (only to show them in the
        # wizard): the masks are of their tomograms
        self.inTomoStar, self.inCoordinates = tomograms_star(a['input_tomograms'])
        self.drawings = read_drawings(a.get('drawings'))
        self.keepOthers = to_bool(a.get('keep_others', True))
        # Processes; 'cpus' is also what the queue reserves
        try:
            self.cpus = max(1, count_job_cpus(a) if a.get('cpus') else 1)
        except ValueError:
            raise Exception(f"'cpus' should be a number of processes, got {a.get('cpus')!r}.")

    def prerun(self):
        if self.inCoordinates:
            self.log(f"Input coordinates: {Color.bold(self.inCoordinates)}, the masks "
                     f"are of their tomograms ({self.inTomoStar})")
        rows, inputMasks = tomogram_rows(self.inTomoStar)
        self.log(f"Tomograms: {len(rows)}, with an input mask: {len(inputMasks)}, "
                 f"drawings: {Color.green(len(self.drawings))}")
        drawnMasks, results = self.drawMasks(rows, inputMasks, self.drawings)

        masks = dict(inputMasks) if self.keepOthers else {}
        for name, mask in drawnMasks.items():
            if mask is None:
                masks.pop(name, None)
            else:
                masks[name] = mask
        modes = {r['tomo']: r['mode'] for r in results}
        replaced = [n for n, m in drawnMasks.items()
                    if n in inputMasks and m != inputMasks[n] and modes[n] != 'keep']
        if replaced:
            self.log(Color.warn(f"{len(replaced)} input masks ({MASK_COLUMN}) replaced by "
                                f"the drawn ones: {', '.join(replaced)}"))
        if not self.keepOthers:
            dropped = [n for n in inputMasks if n not in drawnMasks]
            if dropped:
                self.log(Color.warn(f"{len(dropped)} input masks of tomograms not drawn "
                                    f"left out: {', '.join(dropped)}"))
        self._writeOutputs(rows, masks, results, replaced)

    def _writeOutputs(self, rows, masks, results, replaced):
        tomoStar = self.join('tomograms.star')
        write_tomograms(tomoStar, rows, masks)
        with open(self.join('drawn.json'), 'w') as f:
            json.dump(results, f, indent=1)
        self.info['summary'] = {
            'tomograms': len(rows), 'drawn': len(results),
            'with_mask': sum(1 for r in rows if masks.get(r['rlnTomoName'], NO_MASK) != NO_MASK),
            'input_masks_replaced': replaced}
        self.writeRelionOutputNodes([[self.toProjectPath(tomoStar), OUTPUT_NODE_LABELS['Tomograms']]])
        self.writeInfo()


if __name__ == '__main__':
    MaskDrawPipeline.main()
