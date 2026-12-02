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

""" Apply per-tomogram masks (e.g. segmentations of a compartment) to a set
of tomograms (emw-apply-mask): each tomogram gets its selection mask, on its
own grid. The particles in or outside of the masks are selected by
emw-subset-particles ('Remove by tomogram mask', which uses process_tomogram
and the functions of this module).

The masks are MRC files, one per tomogram, matched by name: from a folder
(any naming, e.g. rec_<tomoName>_mask.mrc) or from the masks of a tomograms
set made by this job (the emwTomoMask column, see below).

Geometry. A mask and its tomogram share the center: a position p (Angstrom,
from the tomogram center, as RELION 5 centered coordinates) is the voxel

    i = p / angpix + N / 2      (per axis, N the number of voxels)

of each of them (RelionStar.centeredAngstToPixel). With the same pixel size a
larger mask is cropped to the tomogram box, and the part of a smaller mask's
box that does not cover the tomogram is not masked: nothing is done there
(its coordinates are kept, and the selection mask is 1). Different pixel
sizes are an error, unless the masks are rescaled (nearest neighbour, the
masks are regions, not densities). The mask pixel size is the one in its
header, or the one given in the form when headers are wrong (a common case:
masks resampled from another tomogram without fixing the header). Masks
whose field of view is very different from the tomogram one are refused
(a wrong pixel size, or masks of other tomograms), unless that check is
disabled. Masks drawn on tomograms in another frame (e.g. reconstructed with
IMOD/TOMOMAN instead of Warp: rotated 180 degrees about Y) can be flipped.

Excluded masks. Masks can be left out by name ('Exclude masks': tomogram
or mask file names, separated by commas, e.g. wrong predictions): their
tomograms are then those without a mask ('Tomograms without a mask').

Selection. A voxel (or a coordinate, in emw-subset-particles) is inside
where the mask is >= the
threshold (soft masks are fine); the selection is the inside, or the outside
if inverted, plus the uncovered part of the tomogram.

Output:
    tomograms.star: the tomograms (Tomograms), with the column emwTomoMask:
        masks/<tomoName>.mrc, the selection mask on the tomogram grid (int8,
        1 = selected, the pixel size of the tomogram), e.g. for the viewers
        as the tomogram mask of template matching (emw-pytom) or to select
        the particles in them (emw-subset-particles). Masks of a
        folder are always written (they may be on another grid, flipped or
        soft); with masks of a tomograms set (already on the tomogram grid)
        'write_masks' No points the column to them instead. None for the
        tomograms without a mask.
    info.json summary: the masks per tomogram.

The tomograms are processed in 'cpus' processes (one tomogram each, about
the size of its selection mask in memory), in the order of their names.
"""

import fnmatch
import os
import re

import numpy as np

from emtools.utils import Color
from emtools.metadata import StarFile, Table, RelionStar

from emwrap.base.job_resources import count_job_cpus
from emwrap.base.subset_ts import SubsetTsPipeline
from emwrap.base.wizards import to_bool, to_float


MASK_COLUMN = 'emwTomoMask'  # Per tomogram selection mask (tomograms.star)
MASK_EXTENSIONS = ('.mrc', '.rec', '.map')
NO_MASK = 'None'  # Value of MASK_COLUMN for a tomogram without a mask

# mask_source
SOURCE_FOLDER = 0      # MRC files of a folder, matched by name
SOURCE_TOMOGRAMS = 1   # emwTomoMask of a tomograms set (this job's output)
SOURCE_INPUT = 2       # emwTomoMask of the input tomograms (e.g. to invert
                       # them or to leave out some)

# no_mask: tomograms without a mask (not masked: kept by default)
NO_MASK_EXCLUDE = 0    # Left out of the output (with their particles)
NO_MASK_KEEP = 1       # Kept unchanged (all their particles), the default
NO_MASK_ERROR = 2      # The job fails
NO_MASK_CHOICES = (NO_MASK_KEEP, NO_MASK_EXCLUDE, NO_MASK_ERROR)  # default first


class MaskError(Exception):
    pass


# --------------------------------------------------------------------------
# Matching masks and tomograms
# --------------------------------------------------------------------------
def list_masks(folder):
    """ The mask files (names) of a folder, sorted. """
    if not folder or not os.path.isdir(folder):
        raise MaskError(f"The masks folder was not found: {folder}")
    return sorted(f for f in os.listdir(folder)
                  if f.lower().endswith(MASK_EXTENSIONS)
                  and os.path.isfile(os.path.join(folder, f)))


def _stem(filename):
    return os.path.splitext(filename)[0]


def _nameRegex(tomoName):
    """ tomoName as a whole token of a file name: not preceded or followed
    by a letter or digit (Position_1 does not match Position_11). """
    return re.compile(r'(?<![A-Za-z0-9])' + re.escape(tomoName) + r'(?![A-Za-z0-9])')


def match_masks(tomoNames, files, pattern=''):
    """ Match the tomograms with the mask files (names).

    With a pattern (a glob with {tomo}, e.g. 'rec_{tomo}_mask.mrc') the file
    of each tomogram is the one matching it. Without it, a file belongs to
    the tomogram whose name it contains as a whole token (the longest one if
    several do); a tomogram with several files gets the shortest name (e.g.
    rec_X_mask.mrc rather than rec_X_membrane_mask.mrc), the others are
    reported.

    Return (matches {tomoName: file}, ambiguous {tomoName: [other files]},
    unused [files of no tomogram]). """
    tomoNames = list(tomoNames)
    matches, ambiguous = {}, {}
    pattern = (pattern or '').strip()

    if pattern:
        if '{tomo}' not in pattern:
            raise MaskError(f"The mask name pattern should contain {{tomo}}: {pattern}")
        for name in tomoNames:
            glob = pattern.replace('{tomo}', name.replace('[', '[[]'))
            found = [f for f in files if fnmatch.fnmatchcase(f, glob)]
            if len(found) > 1:
                raise MaskError(f"Several masks match '{glob}' for {name}: "
                                f"{', '.join(found)}")
            if found:
                matches[name] = found[0]
    else:
        regexes = [(name, _nameRegex(name)) for name in tomoNames]
        owners = {}
        for f in files:
            stem = _stem(f)
            names = [name for name, rx in regexes if rx.search(stem)]
            if names:
                owners.setdefault(max(names, key=len), []).append(f)
        for name, found in owners.items():
            found = sorted(found, key=lambda f: (len(f), f))
            matches[name] = found[0]
            if len(found) > 1:
                ambiguous[name] = found[1:]

    used = set(matches.values()) | {f for fs in ambiguous.values() for f in fs}
    return matches, ambiguous, [f for f in files if f not in used]


def parse_names(text):
    """ The names of a comma separated list (also spaces or new lines),
    in their order, without repetitions. """
    names = []
    for n in re.split(r'[,\s]+', text or ''):
        if n and n not in names:
            names.append(n)
    return names


def exclude_masks(masks, names):
    """ The masks {tomoName: path} without those named: a name is the
    tomogram one, or the mask file name, with or without its extension.

    Return (masks, excluded [tomoNames], unknown [names of no mask]). """
    excluded, unknown = set(), []
    for n in names:
        found = {t for t, path in masks.items()
                 if n in (t, os.path.basename(path), _stem(os.path.basename(path)))}
        if found:
            excluded |= found
        else:
            unknown.append(n)
    return ({t: p for t, p in masks.items() if t not in excluded},
            sorted(excluded), unknown)


# --------------------------------------------------------------------------
# Geometry
# --------------------------------------------------------------------------
def read_mask(path):
    """ The mask data (memory mapped, z y x) and its header pixel size (A,
    None if not set). """
    import mrcfile
    try:
        mrc = mrcfile.mmap(path, mode='r', permissive=True)
    except Exception as e:
        raise MaskError(f"Could not read the mask {path}: {e}")
    data = mrc.data
    if data is None or data.ndim != 3:
        raise MaskError(f"The mask {path} is not a volume "
                        f"(dimensions: {None if data is None else data.shape}).")
    angpix = float(mrc.voxel_size.x)
    return data, (angpix if angpix > 0 else None)


def flip_mask(data, flips):
    """ The mask flipped along the axes in flips ('x', 'y', 'z'), a view. """
    axes = tuple(a for a, k in ((2, 'x'), (1, 'y'), (0, 'z')) if k in flips)
    return np.flip(data, axis=axes) if axes else data


def index_map(nOut, angpixOut, nIn, angpixIn):
    """ For each voxel of an axis of nOut voxels (angpixOut A), the nearest
    voxel of the same position in an axis of nIn voxels (angpixIn A), with
    the same center (voxel i is at p = (i - n / 2) * angpix, as RELION);
    -1 where it is outside. """
    pos = (np.arange(nOut) - nOut / 2) * angpixOut
    idx = np.floor(pos / angpixIn + nIn / 2 + 0.5).astype(np.int64)
    idx[(idx < 0) | (idx >= nIn)] = -1
    return idx


def coordinates_to_voxels(coords, dims):
    """ The voxels (N x 3: x, y, z) of coordinates in voxels (N x 3, voxel i
    is centered at the coordinate i): floor(c + 0.5), so a coordinate at
    i + 0.5 is of the voxel i + 1. -1 rows for those outside of the box
    (dims: X, Y, Z). The one rule of the jobs and of the viewers (EMhub). """
    vox = np.floor(np.asarray(coords, dtype=np.float64) + 0.5).astype(np.int64)
    outside = ((vox < 0) | (vox >= np.asarray(dims))).any(axis=1)
    vox[outside] = -1
    return vox


def positions_to_coordinates(pos, dims, angpix):
    """ The coordinates in voxels of positions (N x 3, A from the center)
    in a box of dims (X, Y, Z) voxels of angpix A. """
    return (np.asarray(pos, dtype=np.float64) / angpix
            + np.asarray(dims, dtype=np.float64) / 2)


def positions_to_voxels(pos, dims, angpix):
    """ The mask voxels (N x 3: x, y, z) of positions (N x 3, A from the
    center), -1 rows for those outside the mask box (dims: X, Y, Z). """
    return coordinates_to_voxels(positions_to_coordinates(pos, dims, angpix), dims)


def mask_values(data, pos, angpix):
    """ The mask values at the positions (A from the center), NaN outside
    of the mask box. Only those voxels are read (memory mapped mask). """
    return coordinate_mask_values(
        data, positions_to_coordinates(pos, data.shape[::-1], angpix))


def coordinate_mask_values(data, coords):
    """ The mask values at coordinates in voxels of the mask (N x 3, see
    coordinates_to_voxels), NaN outside of the mask box. For masks on the
    tomogram grid these are the tomogram coordinates of the viewers. """
    vox = coordinates_to_voxels(coords, data.shape[::-1])
    values = np.full(len(vox), np.nan, dtype=np.float64)
    inside = vox[:, 0] >= 0
    if inside.any():
        v = vox[inside]
        values[inside] = voxel_values(data, v)
    return values


def voxel_values(data, vox):
    """ The values of the voxels (N x 3: x, y, z) of a mask (z y x). A
    memory mapped mask (read_mask) is read from its file, the Z planes of
    the voxels one by one: page faults of a memory map can take seconds each
    on a network file system (GPFS), minutes for the masks of a set. """
    vox = np.asarray(vox)
    fn = getattr(data, 'filename', None)
    if not (isinstance(data, np.memmap) and fn and data.flags['C_CONTIGUOUS']):
        return np.asarray(data[vox[:, 2], vox[:, 1], vox[:, 0]], dtype=np.float64)
    nz, ny, nx = data.shape
    plane = ny * nx
    values = np.empty(len(vox), dtype=np.float64)
    with open(fn, 'rb') as f:
        for z in np.unique(vox[:, 2]):
            f.seek(data.offset + int(z) * plane * data.dtype.itemsize)
            p = np.fromfile(f, dtype=data.dtype, count=plane).reshape(ny, nx)
            rows = vox[:, 2] == z
            values[rows] = p[vox[rows, 1], vox[rows, 0]]
    return values


def selection(values, threshold, invert):
    """ The selected coordinates of the mask values (mask_values): inside
    (>= threshold), or outside if inverted, and always those not covered by
    the mask (NaN). """
    values = np.asarray(values, dtype=np.float64)
    covered = ~np.isnan(values)
    inside = np.zeros(len(values), bool)
    inside[covered] = values[covered] >= threshold
    return np.where(covered, inside != invert, True)


def selection_mask(data, angpix, dims, tomoAngpix, threshold, invert):
    """ The selection mask (int8, z y x) on a tomogram grid of dims (X, Y,
    Z) voxels of tomoAngpix A: 1 where selected (see selection), the mask
    resampled by nearest neighbour, slab by slab. Also return the fraction
    of the tomogram covered by the mask. """
    ix, iy, iz = (index_map(n, tomoAngpix, m, angpix)
                  for n, m in zip(dims, data.shape[::-1]))
    out = np.ones((dims[2], dims[1], dims[0]), dtype=np.int8)
    okX, okY = ix >= 0, iy >= 0
    sx, sy = ix[okX], iy[okY]
    for z, mz in enumerate(iz):
        if mz < 0:
            continue
        plane = np.asarray(data[mz], dtype=np.float32)[np.ix_(sy, sx)]
        out[z][np.ix_(okY, okX)] = (plane >= threshold) != invert
    covered = (iz >= 0).mean() * okY.mean() * okX.mean()
    return out, float(covered)


def tomogram_dims(row, project):
    """ Dimensions (X, Y, Z voxels) of the reconstructed tomogram of a
    tomograms.star row: from its MRC header, or from rlnTomoSize* and the
    binning without the file. None if unknown. """
    import mrcfile
    try:
        path = project.join(RelionStar.getTomogram(row._asdict()))
        if os.path.exists(path):
            with mrcfile.mmap(path, mode='r', permissive=True) as mrc:
                return list(mrc.data.shape[::-1])
    except Exception:
        pass
    if all(hasattr(row, f'rlnTomoSize{a}') for a in 'XYZ'):
        return [int(round(RelionStar.reconstructedTomoSize(row, f'rlnTomoSize{a}')))
                for a in 'XYZ']
    return None


def check_pixel_size(tomoName, maskAngpix, tomoAngpix, rescale, tolerance):
    """ Raise MaskError if the pixel sizes differ (more than tolerance, a
    fraction) and the masks are not rescaled. Return True if they differ. """
    differ = abs(maskAngpix - tomoAngpix) > tolerance * tomoAngpix
    if differ and not rescale:
        raise MaskError(
            f"Pixel size mismatch for tomogram {tomoName}: the mask has "
            f"{maskAngpix:.3f} A/px and the tomogram {tomoAngpix:.3f} A/px. "
            "Enable 'Rescale masks' to resample the masks to the tomogram "
            "pixel size or, if the mask header is wrong, set 'Mask pixel size'.")
    return differ


def check_field_of_view(tomoName, maskDims, maskAngpix, tomoSize, tolerance):
    """ Raise MaskError if the mask box (X and Y, A) differs from the
    tomogram one (tomoSize, A) by more than tolerance (a fraction). """
    for axis, n, size in zip('XY', maskDims, tomoSize):
        extent = n * maskAngpix
        if size and abs(extent - size) > tolerance * size:
            raise MaskError(
                f"The mask of tomogram {tomoName} covers {extent:.0f} A in {axis} "
                f"({n} px x {maskAngpix:.3f} A/px) and the tomogram {size:.0f} A: "
                "the mask pixel size is probably wrong (set 'Mask pixel size') "
                "or the mask is of another tomogram. Disable 'Check the field "
                "of view' if this is expected.")


def mask_params(threshold=0.5, invert=False, **params):
    """ The selection parameters of process_tomogram (picklable): by
    default those of masks already on the tomogram grid (emwTomoMask). """
    p = {'from_folder': False, 'mask_angpix': None, 'flips': '', 'rescale': False,
         'pixel_tolerance': 0.01, 'check_fov': True, 'fov_tolerance': 0.1,
         'write_masks': False, 'threshold': threshold, 'invert': invert}
    p.update(params)
    return p


def tomogram_masks(table, names=None):
    """ {tomoName: mask} (emwTomoMask, as in the file) of the rows of a
    tomograms table with a mask (of the tomograms in names, if given).
    MaskError if the table has no masks column. """
    if not table.hasColumn(MASK_COLUMN):
        raise MaskError(f"no masks ({MASK_COLUMN} column)")
    return {r.rlnTomoName: getattr(r, MASK_COLUMN) for r in table
            if (names is None or r.rlnTomoName in names)
            and getattr(r, MASK_COLUMN) != NO_MASK}


def set_mask_column(tomoStar, masks):
    """ Set the emwTomoMask column of a tomograms.star to the masks
    {tomoName: path} (None for the others). Return the tomograms whose
    input mask was (replaced by another one, removed). """
    table = StarFile.getTableFromFile('global', tomoStar)
    columns = [c for c in table.getColumnNames() if c != MASK_COLUMN]
    out = Table(columns + [MASK_COLUMN])
    replaced, removed = [], []
    for row in table:
        values = row._asdict()
        old = values.get(MASK_COLUMN) or NO_MASK
        new = masks.get(row.rlnTomoName) or NO_MASK
        if old != NO_MASK and old != new:
            (removed if new == NO_MASK else replaced).append(row.rlnTomoName)
        values[MASK_COLUMN] = new
        out.addRowValues(**values)
    with StarFile(tomoStar, 'w') as sf:
        sf.writeTable('global', out, computeFormat='left', timeStamp=True)
    return replaced, removed


def process_tomogram(task):
    """ Apply the mask of one tomogram (in a worker process, see
    ApplyMaskPipeline._results). task: tomo, mask (path), tomo_angpix,
    dims (X, Y, Z or None), positions ((1-based rows, N x 3 A) or None: the
    particles of emw-subset-particles), output (path of the selection mask
    to write, or None) and params (mask_params).

    Returns {info, text, warnings, kept (0-based rows of the selected
    particles)}, or {error} (e.g. a pixel size mismatch, MaskError). """
    p, tomo = task['params'], task['tomo']
    try:
        data, headerAngpix = read_mask(task['mask'])
        data = flip_mask(data, p['flips'])
        # The selection masks of emw-apply-mask are on the tomogram grid
        angpix = (p['mask_angpix'] or headerAngpix) if p['from_folder'] else headerAngpix
        if not angpix:
            raise MaskError(f"The mask of tomogram {tomo} has no pixel size in "
                            f"its header ({task['mask']}): set 'Mask pixel size'.")
        tomoAngpix, dims = task['tomo_angpix'], task['dims']
        rescaled = check_pixel_size(tomo, angpix, tomoAngpix, p['rescale'],
                                    p['pixel_tolerance'])
        if p['check_fov'] and dims:
            check_field_of_view(tomo, data.shape[::-1], angpix,
                                [n * tomoAngpix for n in dims], p['fov_tolerance'])
    except MaskError as e:
        return {'error': str(e)}

    info = {'mask_angpix': angpix, 'tomo_angpix': tomoAngpix,
            'mask_dims': list(data.shape[::-1]), 'tomo_dims': dims,
            'rescaled': bool(rescaled)}
    text = (f"{Color.bold(tomo)}: {os.path.basename(task['mask'])} "
            f"{'x'.join(map(str, info['mask_dims']))} px {angpix:.3f} A")
    warnings = []
    if task['output']:
        import mrcfile
        sel, covered = selection_mask(data, angpix, dims, tomoAngpix,
                                      p['threshold'], p['invert'])
        with mrcfile.new(task['output'], overwrite=True) as mrc:
            mrc.set_data(sel)
            mrc.voxel_size = tomoAngpix
        fraction = float(sel.mean())
        del sel
        info.update(selected_fraction=round(fraction, 4),
                    covered_fraction=round(covered, 4))
        text += (f" -> {'x'.join(map(str, dims))} px {tomoAngpix:.3f} A, "
                 f"selected {Color.green(f'{fraction * 100:.1f}%')}")
        if covered < 0.999:
            text += f", covers {covered * 100:.1f}% of the tomogram"
        if fraction == 0:
            warnings.append(f"{tomo}: nothing is selected (empty mask?).")
    elif dims is None and p.get('write_masks'):
        warnings.append(f"{tomo}: unknown tomogram size, its mask is not written.")
    kept = []
    if task['positions'] is not None:
        idx, pos = task['positions']
        values = mask_values(data, pos, angpix)
        sel = selection(values, p['threshold'], p['invert'])
        kept = (np.asarray(idx) - 1)[sel].tolist()
        info.update(particles=int(len(sel)), selected=int(sel.sum()),
                    uncovered=int(np.isnan(values).sum()))
        text += f", particles {Color.green(int(sel.sum()))} / {len(sel)}"
    return {'info': info, 'text': text, 'warnings': warnings, 'kept': kept}


# --------------------------------------------------------------------------
# The job
# --------------------------------------------------------------------------
class ApplyMaskPipeline(SubsetTsPipeline):
    """ emw-apply-mask: the selection masks of a set of tomograms (see the
    module doc). The output is written as emw-subset-ts does (_writeSubset:
    the tomograms without a mask can be left out), plus the masks column of
    tomograms.star. """
    name = 'emw-apply-mask'

    def __init__(self, args, output):
        # Every tomogram by default; _prepareDeselection decides
        args = dict(args)
        args['mode'] = '0'
        SubsetTsPipeline.__init__(self, args, output)
        a = self._args
        self.maskSource = self._parseEnum(a.get('mask_source'), 'mask_source',
                                          (SOURCE_FOLDER, SOURCE_TOMOGRAMS, SOURCE_INPUT))
        self.masksFolder = (a.get('masks_folder') or '').strip()
        self.masksTomograms = (a.get('masks_tomograms') or '').strip()
        self.pattern = (a.get('masks_pattern') or '').strip()
        self.excludeNames = parse_names(a.get('exclude_masks'))
        self.maskAngpix = to_float(a.get('mask_angpix'))
        if self.maskAngpix is not None and self.maskAngpix <= 0:
            raise Exception("'Mask pixel size' should be a positive number of A/px.")
        self.rescale = to_bool(a.get('rescale', False))
        self.pixelTolerance = self._parsePercent(a.get('pixel_tolerance'), 1.0,
                                                 'pixel_tolerance')
        self.checkFov = to_bool(a.get('check_fov', True))
        self.fovTolerance = self._parsePercent(a.get('fov_tolerance'), 10.0,
                                               'fov_tolerance')
        self.threshold = to_float(a.get('threshold'))
        self.threshold = 0.5 if self.threshold is None else self.threshold
        self.invert = to_bool(a.get('invert', False))
        self.flips = ''.join(k for k in 'xyz' if to_bool(a.get(f'flip_{k}', False)))
        self.noMask = self._parseEnum(a.get('no_mask'), 'no_mask', NO_MASK_CHOICES)
        self.writeMasks = to_bool(a.get('write_masks', True))
        # Tomograms processed at the same time (processes); 'cpus' is also
        # what the queue reserves (job_resources.count_job_cpus)
        try:
            self.cpus = max(1, count_job_cpus(a) if a.get('cpus') else 1)
        except ValueError:
            raise Exception(f"'cpus' should be a number of processes, got {a.get('cpus')!r}.")
        self.excludedTiltsMap = {}
        self.masks = {}  # {tomoName: output mask path}, for the column

    @staticmethod
    def _parsePercent(value, default, name):
        v = to_float(value)
        v = default if v is None else v
        if v < 0:
            raise Exception(f"'{name}' should be a percentage >= 0.")
        return v / 100.0

    # ------------------------------------------------------------------
    def _tomogramsTable(self):
        return self._readGlobalTable(self.projectFile(
            self._getTomogramsStar(self.inputSet)))

    def _findMasks(self, tomoNames):
        """ {tomoName: mask path} of the input tomograms. """
        if self.maskSource in (SOURCE_TOMOGRAMS, SOURCE_INPUT):
            source = self.masksTomograms if self.maskSource == SOURCE_TOMOGRAMS else self.inputSet
            if not source:
                raise MaskError("Select the tomograms set with the masks "
                                "(an emw-apply-mask output).")
            table = self._readGlobalTable(self.projectFile(
                self._getTomogramsStar(source)))
            try:
                masks = {n: self.projectFile(m)
                         for n, m in tomogram_masks(table, tomoNames).items()}
            except MaskError as e:
                raise MaskError(f"{source} has {e}: use tomograms with masks (e.g. "
                                "of emw-apply-mask, emw-mask-draw or emw-maskseg).")
            self.log(f"Masks from {Color.bold(source)}: "
                     f"{Color.green(len(masks))} of {len(table)} tomograms")
            return masks

        folder = self.projectFile(self.masksFolder) if self.masksFolder else ''
        files = list_masks(folder)
        matches, ambiguous, unused = match_masks(tomoNames, files, self.pattern)
        self.log(f"Masks folder {Color.bold(folder)}: {len(files)} files, "
                 f"{Color.green(len(matches))} matched"
                 + (f" (pattern {Color.cyan(self.pattern)})" if self.pattern else ""))
        for name, others in sorted(ambiguous.items()):
            self.log(Color.warn(f"Tomogram {name}: several masks, using "
                                f"{matches[name]}, not: {', '.join(others)} "
                                "(set 'Mask name pattern' to choose)."))
        if unused:
            self.log(f"{len(unused)} masks of no input tomogram, e.g. "
                     f"{', '.join(unused[:5])}")
        self.info['summary']['masks_unused'] = len(unused)
        self.info['summary']['masks_ambiguous'] = {k: v for k, v in ambiguous.items()}
        return {name: os.path.join(folder, f) for name, f in matches.items()}

    def _maskParams(self):
        """ The selection parameters of process_tomogram (picklable). """
        return mask_params(self.threshold, self.invert,
                           from_folder=self.maskSource == SOURCE_FOLDER,
                           mask_angpix=self.maskAngpix, flips=self.flips,
                           rescale=self.rescale, pixel_tolerance=self.pixelTolerance,
                           check_fov=self.checkFov, fov_tolerance=self.fovTolerance,
                           write_masks=self.writeMasks)

    def _results(self, tasks):
        """ process_tomogram of each task, in their order: in self.cpus
        processes (one tomogram each) if more than one. """
        if self.cpus <= 1 or len(tasks) <= 1:
            for task in tasks:
                yield process_tomogram(task)
            return
        import multiprocessing
        n = min(self.cpus, len(tasks))
        self.log(f"Processing {len(tasks)} tomograms in {Color.bold(n)} processes")
        # spawn: fresh workers; a fork of this (multithreaded) process can
        # deadlock on a lock held by one of its other threads
        ctx = multiprocessing.get_context('spawn')
        with ctx.Pool(n) as pool:
            # In order, the next ones are being processed meanwhile
            yield from pool.imap(process_tomogram, tasks)

    def _prepareDeselection(self):
        """ The tomograms (self.subsetNames) and their masks (self.masks). """
        if RelionStar.isTomoOptimisationSet(self.inputSet):
            raise Exception(
                "emw-apply-mask takes a set of tomograms (tomograms.star). To "
                "keep the particles in the masks of their tomograms (or outside "
                "of them), use emw-subset-particles ('Remove by tomogram mask') "
                "with the coordinates and the tomograms.star of this job.")
        tomoTable = self._tomogramsTable()
        tomoRows = {r.rlnTomoName: r for r in tomoTable}
        try:
            masks = self._findMasks(set(tomoRows))
        except MaskError as e:
            raise Exception(str(e))
        excluded = []
        if self.excludeNames:
            masks, excluded, unknown = exclude_masks(masks, self.excludeNames)
            self.log(f"Excluded masks: {Color.bold(len(excluded))} "
                     f"({', '.join(excluded)})")
            if unknown:
                self.log(Color.warn(f"{len(unknown)} excluded names are not of any "
                                    f"mask: {', '.join(unknown)}"))
            self.info['summary'].update(excluded_masks=excluded,
                                        excluded_unknown=unknown)

        missing = sorted(set(tomoRows) - set(masks))
        if missing:
            msg = (f"{len(missing)} of {len(tomoRows)} tomograms have no mask: "
                   f"{', '.join(missing[:10])}{' ...' if len(missing) > 10 else ''}")
            # The excluded ones do not make the job fail
            if self.noMask == NO_MASK_ERROR and set(missing) - set(excluded):
                raise Exception(msg)
            self.log(Color.warn(msg + (", they are kept unchanged."
                                       if self.noMask == NO_MASK_KEEP
                                       else ", they are left out.")))
        if not masks:
            raise Exception("No tomogram has a mask.")
        if self.maskSource == SOURCE_FOLDER and not self.writeMasks:
            # The output tomograms must have their masks (emwTomoMask), and
            # those of a folder are not on the tomogram grid
            self.log(Color.warn("Masks of a folder: the selection masks are written "
                                "('Write the selection masks?' No is for the masks "
                                "of a tomograms set)."))
            self.writeMasks = True

        self.log(f"Threshold: {Color.bold(self.threshold)}, "
                 f"selection: {Color.bold('outside' if self.invert else 'inside')} "
                 "of the masks"
                 + (f", flipped: {Color.bold(self.flips.upper())}" if self.flips else "")
                 + (f", mask pixel size: {Color.bold(self.maskAngpix)} A"
                    if self.maskAngpix else ""))

        perTomo = {}
        keptNames = set()
        params = self._maskParams()
        tasks = []
        for tomoName in sorted(tomoRows):
            if tomoName not in masks:
                if self.noMask == NO_MASK_KEEP:
                    keptNames.add(tomoName)
                    self.masks[tomoName] = NO_MASK
                continue
            row = tomoRows[tomoName]
            tomoAngpix = RelionStar.getTomoPixelSize(row)
            if not tomoAngpix:
                raise Exception(f"Tomogram {tomoName} has no pixel size "
                                "(rlnTomoTiltSeriesPixelSize).")
            dims = tomogram_dims(row, self.project)
            if dims is None and self.maskSource == SOURCE_FOLDER:
                raise Exception(f"Tomogram {tomoName}: unknown size (no tomogram file "
                                "and no rlnTomoSizeX/Y/Z), its mask can not be put "
                                "on the tomogram grid.")
            out = None
            if self.writeMasks and dims:
                out = self.join('masks', f'{tomoName}.mrc')
            tasks.append({'tomo': tomoName, 'mask': masks[tomoName],
                          'tomo_angpix': tomoAngpix, 'dims': dims,
                          'positions': None,
                          'output': out, 'params': params})

        if any(t['output'] for t in tasks):
            self.mkdir('masks')
        for task, result in zip(tasks, self._results(tasks)):
            tomoName = task['tomo']
            if 'error' in result:
                raise Exception(result['error'])
            for w in result['warnings']:
                self.log(Color.warn(w))
            info = result['info']
            info['mask'] = self.projectPath(task['mask'])
            if task['output']:
                self.masks[tomoName] = self.fixOutputPath(
                    os.path.join('masks', f'{tomoName}.mrc'))
            elif self.maskSource != SOURCE_FOLDER:
                self.masks[tomoName] = self.projectPath(task['mask'])
            self.log(result['text'])
            perTomo[tomoName] = info
            keptNames.add(tomoName)

        self.subsetNames = keptNames
        summary = self.info['summary']
        summary.update(tomograms=len(tomoRows), with_mask=len(perTomo),
                       without_mask=len(missing), threshold=self.threshold,
                       invert=self.invert, flips=self.flips, tomos=perTomo)

    def _addMaskColumn(self):
        """ The emwTomoMask column in the output tomograms.star: the masks
        of this job, replacing those of the input tomograms (logged, unless
        they are made from them: SOURCE_INPUT). """
        replaced, removed = set_mask_column(self.join('tomograms.star'), self.masks)
        if self.maskSource == SOURCE_INPUT:
            replaced = []
        if replaced:
            self.log(Color.warn(f"{len(replaced)} input masks ({MASK_COLUMN}) replaced "
                                f"by the new ones: {', '.join(replaced)}"))
        if removed:
            self.log(Color.warn(f"{len(removed)} input masks removed (these tomograms "
                                f"have no new mask, or it was excluded): {', '.join(removed)}"))
        self.info['summary'].update(input_masks_replaced=replaced,
                                    input_masks_removed=removed)

    def _writeSubset(self):
        SubsetTsPipeline._writeSubset(self)
        self._addMaskColumn()
        self.writeInfo()


if __name__ == '__main__':
    ApplyMaskPipeline.main()
