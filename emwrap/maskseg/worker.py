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
Volume work of emw-mask-train / emw-mask-predict, run in the MASKSEG
environment (numpy, scipy, mrcfile, SimpleITK, nnU-Net v2). Standalone: it
does not import emwrap, so it runs with the environment's python:

    python worker.py prepare|evaluate|postprocess TASKS.json [-o OUT.json] [-j N]

Each task (a dict) has its inputs and outputs, also the prediction folder
(pred_dir, or pred_dirs of several folds) of evaluate and postprocess.

The working grid of a tomogram shares its center (RELION convention, voxel i
of a box of N at pixel size a is at (i - N // 2) * a) and covers the same
field of view at the working pixel size: round(N * a / working) voxels per
axis. Arrays are (z, y, x), as in the MRC files.
"""

import os
import sys
import json
import argparse
from multiprocessing import Pool

import numpy as np


def grid_shape(dims_zyx, apix, working_apix):
    """ The working grid (z, y, x) of a volume of dims_zyx at apix. """
    return tuple(max(1, int(round(n * apix / working_apix))) for n in dims_zyx)


def bin_mean(a, f):
    """ Mean of f x f x f blocks (the trailing voxels are dropped). """
    if f <= 1:
        return np.asarray(a, np.float32)
    s = [n // f * f for n in a.shape]
    a = np.asarray(a[:s[0], :s[1], :s[2]], np.float32)
    return a.reshape(s[0] // f, f, s[1] // f, f, s[2] // f, f).mean((1, 3, 5))


def resample(data, apix, out_shape, out_apix, order=1, cval=None):
    """ data (z, y, x) at apix -> out_shape at out_apix, the same center.
    Block averaging first (anti-aliasing) when out_apix >= 2 apix. """
    from scipy.ndimage import map_coordinates
    full = data.shape
    f = max(1, int(out_apix / apix))
    b = bin_mean(data, f)
    axes, inside = [], []
    for ax in range(3):
        pos = (np.arange(out_shape[ax]) - out_shape[ax] // 2) * out_apix
        i = pos / apix + full[ax] // 2          # voxel of data
        axes.append((i - (f - 1) / 2) / f)      # voxel of the binned data
        inside.append((i >= -0.5) & (i <= full[ax] - 0.5))
    zz, yy, xx = np.meshgrid(*axes, indexing='ij')
    # 'nearest' at the borders of the box (the binned voxels are centered
    # inside it), cval only outside of it
    out = map_coordinates(b, [zz, yy, xx], order=order, mode='nearest').astype(np.float32)
    cval = float(b.mean()) if cval is None else cval
    covered = inside[0][:, None, None] & inside[1][None, :, None] & inside[2][None, None, :]
    out[~covered] = cval
    return out


def write_nifti(a, fn, apix):
    import SimpleITK as sitk
    img = sitk.GetImageFromArray(np.ascontiguousarray(a))
    img.SetSpacing((float(apix),) * 3)
    sitk.WriteImage(img, fn, useCompression=True)


def read_nifti(fn):
    import SimpleITK as sitk
    return sitk.GetArrayFromImage(sitk.ReadImage(fn))


def read_probability(pred_dir, case):
    """ nnU-Net probability of the foreground (label 1), (z, y, x). """
    return np.load(os.path.join(pred_dir, f'{case}.npz'))['probabilities'][1].astype(np.float32)


# ---------------------------------------------------------------- prepare
def prepare(task):
    """ Tomogram (normalized) and, if any, its mask (label >= threshold) on
    the working grid, as nnU-Net NIfTI files. """
    import mrcfile
    w = float(task['working_apix'])
    with mrcfile.mmap(task['tomogram'], mode='r', permissive=True) as m:
        dims = m.data.shape
        shape = grid_shape(dims, float(task['apix']), w)
        if not os.path.exists(task['image']):
            t = resample(m.data, float(task['apix']), shape, w)
            t = (t - t.mean()) / (t.std() + 1e-6)
            write_nifti(t, task['image'], w)
    out = {'case': task['case'], 'shape': list(shape), 'tomo_dims_zyx': list(dims)}
    if task.get('mask') and task.get('label') and not os.path.exists(task['label']):
        with mrcfile.mmap(task['mask'], mode='r', permissive=True) as m:
            data = m.data
            flips = task.get('flips', '')
            if flips:
                data = np.flip(np.asarray(data), axis=tuple(2 - 'xyz'.index(a) for a in flips))
            # Outside of the mask box: background
            soft = resample(data, float(task['mask_apix']), shape, w, cval=0.0)
        label = (soft >= float(task.get('threshold', 0.5))).astype(np.uint8)
        write_nifti(label, task['label'], w)
        out['fraction'] = float(label.mean())
    return out


# --------------------------------------------------------------- evaluate
def surface(m):
    from scipy.ndimage import binary_erosion
    return m & ~binary_erosion(m)


def evaluate(task):
    """ Dice and mean boundary distance (A) of a validation prediction. """
    from scipy.ndimage import distance_transform_edt
    pred = read_probability(task['pred_dir'], task['case']) >= 0.5
    lab = read_nifti(task['label']) > 0
    n = pred.sum() + lab.sum()
    dice = 2 * float((pred & lab).sum()) / n if n else 1.0
    sp, sl = surface(pred), surface(lab)
    bd = None
    if sp.any() and sl.any():
        w = float(task['working_apix'])
        bd = float((distance_transform_edt(~sl)[sp].mean()
                    + distance_transform_edt(~sp)[sl].mean()) / 2 * w)
    return {'case': task['case'], 'tomo': task.get('tomo'), 'dice': dice,
            'boundary_A': bd, 'fraction_true': float(lab.mean()),
            'fraction_pred': float(pred.mean())}


# ------------------------------------------------------------ postprocess
def cleanup_mask(m, min_fraction=0.2):
    """ The connected regions of the mask with at least min_fraction of the
    voxels of the largest one, with their holes filled (3D). """
    from scipy.ndimage import label, binary_fill_holes
    lab, n = label(m)
    if n > 1:
        sizes = np.bincount(lab.ravel())[1:]
        keep = np.flatnonzero(sizes >= min_fraction * sizes.max()) + 1
        m = np.isin(lab, keep)
    return binary_fill_holes(m)


def preview(fn, image, prob, threshold, title=''):
    """ PNG: central XY and XZ slices of the image with the mask contour. """
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 2, figsize=(8, 4.4),
                           gridspec_kw={'width_ratios': [1, 1]})
    for k, sl in enumerate([np.s_[image.shape[0] // 2], np.s_[:, image.shape[1] // 2]]):
        a = image[sl]
        lo, hi = np.percentile(a, [1, 99])
        ax[k].imshow(a, cmap='gray', vmin=lo, vmax=hi)
        if (prob[sl] >= threshold).any():
            ax[k].contour(prob[sl], [threshold], colors='red', linewidths=1.2)
        ax[k].set_title(['XY (central Z)', 'XZ (central Y)'][k], fontsize=8)
        ax[k].axis('off')
    fig.suptitle(title, fontsize=8)
    plt.tight_layout()
    plt.savefig(fn, dpi=90)
    plt.close(fig)


def postprocess(task):
    """ The prediction of a tomogram: its probability on the working grid
    (MRC, float32) and its selection mask on the tomogram grid (MRC, int8,
    1 = mask), with its confidence. With several folds (pred_dirs, one
    prediction folder per fold) the probability is their mean, and the
    disagreement is the fraction of the mask voxels where the folds do not
    all agree. """
    import mrcfile
    dirs = task.get('pred_dirs') or [task['pred_dir']]
    probs = [read_probability(d, task['case']) for d in dirs]
    p = np.mean(probs, axis=0) if len(probs) > 1 else probs[0]
    w = float(task['working_apix'])
    thr = float(task.get('threshold', 0.5))
    small = p >= thr
    if task.get('cleanup'):
        small = cleanup_mask(small)
    disagreement = None
    if len(probs) > 1:
        votes = np.sum([q >= thr for q in probs], axis=0)
        split = (votes > 0) & (votes < len(probs))
        disagreement = float(split.sum()) / max(1, int(small.sum()))
    if task.get('probability'):
        with mrcfile.new(task['probability'], overwrite=True) as m:
            m.set_data(p.astype(np.float32))
            m.voxel_size = w
    dims = task['tomo_dims_zyx']
    apix = float(task['apix'])
    # Nearest working voxel of each tomogram voxel, per axis (same center)
    idx = []
    for ax in range(3):
        pos = (np.arange(dims[ax]) - dims[ax] // 2) * apix
        j = np.floor(pos / w + p.shape[ax] // 2 + 0.5).astype(int)
        idx.append(np.clip(j, 0, p.shape[ax] - 1))
    with mrcfile.new(task['mask'], overwrite=True) as m:
        m.set_data(np.zeros(dims, np.int8))
        m.voxel_size = apix
        rows = small[:, idx[1]][:, :, idx[2]]   # (z_working, y, x) at full y, x
        for z0 in range(0, dims[0], 32):
            z = idx[0][z0:z0 + 32]
            m.data[z0:z0 + len(z)] = rows[z].astype(np.int8)
    inside = p >= thr
    uncertain = float(((p > 0.2) & (p < 0.8)).sum()) / max(1, int(inside.sum()))
    if task.get('preview') and task.get('image'):
        title = (f"{task.get('tomo', task['case'])}  mask {small.mean() * 100:.0f}%  "
                 f"uncertain {uncertain:.2f}"
                 + (f"  disagreement {disagreement:.2f}" if disagreement is not None else ''))
        preview(task['preview'], read_nifti(task['image']),
                np.where(small, np.maximum(p, thr), np.minimum(p, thr * 0.99)), thr, title)
    return {'case': task['case'], 'tomo': task.get('tomo'),
            'fraction': float(small.mean()), 'uncertain_ratio': uncertain,
            'disagreement': disagreement,
            'mean_confidence': float(np.abs(p - 0.5).mean() * 2)}


COMMANDS = {'prepare': prepare, 'evaluate': evaluate, 'postprocess': postprocess}


def main(argv=None):
    ap = argparse.ArgumentParser(prog='maskseg-worker')
    ap.add_argument('command', choices=sorted(COMMANDS))
    ap.add_argument('tasks')
    ap.add_argument('-o', '--output', help="Results (default: TASKS_<command>.json)")
    ap.add_argument('-j', type=int, default=1, help="Processes")
    a = ap.parse_args(argv)
    with open(a.tasks) as f:
        tasks = json.load(f)
    func = COMMANDS[a.command]
    if a.j > 1 and len(tasks) > 1:
        with Pool(min(a.j, len(tasks))) as pool:
            results = list(pool.imap(func, tasks))
    else:
        results = [func(t) for t in tasks]
    for r in results:
        print(f"{a.command}: {r['case']}", flush=True)
    out = a.output or (a.tasks.replace('.json', '') + f'_{a.command}.json')
    with open(out, 'w') as f:
        json.dump(results, f, indent=1)


if __name__ == '__main__':
    main()
