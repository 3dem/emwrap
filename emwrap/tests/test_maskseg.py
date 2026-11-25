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
emw-mask-train / emw-mask-predict helpers: sessions, splits, trainers and
the volume work of worker.py (grid, resampling, prepare / postprocess).

    python -m unittest emwrap.tests.test_maskseg

The worker tests need scipy and SimpleITK (the MASKSEG environment), they
are skipped without them. worker.py is loaded from its file, so they also
run in that environment without emtools:

    maskseg.sh python emwrap/tests/test_maskseg.py
"""

import os
import sys
import json
import tempfile
import unittest
import importlib.util

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
WORKER = os.path.join(os.path.dirname(HERE), 'maskseg', 'worker.py')


def _load_worker():
    spec = importlib.util.spec_from_file_location('maskseg_worker', WORKER)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


try:
    import scipy  # noqa
    import SimpleITK  # noqa
    import mrcfile  # noqa
    HAS_VOLUME_LIBS = True
except ImportError:
    HAS_VOLUME_LIBS = False

try:
    from emwrap.maskseg.common import session_of, split_by_groups, trainer_name
    HAS_EMWRAP = True
except ImportError:
    HAS_EMWRAP = False


@unittest.skipUnless(HAS_EMWRAP, 'emwrap (emtools) not available')
class TestMaskSegCommon(unittest.TestCase):

    def test_session(self):
        self.assertEqual(session_of('11082023_BrnoKrios_Arctis_Autotem_Position_88'),
                         '11082023_BrnoKrios_Arctis_Autotem')
        self.assertEqual(session_of('01122021_BrnoKrios_arctis_lam1_pos6'),
                         '01122021_BrnoKrios_arctis')
        self.assertEqual(session_of('tomo'), 'tomo')

    def test_split_one_fold(self):
        names = [f'c{i}' for i in range(20)]
        groups = {n: f'g{i // 4}' for i, n in enumerate(names)}  # 5 groups of 4
        split, = split_by_groups(names, groups, 0.2)
        val = set(split['val'])
        self.assertEqual(len(val) + len(split['train']), 20)
        self.assertTrue(3 <= len(val) <= 6)
        # The groups are not split
        for g in set(groups.values()):
            members = {n for n in names if groups[n] == g}
            self.assertTrue(members <= val or not (members & val))
        # Deterministic
        self.assertEqual(split_by_groups(names, groups, 0.2), [split])

    def test_split_folds(self):
        names = [f'c{i}' for i in range(30)]
        groups = {n: f'g{i % 6}' for i, n in enumerate(names)}
        splits = split_by_groups(names, groups, 0.2, n_folds=5)
        self.assertEqual(len(splits), 5)
        allVal = [n for s in splits for n in s['val']]
        self.assertEqual(sorted(allVal), sorted(names))  # Each one validated once
        with self.assertRaises(Exception):
            split_by_groups(names[:3], {n: 'g' for n in names[:3]}, 0.2, n_folds=5)

    def test_predict_limits(self):
        from types import SimpleNamespace
        from emwrap.maskseg.mask_predict import MaskPredictPipeline as P
        job = SimpleNamespace(uncertainLimit=None, disagreementLimit=None,
                              LIMITS_ONE_MODEL=P.LIMITS_ONE_MODEL, LIMITS_FOLDS=P.LIMITS_FOLDS)
        one, folds = [{'disagreement': None}], [{'disagreement': 0.3}]
        self.assertEqual(P._limits(job, one), P.LIMITS_ONE_MODEL)
        self.assertEqual(P._limits(job, folds), P.LIMITS_FOLDS)
        job.uncertainLimit, job.disagreementLimit = 0.3, 1.0
        self.assertEqual(P._limits(job, folds), (0.3, 1.0))

    def test_trainer(self):
        self.assertEqual(trainer_name(250), 'nnUNetTrainer_250epochs')
        self.assertEqual(trainer_name('1000'), 'nnUNetTrainer')
        with self.assertRaises(Exception):
            trainer_name(123)


@unittest.skipUnless(HAS_VOLUME_LIBS, 'scipy / SimpleITK / mrcfile not available')
class TestMaskSegWorker(unittest.TestCase):

    def setUp(self):
        self.w = _load_worker()
        self.tmp = tempfile.TemporaryDirectory()
        self.d = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def _mrc(self, name, data, apix):
        import mrcfile
        fn = os.path.join(self.d, name)
        with mrcfile.new(fn, overwrite=True) as m:
            m.set_data(data)
            m.voxel_size = apix
        return fn

    def test_grid_and_center(self):
        w = self.w
        self.assertEqual(w.grid_shape((498, 998, 998), 7.84, 40), (98, 196, 196))
        # A point at the center stays at the center (RELION convention)
        a = np.zeros((40, 80, 80), np.float32)
        a[20, 40, 40] = 1
        b = w.resample(a, 10.0, (10, 20, 20), 40.0, cval=0.0)
        self.assertEqual(np.unravel_index(b.argmax(), b.shape), (5, 10, 10))
        # An off-center block keeps its position in Angstrom
        a = np.zeros((40, 80, 80), np.float32)
        a[:, :, 60:] = 1  # x >= (60 - 40) * 10 = 200 A
        b = w.resample(a, 10.0, (10, 20, 20), 40.0, cval=0.0)
        self.assertTrue(np.all(b[:, :, 16:] > 0.5) and np.all(b[:, :, :14] < 0.5))

    def test_prepare_postprocess(self):
        w = self.w
        tomo = self._mrc('t.mrc', np.random.rand(40, 80, 80).astype(np.float32), 10.0)
        m = np.zeros((20, 40, 40), np.float32)
        m[:, :, :20] = 1  # The left half, at 20 A
        mask = self._mrc('m.mrc', m, 20.0)
        task = {'case': 'c0', 'tomogram': tomo, 'apix': 10.0, 'mask': mask, 'mask_apix': 20.0,
                'working_apix': 40.0, 'image': os.path.join(self.d, 'c0_0000.nii.gz'),
                'label': os.path.join(self.d, 'c0.nii.gz')}
        r = w.prepare(task)
        self.assertEqual(r['shape'], [10, 20, 20])
        label = w.read_nifti(task['label'])
        self.assertAlmostEqual(r['fraction'], 0.5, delta=0.06)
        self.assertTrue(label[:, :, :9].all() and not label[:, :, 11:].any())
        img = w.read_nifti(task['image'])
        self.assertAlmostEqual(float(img.mean()), 0.0, places=4)
        # A prediction equal to the label -> Dice 1, the mask on the tomogram grid
        np.savez(os.path.join(self.d, 'c0.npz'),
                 probabilities=np.stack([1 - label, label]).astype(np.float32))
        e = w.evaluate({'case': 'c0', 'pred_dir': self.d, 'label': task['label'],
                        'working_apix': 40.0})
        self.assertAlmostEqual(e['dice'], 1.0)
        out = os.path.join(self.d, 'sel.mrc')
        pp = w.postprocess({'case': 'c0', 'pred_dir': self.d, 'working_apix': 40.0,
                            'tomo_dims_zyx': [40, 80, 80], 'apix': 10.0, 'mask': out,
                            'probability': os.path.join(self.d, 'p.mrc')})
        import mrcfile
        sel = mrcfile.read(out)
        self.assertEqual(sel.shape, (40, 80, 80))
        self.assertEqual(sel.dtype, np.int8)
        self.assertTrue(sel[:, :, :36].all() and not sel[:, :, 44:].any())
        self.assertLess(pp['uncertain_ratio'], 0.01)

    def test_cleanup_and_folds(self):
        w = self.w
        m = np.zeros((20, 40, 40), bool)
        m[2:18, 5:35, 5:20] = True       # The main region
        m[8:12, 15:20, 10:14] = False    # A hole in it
        m[5:7, 5:7, 30:32] = True        # A small island
        c = w.cleanup_mask(m)
        self.assertTrue(c[10, 17, 12])   # Filled
        self.assertFalse(c[6, 6, 31])    # Removed
        # Two folds: the same mask -> disagreement 0; half of it -> 0.5
        import mrcfile
        tomo = self._mrc('t2.mrc', np.random.rand(20, 40, 40).astype(np.float32), 40.0)
        lab = m.astype(np.float32)
        half = lab.copy(); half[:, :, 12:] = 0
        for k, q in enumerate([lab, half]):
            d = os.path.join(self.d, f'fold_{k}'); os.makedirs(d)
            np.savez(os.path.join(d, 'c1.npz'), probabilities=np.stack([1 - q, q]))
        task = {'case': 'c1', 'working_apix': 40.0, 'tomo_dims_zyx': [20, 40, 40], 'apix': 40.0,
                'mask': os.path.join(self.d, 's1.mrc'), 'cleanup': True,
                'pred_dirs': [os.path.join(self.d, 'fold_0'), os.path.join(self.d, 'fold_1')],
                'image': None}
        r = w.postprocess(task)
        self.assertGreater(r['disagreement'], 0.2)
        task['pred_dirs'] = [os.path.join(self.d, 'fold_0')] * 2
        self.assertEqual(w.postprocess(task)['disagreement'], 0.0)


if __name__ == '__main__':
    unittest.main()
