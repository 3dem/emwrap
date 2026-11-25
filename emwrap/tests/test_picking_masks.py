""" The tomogram masks of PickingPipeline (emw-pytom --tomogram-mask, emw-pytme
--target-mask): from the input tomograms, another tomograms set or a folder.

    python -m unittest emwrap.tests.test_picking_masks
"""

import os
import tempfile
import unittest

import mrcfile
import numpy as np

from emtools.metadata import StarFile, Table
from emwrap.base import PickingPipeline


class _Row:
    def __init__(self, **kw):
        self.__dict__.update(kw)


class TestPickingMasks(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.tomo = self._mrc('TS_01.mrc', (10, 20, 30))
        os.makedirs(self._p('masks'))
        self.mask = self._mrc('masks/rec_TS_01_mask.mrc', (10, 20, 30))
        self._mrc('masks/rec_TS_011_mask.mrc', (10, 20, 30))
        self.wrong = self._mrc('wrong.mrc', (10, 20, 20))
        self.setStar = self._p('tomograms.star')
        t = Table(['rlnTomoName', 'emwTomoMask'])
        t.addRowValues(rlnTomoName='TS_01', emwTomoMask=self.mask)
        t.addRowValues(rlnTomoName='TS_02', emwTomoMask='None')
        with StarFile(self.setStar, 'w') as sf:
            sf.writeTable('global', t)

    def tearDown(self):
        self.tmp.cleanup()

    def _p(self, rel):
        return os.path.join(self.root, rel)

    def _mrc(self, rel, shape):
        with mrcfile.new(self._p(rel), overwrite=True) as mrc:
            mrc.set_data(np.ones(shape, np.int8))
        return self._p(rel)

    def _pipeline(self, **args):
        p = PickingPipeline.__new__(PickingPipeline)
        p.log = lambda *a, **k: None
        p.inTomoStar = 'input.star'
        p.tomoMasksSource = PickingPipeline._parseMasksSource(args)
        p.tomoMasksSet = args.get('tomogram_masks_set', '')
        p.tomoMasksFolder = args.get('tomogram_masks_folder', '')
        p.tomoMasksPattern = args.get('tomogram_masks_pattern', '')
        p._tomoMasks = p._findTomoMasks(['TS_01', 'TS_02'])
        return p

    def test_source(self):
        parse = PickingPipeline._parseMasksSource
        self.assertEqual(parse({}), 0)
        self.assertEqual(parse({'tomogram_masks': '3'}), 3)
        # Older forms
        self.assertEqual(parse({'use_tomogram_masks': 'Yes'}), 1)
        self.assertEqual(parse({'use_tomogram_masks': 'No'}), 0)
        with self.assertRaises(Exception):
            parse({'tomogram_masks': '5'})

    def test_input(self):
        p = self._pipeline(tomogram_masks='1')
        self.assertIsNone(p._tomoMasks)
        row = _Row(rlnTomoName='TS_01', emwTomoMask=self.mask)
        self.assertEqual(p._tomogramMask(row, self.tomo), self.mask)
        row = _Row(rlnTomoName='TS_02', emwTomoMask='None')
        self.assertIsNone(p._tomogramMask(row, self.tomo))
        with self.assertRaisesRegex(Exception, 'no masks'):
            p._tomogramMask(_Row(rlnTomoName='TS_01'), self.tomo)
        # Not on the tomogram grid
        row = _Row(rlnTomoName='TS_01', emwTomoMask=self.wrong)
        with self.assertRaisesRegex(Exception, 'not on the tomogram grid'):
            p._tomogramMask(row, self.tomo)

    def test_set(self):
        p = self._pipeline(tomogram_masks='2', tomogram_masks_set=self.setStar)
        self.assertEqual(p._tomoMasks, {'TS_01': self.mask})
        row = _Row(rlnTomoName='TS_01')
        self.assertEqual(p._tomogramMask(row, self.tomo), self.mask)
        self.assertIsNone(p._tomogramMask(_Row(rlnTomoName='TS_02'), self.tomo))
        with self.assertRaises(Exception):
            self._pipeline(tomogram_masks='2')

    def test_folder(self):
        p = self._pipeline(tomogram_masks='3', tomogram_masks_folder=self._p('masks'))
        # Whole-word match: not rec_TS_011_mask.mrc
        self.assertEqual(p._tomoMasks, {'TS_01': self.mask})
        p = self._pipeline(tomogram_masks='3', tomogram_masks_folder=self._p('masks'),
                           tomogram_masks_pattern='rec_{tomo}_mask.mrc')
        self.assertEqual(p._tomoMasks, {'TS_01': self.mask})
        with self.assertRaisesRegex(Exception, 'not found'):
            self._pipeline(tomogram_masks='3', tomogram_masks_folder=self._p('nope'))

    def test_output_mask(self):
        class _Batch(dict):
            logs = []
            def log(self, msg):
                self.logs.append(msg)
        # Masks of a folder: the output gets the mask used, the input one is
        # replaced (logged)
        p = self._pipeline(tomogram_masks='3', tomogram_masks_folder=self._p('masks'))
        p.outTable = Table(['rlnTomoName', 'emwTomoMask'])
        b = _Batch(tsName='TS_01', tomogram_mask=self.mask)
        row = {'rlnTomoName': 'TS_01', 'emwTomoMask': 'old.mrc'}
        p._setOutputMask(b, row)
        self.assertEqual(row['emwTomoMask'], self.mask)
        self.assertIn('replaced', b.logs[-1])
        row = {'rlnTomoName': 'TS_02', 'emwTomoMask': 'old.mrc'}
        p._setOutputMask(_Batch(tsName='TS_02', tomogram_mask=None), row)
        self.assertEqual(row['emwTomoMask'], 'None')
        # The input masks: kept as they are
        p = self._pipeline(tomogram_masks='1')
        p.outTable = Table(['rlnTomoName', 'emwTomoMask'])
        row = {'rlnTomoName': 'TS_01', 'emwTomoMask': self.mask}
        p._setOutputMask(_Batch(tsName='TS_01', tomogram_mask=self.mask), row)
        self.assertEqual(row['emwTomoMask'], self.mask)


if __name__ == '__main__':
    unittest.main()
