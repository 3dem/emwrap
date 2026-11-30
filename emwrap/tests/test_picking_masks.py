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

""" The tomogram masks of PickingPipeline (emw-pytom --tomogram-mask, emw-pytme
--target-mask): 'Apply mask?', the masks of the input tomograms.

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
        self.mask = self._mrc('TS_01_mask.mrc', (10, 20, 30))
        self.wrong = self._mrc('wrong.mrc', (10, 20, 20))
        self.inStar = self._p('tomograms.star')
        t = Table(['rlnTomoName', 'emwTomoMask'])
        t.addRowValues(rlnTomoName='TS_01', emwTomoMask=self.mask)
        t.addRowValues(rlnTomoName='TS_02', emwTomoMask='None')
        with StarFile(self.inStar, 'w') as sf:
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
        p.logs = []
        p.log = lambda msg, **k: p.logs.append(str(msg))
        p.inTomoStar = self.inStar
        p.applyMask = PickingPipeline._parseApplyMask(args)
        return p

    def test_parse(self):
        parse = PickingPipeline._parseApplyMask
        self.assertFalse(parse({}))
        self.assertTrue(parse({'apply_mask': 'Yes'}))
        self.assertFalse(parse({'apply_mask': 'No'}))
        # Older forms: the input masks, or the other sources (an error)
        self.assertTrue(parse({'tomogram_masks': '1'}))
        self.assertFalse(parse({'tomogram_masks': '0'}))
        self.assertTrue(parse({'use_tomogram_masks': 'Yes'}))
        for v in ('2', '3'):
            with self.assertRaisesRegex(Exception, 'emw-apply-mask'):
                parse({'tomogram_masks': v})

    def test_mask(self):
        p = self._pipeline(apply_mask='Yes')
        row = _Row(rlnTomoName='TS_01', emwTomoMask=self.mask)
        self.assertEqual(p._tomogramMask(row, self.tomo), self.mask)
        # Without a mask (None, or no column): the whole tomogram, logged
        for row in (_Row(rlnTomoName='TS_02', emwTomoMask='None'), _Row(rlnTomoName='TS_03')):
            self.assertIsNone(p._tomogramMask(row, self.tomo))
            self.assertIn('searching the whole tomogram', p.logs[-1])
        # Not on the tomogram grid
        row = _Row(rlnTomoName='TS_01', emwTomoMask=self.wrong)
        with self.assertRaisesRegex(Exception, 'not on the tomogram grid'):
            p._tomogramMask(row, self.tomo)

    def test_log(self):
        p = self._pipeline(apply_mask='Yes')
        p._logMasks()
        self.assertRegex(p.logs[0], r'1\S* of 2 tomograms')
        self.assertIn('TS_02', p.logs[1])


if __name__ == '__main__':
    unittest.main()
