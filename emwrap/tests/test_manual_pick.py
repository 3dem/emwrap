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

""" emw-manual-pick and its wizard (no datasets needed):

    python -m unittest emwrap.tests.test_manual_pick
"""

import json
import os
import tempfile
import unittest

import mrcfile
import numpy as np

from emtools.metadata import StarFile, RelionStar
from emtools.utils import FolderManager

from emwrap.base.config import ProcessingConfig
from emwrap.base.manual_pick import (ManualPickPipeline, CONFIDENT_COLUMN, LABEL_COLUMN,
                                     NO_LABEL, centered_to_voxel, check_picks,
                                     format_picks, parse_labels, parse_picks,
                                     starting_picks, tomogram_geometry,
                                     voxel_to_centered)
from emwrap.base.mask_draw import tomogram_rows
from emwrap.base.subset_ts import OUTPUT_NODE_LABELS
from emwrap.base.wizards import Wizards, WizardError

# Tomograms of 40 x 40 x 20 voxels of 10 A (TS pixel 1 A, binning 10)
TOMOGRAMS_STAR = """
data_global

loop_
_rlnTomoName
_rlnTomoTiltSeriesPixelSize
_rlnTomoTomogramBinning
_rlnTomoSizeX
_rlnTomoSizeY
_rlnTomoSizeZ
_rlnTomoReconstructedTomogram
TS_01 1.0 10.0 400 400 200 Input/TS_01.mrc
TS_02 1.0 10.0 400 400 200 Input/TS_02.mrc
TS_03 1.0 10.0 400 400 200 Input/TS_03.mrc
"""
DIMS = [40, 40, 20]
OPTIMISATION_SET = """
data_optimisation_set

loop_
_rlnTomoParticlesFile
_rlnTomoTomogramsFile
Input/particles.star Input/tomograms.star
"""
# Centred A: TS_01 voxels (30, 10, 12) and, with the shift, (5, 20, 10);
# TS_03 voxel (20, 20, 10); TS_09 is not in the tomograms
PARTICLES_STAR = """
data_particles

loop_
_rlnTomoName
_rlnCenteredCoordinateXAngst
_rlnCenteredCoordinateYAngst
_rlnCenteredCoordinateZAngst
_rlnOriginXAngst
_rlnAngleRot
_rlnLCCmax
TS_01 100.0 -100.0 20.0 0.0 10.0 0.5
TS_01 -140.0 0.0 0.0 10.0 20.0 0.4
TS_03 0.0 0.0 0.0 0.0 30.0 0.3
TS_09 0.0 0.0 0.0 0.0 30.0 0.3
"""
MANUAL_PICK = 'emw-manual-pick'


def _mrc(path, data, angpix=10):
    with mrcfile.new(path, overwrite=True) as mrc:
        mrc.set_data(np.asarray(data))
        mrc.voxel_size = angpix


def _pick(x, y, z, label='', confident=True):
    return {'x': x, 'y': y, 'z': z, 'label': label, 'confident': confident}


class TestManualPick(unittest.TestCase):

    def test_picks_text(self):
        picks = [_pick(12.34, 5, 7.06, 'top'), _pick(1, 2, 3, '', False), _pick(4, 5, 6, 'side')]
        text = format_picks(picks)
        self.assertEqual(text, '12.3,5,7.1,top,1; 1,2,3,,0; 4,5,6,side,1')
        self.assertEqual(parse_picks(text),
                         [_pick(12.3, 5.0, 7.1, 'top'), _pick(1.0, 2.0, 3.0, '', False),
                          _pick(4.0, 5.0, 6.0, 'side')])
        self.assertEqual(format_picks(parse_picks(text)), text)
        # The label and confident can be left out
        self.assertEqual(parse_picks('1,2,3; 4,5,6,top'),
                         [_pick(1.0, 2.0, 3.0), _pick(4.0, 5.0, 6.0, 'top')])
        self.assertEqual(parse_picks(' 1, 2, 3, None, yes ;'), [_pick(1.0, 2.0, 3.0)])
        self.assertEqual(parse_picks(''), [])
        self.assertEqual(parse_picks(None), [])
        # From the wizard: a list
        self.assertEqual(parse_picks([{'x': 1, 'y': '2', 'z': 3.04, 'label': None}]),
                         [_pick(1.0, 2.0, 3.0)])
        for bad in ('1,2', '1,2,a', '1,2,3,top,maybe', '1,2,3,top,1,9', '1,2,nan',
                    '1,2,3,two words', [{'x': 1, 'y': 2}], ['1,2,3']):
            with self.assertRaises(ValueError, msg=str(bad)) as cm:
                parse_picks(bad)
            self.assertIsInstance(cm.exception.args[0], list)

    def test_labels(self):
        self.assertEqual(parse_labels('top, side ,unsure, top'), ['top', 'side', 'unsure'])
        self.assertEqual(parse_labels(''), [])
        self.assertEqual(parse_labels(None), [])
        self.assertEqual(parse_labels(['a', 'b']), ['a', 'b'])
        for bad in ('top; side', 'two words, top', NO_LABEL):
            with self.assertRaises(ValueError, msg=bad):
                parse_labels(bad)

    def test_voxels(self):
        size, angpix = tomogram_geometry(
            {'rlnTomoName': 'TS_01', 'rlnTomoTiltSeriesPixelSize': '1.0',
             'rlnTomoTomogramBinning': '10.0', 'rlnTomoSizeX': '400',
             'rlnTomoSizeY': '400', 'rlnTomoSizeZ': '200'})
        self.assertEqual((size, angpix), ([40.0, 40.0, 20.0], 10.0))
        self.assertEqual(voxel_to_centered([30, 10, 12], size, angpix), [100.0, -100.0, 20.0])
        self.assertEqual(centered_to_voxel([100.0, -100.0, 20.0], size, angpix),
                         [30.0, 10.0, 12.0])
        # Without sizes in the set: those of the file; without both, an error
        row = {'rlnTomoName': 'TS_01', 'rlnTomoTiltSeriesPixelSize': '2.0'}
        self.assertEqual(tomogram_geometry(row, DIMS), ([40.0, 40.0, 20.0], 2.0))
        with self.assertRaises(ValueError):
            tomogram_geometry(row)
        with self.assertRaises(ValueError):
            tomogram_geometry({'rlnTomoName': 'TS_01'}, DIMS)

    def test_voxels_real_case(self):
        # A Warp tomogram of 1024 voxels of 4.76 A (TS pixel 0.793 A, binning
        # 6.003, rlnTomoSizeX 6147): the position is that of the jobs and
        # the viewers (RelionStar.centeredAngstToPixel), which read the
        # voxel 37 back exactly. A picker that takes 4.76 A and 1024 voxels
        # (the file) writes -2261.0 A for it: 0.03 voxels apart
        row = {'rlnTomoName': 'T', 'rlnTomoTiltSeriesPixelSize': '0.793',
               'rlnTomoTomogramBinning': '6.003', 'rlnTomoSizeX': '6147',
               'rlnTomoSizeY': '6147', 'rlnTomoSizeZ': '3842'}
        size, angpix = tomogram_geometry(row)
        self.assertAlmostEqual(angpix, 4.760379, places=6)
        self.assertAlmostEqual(size[0], 1023.988, places=3)
        x = voxel_to_centered([37, 37, 37], size, angpix)[0]
        self.assertAlmostEqual(x, 37 * 0.793 * 6.003 - 6147 * 0.793 / 2, places=6)
        self.assertLess(abs(x - -2261.0), 0.2)
        self.assertLess(abs(x - -2261.0) / angpix, 0.05)

        class Row:
            pass
        r = Row()
        r.__dict__.update({k: float(v) for k, v in row.items() if k != 'rlnTomoName'})
        self.assertAlmostEqual(RelionStar.centeredAngstToPixel(x, r, 'rlnTomoSizeX'), 37.0,
                               places=6)
        self.assertAlmostEqual(centered_to_voxel([x, 0, 0], size, angpix)[0], 37.0, places=6)
        # The position a picker wrote for the voxel 37 is read 0.03 voxels off
        self.assertAlmostEqual(centered_to_voxel([-2261.0, 0, 0], size, angpix)[0], 37.0,
                               delta=0.05)

    def test_check_picks(self):
        picks = [_pick(0, 0, 0), _pick(-0.5, 39.9, 20.4, 'top'), _pick(40.5, 1, 1),
                 _pick(1, 1, -0.6, 'odd')]
        errors = check_picks('TS_01', picks, DIMS, ['top'])
        self.assertEqual(len(errors), 2)
        self.assertIn('2 picks outside', errors[0])
        self.assertIn('odd', errors[1])
        self.assertEqual(check_picks('TS_01', picks[:2], DIMS, ['top']), [])
        # Without the labels of the job, any label
        self.assertEqual(len(check_picks('TS_01', picks, DIMS)), 1)


class TestManualPickJob(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cwd = os.getcwd()
        os.chdir(self.tmp.name)
        self.project = FolderManager(self.tmp.name)
        for d in ('Input', 'Job', 'Job2', 'Job3'):
            os.makedirs(d)
        with open('Input/tomograms.star', 'w') as f:
            f.write(TOMOGRAMS_STAR)
        with open('Input/optimisation_set.star', 'w') as f:
            f.write(OPTIMISATION_SET)
        with open('Input/particles.star', 'w') as f:
            f.write(PARTICLES_STAR)
        for t in ('TS_01', 'TS_02', 'TS_03'):
            _mrc(f'Input/{t}.mrc', np.zeros(DIMS[::-1], np.float32))

    def tearDown(self):
        os.chdir(self.cwd)
        self.tmp.cleanup()

    def _run(self, picks, out='Job', **kwargs):
        args = {'input_tomograms': 'Input/tomograms.star', 'picks': json.dumps(picks),
                'labels': 'top, side, unsure', 'particle_diameter': '120'}
        args.update(kwargs)
        job = ManualPickPipeline(args, os.path.abspath(out))
        job.prerun()
        return list(StarFile.getTableFromFile('particles', f'{out}/particles.star'))

    def test_form(self):
        conf = ProcessingConfig.get_job_conf(MANUAL_PICK)
        self.assertEqual((conf['launcher'], conf['output']),
                         ('emwrap.base.manual_pick', 'ManualPick'))
        form = ProcessingConfig.get_job_form(MANUAL_PICK)
        self.assertEqual(form['wizards'][0]['adaptor'], 'emwrap.base.wizards.ManualPickAdaptor')
        formDef = {'sections': form['sections']}
        Wizards.tag_form(formDef, form)
        names = {}

        def _collect(ps):
            for p in ps:
                if p.get('name'):
                    names[p['name']] = p
                _collect(p.get('params', []))

        for s in formDef['sections']:
            _collect(s['params'])
        self.assertEqual(names['picks'].get('wizard'), 'manual_pick')
        for name in ('input_tomograms', 'particle_diameter', 'labels', 'reference_coordinates',
                     'output_labels', 'only_confident'):
            self.assertIn(name, names)
        self.assertEqual(parse_labels(names['labels']['default']), ['top', 'side', 'unsure'])

    def test_job(self):
        rows = [{'tomo': 'TS_03', 'picks': '20,20,10'},
                {'tomo': 'TS_01', 'picks': '30,10,12,top,1; 5.5,20,10,side,0; 1,2,3,top,0'}]
        pts = self._run(rows)
        # In the order of the tomograms of the set
        self.assertEqual([p.rlnTomoName for p in pts], ['TS_01'] * 3 + ['TS_03'])
        p = pts[0]
        self.assertEqual((p.rlnCenteredCoordinateXAngst, p.rlnCenteredCoordinateYAngst,
                          p.rlnCenteredCoordinateZAngst), (100.0, -100.0, 20.0))
        self.assertEqual((p.rlnAngleRot, p.rlnAngleTilt, p.rlnAnglePsi), (0.0, 0.0, 0.0))
        self.assertEqual([getattr(q, LABEL_COLUMN) for q in pts], ['top', 'side', 'top', NO_LABEL])
        self.assertEqual([int(getattr(q, CONFIDENT_COLUMN)) for q in pts], [1, 0, 0, 1])
        self.assertAlmostEqual(pts[1].rlnCenteredCoordinateXAngst, -145.0)
        self.assertTrue(RelionStar.isTomoParticles('Job/particles.star'))

        # The optimisation set, with project paths; the tomograms as they are
        opt = RelionStar.readTomoOptimisationSet('Job/optimisation_set.star')[0]
        self.assertEqual((opt.rlnTomoParticlesFile, opt.rlnTomoTomogramsFile),
                         ('Job/particles.star', 'Job/tomograms.star'))
        with open('Job/tomograms.star') as a, open('Input/tomograms.star') as b:
            self.assertEqual(a.read(), b.read())
        nodes = StarFile.getTableFromFile('pipeline_nodes', 'Job/RELION_OUTPUT_NODES.star')
        self.assertEqual([(n.rlnPipeLineNodeName, n.rlnPipeLineNodeTypeLabel) for n in nodes],
                         [('Job/optimisation_set.star', OUTPUT_NODE_LABELS['TomoCoordinates']),
                          ('Job/tomograms.star', OUTPUT_NODE_LABELS['Tomograms'])])
        with open('Job/info.json') as f:
            info = json.load(f)['summary']
        self.assertEqual((info['picks'], info['written'], info['left_out']), (4, 4, 0))
        self.assertEqual(info['per_tomogram'],
                         [{'tomo': 'TS_01', 'picks': 3, 'written': 3},
                          {'tomo': 'TS_03', 'picks': 1, 'written': 1}])
        self.assertEqual({c['label']: c['picks'] for c in info['per_label']},
                         {'top': 2, 'side': 1, NO_LABEL: 1})

        # The output is read back as the same picks (a new job goes on)
        picks, warnings = starting_picks('Job/optimisation_set.star',
                                         tomogram_rows('Job/tomograms.star')[0])
        self.assertEqual(warnings, [])
        self.assertEqual(picks['TS_01'], parse_picks(rows[1]['picks']))
        self.assertEqual(picks['TS_03'], [_pick(20.0, 20.0, 10.0)])

    def test_filter(self):
        rows = [{'tomo': 'TS_01', 'picks': '30,10,12,top,1; 5,20,10,side,0; 1,2,3,top,0; 4,4,4'}]
        self.assertEqual(len(self._run(rows, output_labels='top')), 2)
        self.assertEqual(len(self._run(rows, out='Job2', output_labels='top, side',
                                       only_confident='Yes')), 1)
        pts = self._run(rows, out='Job3', only_confident=True)
        self.assertEqual([getattr(p, LABEL_COLUMN) for p in pts], ['top', NO_LABEL])
        with open('Job3/info.json') as f:
            info = json.load(f)['summary']
        self.assertEqual((info['picks'], info['written'], info['left_out']), (4, 2, 2))
        self.assertEqual({c['label']: c['written'] for c in info['per_label']},
                         {'top': 1, 'side': 0, NO_LABEL: 1})
        # Nothing left to write
        with self.assertRaises(Exception) as cm:
            self._run(rows, out='Job2', output_labels='unsure')
        self.assertIn('None of the 4 picks', str(cm.exception))

    def test_job_errors(self):
        for bad in ([],
                    [{'tomo': 'TS_09', 'picks': '1,2,3'}],
                    [{'tomo': 'TS_01', 'picks': '1,2,3'}, {'tomo': 'TS_01', 'picks': '4,5,6'}],
                    [{'tomo': 'TS_01', 'picks': '1,2'}],
                    [{'tomo': 'TS_01', 'picks': '1,2,3; 41,2,3'}],
                    [{'tomo': 'TS_01', 'picks': '1,2,25'}]):
            with self.assertRaises(Exception, msg=str(bad)):
                self._run(bad)
        with self.assertRaises(Exception) as cm:
            self._run([{'tomo': 'TS_01', 'picks': '1,2,3; 41,2,3'},
                       {'tomo': 'TS_09', 'picks': '1,2,3'}])
        self.assertIn('TS_09', str(cm.exception))
        self.assertIn('41,2,3', str(cm.exception))
        self.assertFalse(os.path.exists('Job/particles.star'))

    def test_coordinates_input(self):
        # Coordinates as the input: picked on their tomograms; without
        # picks in the form, its particles are the picks (with the shifts)
        pts = self._run([], input_tomograms='Input/optimisation_set.star')
        self.assertEqual([p.rlnTomoName for p in pts], ['TS_01', 'TS_01', 'TS_03'])
        self.assertEqual([p.rlnCenteredCoordinateXAngst for p in pts], [100.0, -150.0, 0.0])
        self.assertEqual({getattr(p, LABEL_COLUMN) for p in pts}, {NO_LABEL})
        # With picks in the form: only those
        pts = self._run([{'tomo': 'TS_02', 'picks': '1,2,3'}], out='Job2',
                        input_tomograms='Input/optimisation_set.star')
        self.assertEqual([p.rlnTomoName for p in pts], ['TS_02'])

    def test_wizard(self):
        params = {'input_tomograms': 'Input/tomograms.star', 'particle_diameter': '120',
                  'labels': 'top, side', 'picks': json.dumps([
                      {'tomo': 'TS_01', 'picks': '30,10,12,top,1; 50,1,1; 2,2,2,odd,0'},
                      {'tomo': 'TS_09', 'picks': '1,2,3'}])}
        result = Wizards.open(self.project, MANUAL_PICK, 'manual_pick', params)
        self.assertEqual((result['ui'], result['label']), ('ManualPickWizard', 'Pick particles'))
        data = result['data']
        self.assertEqual([t['name'] for t in data['tomograms']], ['TS_01', 'TS_02', 'TS_03'])
        t = data['tomograms'][0]
        self.assertEqual((t['kind'], t['path'], t['mask'], t['dimensions'], t['angpix'],
                          t['coordinates']),
                         ('tomogram', 'Input/TS_01.mrc', None, DIMS, 10.0, None))
        self.assertEqual((data['diameter'], data['labels'], data['startedFrom']),
                         (120.0, ['top', 'side'], None))
        self.assertEqual(data['draftKey'], f"{self.tmp.name}|Input/tomograms.star")
        # The pick outside the box is left out, the unknown label removed
        self.assertEqual(result['inputs']['picks'],
                         {'TS_01': [_pick(30.0, 10.0, 12.0, 'top'), _pick(2.0, 2.0, 2.0, '', False)]})
        text = ' '.join(result['warnings'])
        for word in ('TS_09', 'outside', 'odd'):
            self.assertIn(word, text)

        # OK: the rows of the picked tomograms, in the order of the set
        outputs = {'picks': {'TS_03': [_pick(20, 20, 10)],
                             'TS_01': [_pick(30.04, 10, 12, 'top'), _pick(5, 20, 10, 'side', False)],
                             'TS_02': []}}
        applied = Wizards.apply(self.project, MANUAL_PICK, 'manual_pick', params, outputs)
        self.assertEqual(applied['params']['picks'],
                         [{'tomo': 'TS_01', 'picks': '30,10,12,top,1; 5,20,10,side,0'},
                          {'tomo': 'TS_03', 'picks': '20,20,10,,1'}])
        self.assertEqual(applied['warnings'], [])
        # The diameter of the form when the UI gives none
        self.assertEqual(applied['params']['particle_diameter'], 120.0)
        self.assertEqual(result['inputs']['diameter'], 120.0)
        # ... else the one set in the UI goes back to the form
        applied = Wizards.apply(self.project, MANUAL_PICK, 'manual_pick', params,
                                dict(outputs, diameter='187.456'))
        self.assertEqual(applied['params']['particle_diameter'], 187.46)
        self.assertEqual(len(applied['params']['picks']), 2)
        for bad in (0, -5, 'big'):
            with self.assertRaises(WizardError, msg=str(bad)):
                Wizards.apply(self.project, MANUAL_PICK, 'manual_pick', params,
                              dict(outputs, diameter=bad))
        # The rows run as the job
        self.assertEqual(len(self._run(applied['params']['picks'])), 3)

        # No picks: a warning, not an error
        applied = Wizards.apply(self.project, MANUAL_PICK, 'manual_pick', params, {'picks': {}})
        self.assertEqual(applied['params']['picks'], [])
        self.assertTrue(any('No particle' in w for w in applied['warnings']))

        for bad in ({'TS_01': [_pick(41, 1, 1)]},            # outside the box
                    {'TS_01': [_pick(1, 1, 1, 'unsure')]},    # not a label of the job
                    {'TS_09': [_pick(1, 1, 1)]},              # not a tomogram
                    {'TS_01': [{'x': 1, 'y': 'a', 'z': 3}]}):
            with self.assertRaises(WizardError, msg=str(bad)):
                Wizards.apply(self.project, MANUAL_PICK, 'manual_pick', params, {'picks': bad})

    def test_wizard_inputs(self):
        params = {'input_tomograms': 'Input/tomograms.star', 'particle_diameter': '120',
                  'picks': '[]'}
        # Without the labels param: the default ones; empty: none
        data = Wizards.open(self.project, MANUAL_PICK, 'manual_pick', params)['data']
        self.assertEqual(data['labels'], ['top', 'side', 'unsure'])
        data = Wizards.open(self.project, MANUAL_PICK, 'manual_pick',
                            dict(params, labels=''))['data']
        self.assertEqual(data['labels'], [])
        for bad in (dict(params, input_tomograms=''),
                    dict(params, input_tomograms='Input/none.star'),
                    dict(params, particle_diameter=''),
                    dict(params, particle_diameter='0'),
                    dict(params, labels='top; side'),
                    dict(params, reference_coordinates='Input/none.star'),
                    dict(params, reference_coordinates='Input/tomograms.star')):
            with self.assertRaises(WizardError, msg=str(bad)):
                Wizards.open(self.project, MANUAL_PICK, 'manual_pick', bad)
        # A reference set: given with each tomogram (the host shows it)
        data = Wizards.open(self.project, MANUAL_PICK, 'manual_pick',
                            dict(params, reference_coordinates='Input/optimisation_set.star'))['data']
        self.assertEqual({t['coordinates'] for t in data['tomograms']},
                         {'Input/optimisation_set.star'})
        self.assertIsNone(data['startedFrom'])

    def test_wizard_starting_picks(self):
        # Coordinates as the input and no picks: its particles are the
        # starting picks (not shown as a reference)
        params = {'input_tomograms': 'Input/optimisation_set.star', 'particle_diameter': 120,
                  'labels': 'top', 'picks': []}
        result = Wizards.open(self.project, MANUAL_PICK, 'manual_pick', params)
        data = result['data']
        self.assertEqual(data['startedFrom'], 'Input/optimisation_set.star')
        self.assertEqual({t['coordinates'] for t in data['tomograms']}, {None})
        self.assertEqual(result['inputs']['picks'],
                         {'TS_01': [_pick(30.0, 10.0, 12.0), _pick(5.0, 20.0, 10.0)],
                          'TS_03': [_pick(20.0, 20.0, 10.0)]})
        self.assertTrue(any('TS_09' in w for w in result['warnings']))
        # With picks in the form: those, not the particles of the set
        params['picks'] = [{'tomo': 'TS_02', 'picks': '1,2,3,top'}]
        result = Wizards.open(self.project, MANUAL_PICK, 'manual_pick', params)
        self.assertIsNone(result['data']['startedFrom'])
        self.assertEqual(result['inputs']['picks'], {'TS_02': [_pick(1.0, 2.0, 3.0, 'top')]})


if __name__ == '__main__':
    unittest.main()
