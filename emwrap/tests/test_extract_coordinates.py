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

""" emw-extract-coordinates (emwrap.base.extract_coordinates) on made-up
picking jobs of PyTom and pyTME, with a launcher that stands for their
extraction programs: it checks what the program is given (the job file and
maps of PyTom, the pickle of pyTME and the template it points to) and
writes as many particles as false positives were asked.

    python -m unittest emwrap.tests.test_extract_coordinates
"""

import argparse
import json
import os
import pickle
import stat
import sys
import tempfile
import unittest

import mrcfile
import numpy as np

from emtools.metadata import StarFile, Table, RelionStar

from emwrap.base import score_maps as sm
from emwrap.base.extract_coordinates import ExtractCoordinatesPipeline, NO_GPU_ERROR
from emwrap.pytme.pytme import PyTME

SHAPE = (8, 16, 16)
NAMES = ('TS_01', 'TS_02')
GLOBAL_COLUMNS = ['rlnTomoName', 'rlnTomoTiltSeriesStarFile', 'rlnVoltage',
                  'rlnSphericalAberration', 'rlnAmplitudeContrast',
                  'rlnTomoTiltSeriesPixelSize', 'rlnTomoTomogramBinning',
                  'rlnTomoReconstructedTomogram', 'emwTomoMask', 'rlnParticleNumber']

# Stands for pytom_extract_candidates.py and (pytme) postprocess
LAUNCHER = r'''#!%(python)s
import json, os, pickle, sys

args = sys.argv[1:]
root = %(root)r
with open(os.path.join(root, 'calls.log'), 'a') as f:
    f.write(json.dumps(args) + '\n')


def value(flag, default=None):
    return args[args.index(flag) + 1] if flag in args else default


def rows(n, score):
    return ''.join(f'{10.0 * i} 20.0 30.0 1.0 2.0 3.0 {0.9 - 0.01 * i} tomo.mrc\n'
                   for i in range(n))


def star(path, n, score='rlnLCCmax'):
    cols = ['rlnCenteredCoordinateXAngst', 'rlnCenteredCoordinateYAngst',
            'rlnCenteredCoordinateZAngst', 'rlnAngleRot', 'rlnAngleTilt',
            'rlnAnglePsi', score, 'rlnTomoName']
    with open(path, 'w') as f:
        f.write('\ndata_particles\n\nloop_\n' + ''.join(f'_{c}\n' for c in cols)
                + rows(n, score))


if args[:2] == ['sh', '-c']:
    sys.exit(0 if %(cli)r and print('/bin/pytme') is None else 1)
if os.environ.get('FAKE_NO_GPU'):
    print('cupy_backends.cuda.api.runtime.CUDARuntimeError: cudaErrorNoDevice: '
          'no CUDA-capable device is detected')
    sys.exit(1)
if args[0] == 'pytom_extract_candidates.py':
    with open(value('-j')) as f:
        info = json.load(f)
    tomoId = os.path.splitext(os.path.basename(info['tomogram']))[0]
    out = info['output_dir']
    for path in [info['tomogram'], info['template'], info['mask'],
                 os.path.join(out, tomoId + '_scores.mrc'),
                 os.path.join(out, tomoId + '_angles.mrc')]:
        assert os.path.exists(path), path
    assert info['tomogram_mask'] is None
    mask = value('--tomogram-mask')
    assert (mask is None) != ('--ignore_tomogram_mask' not in args)
    assert mask is None or os.path.exists(mask), mask
    n = 1 if '-c' in args or '--cut-off' in args else int(float(value('--number-of-false-positives')))
    star(os.path.join(out, tomoId + '_particles.star'), min(n, int(value('-n'))))
else:
    assert args[:2] == ['pytme', 'postprocess'] if %(cli)r else args[0] == 'postprocess', args
    objects = []
    with open(value('--input-file'), 'rb') as f:
        while True:
            try:
                objects.append(pickle.load(f))
            except EOFError:
                break
    cli = objects[-1][-1]
    assert os.path.exists(cli.template), cli.template
    mask = value('--target-mask')
    assert mask is None or os.path.exists(mask), mask
    n = int(float(value('--n-false-positives', 1)))
    fmt = value('--output-format')
    prefix = value('--output-prefix')
    if fmt == 'orientations':
        open(prefix + '.tsv', 'w').close()
    else:
        star(prefix + '.star', min(n, int(value('--num-peaks'))), 'pytmeScore')
'''


def _mrc(path, shape=SHAPE):
    with mrcfile.new(path, overwrite=True) as mrc:
        mrc.set_data(np.zeros(shape, np.float32))


class TestExtractCoordinates(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = os.path.realpath(self.tmp.name)
        self.cwd = os.getcwd()
        os.chdir(self.root)
        # The volumes of these small maps are found as the large ones
        self.large = sm._PickleScanner.LARGE
        sm._PickleScanner.LARGE = 1 << 10
        os.makedirs('Tomograms')
        _mrc('template.mrc', (4, 4, 4))
        _mrc('template_mask.mrc', (4, 4, 4))
        _mrc('Tomograms/mask.mrc')
        for name in NAMES:
            _mrc(f'Tomograms/{name}.mrc')
            t = Table(['rlnTomoNominalStageTiltAngle', 'rlnMicrographPreExposure'])
            for angle, dose in [(-3, 3), (0, 0), (3, 6)]:
                t.addRowValues(angle, dose)
            with StarFile(f'Tomograms/{name}.star', 'w') as sf:
                sf.writeTable(name, t)
        self.launchers = {cli: self._launcher(cli) for cli in (False, True)}
        PyTME._pytmeCli.clear()

    def tearDown(self):
        os.chdir(self.cwd)
        sm._PickleScanner.LARGE = self.large
        os.environ.pop('FAKE_NO_GPU', None)
        self.tmp.cleanup()

    def _launcher(self, cli):
        path = os.path.join(self.root, f'launcher_{int(cli)}.py')
        with open(path, 'w') as f:
            f.write(LAUNCHER % {'python': sys.executable, 'root': self.root, 'cli': cli})
        os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)
        return path

    def _job(self, jobDir, jobType, params, names=NAMES, masks=None):
        os.makedirs(os.path.join(jobDir, 'Coordinates'))
        RelionStar.write_jobstar(jobType, params, os.path.join(jobDir, 'job.star'))
        t = Table(GLOBAL_COLUMNS)
        for name in names:
            t.addRowValues(name, f'Tomograms/{name}.star', 300, 2.7, 0.1, 2.5, 4,
                           f'Tomograms/{name}.mrc',
                           (masks or {'TS_01': 'Tomograms/mask.mrc'}).get(name, 'None'), 5)
        with StarFile(os.path.join(jobDir, 'tomograms.star'), 'w') as sf:
            sf.writeTable('global', t)
        open(os.path.join(jobDir, 'optimisation_set.star'), 'w').close()

    def _pytom(self, **params):
        self._job('PyTom/job001', 'emw-pytom', {
            'pytom_extract.particle-diameter': 60, 'pytom_extract.n': 500,
            'pytom_extract.number-of-false-positives': 1,
            'launcher': self.launchers[False], **params})
        for name in NAMES:
            prefix = f'PyTom/job001/Coordinates/{name}'
            _mrc(f'{prefix}_scores.mrc')
            _mrc(f'{prefix}_angles.mrc')
            with open(f'{prefix}_job.json', 'w') as f:
                # As the picking job left it: paths of its batch folder
                json.dump({'tomogram': f'Tomograms/{name}.mrc', 'template': 'template.mrc',
                           'mask': 'template_mask.mrc', 'tomogram_mask': '/gone/mask.mrc',
                           'output_dir': '/gone/output', 'voxel_size': 10.0,
                           'job_stats': {'search_space': 1e6, 'std': 0.05}}, f)

    def _pytme(self, template, cli=False, **params):
        self._job('PyTME/job002', 'emw-pytme', {
            'pytme_postprocess.particle-diameter': 60, 'pytme_postprocess.num-peaks': 500,
            'pytme_postprocess.n-false-positives': 3,
            'pytme_postprocess.min-boundary-distance': 20,
            'pytme.template': 'template.mrc', 'pytme.template-mask': 'template_mask.mrc',
            'launcher': self.launchers[cli], **params})
        for name in NAMES:
            objects = [
                np.zeros(SHAPE[::-1], np.float32), (0, 0, 0), np.zeros(SHAPE[::-1], np.int32),
                {0: np.eye(3)}, np.asarray([0.0025], np.float32),
                ((0, 0, 0), None, (10.0,) * 3,
                 argparse.Namespace(template=template, template_mask=None, target='t.mrc'))]
            with open(f'PyTME/job002/Coordinates/{name}_match.pickle', 'wb') as f:
                for obj in objects:
                    pickle.dump(obj, f, protocol=4)

    def _run(self, coordinates, output='ExtractCoordinates/job010', **params):
        os.makedirs(output)
        job = ExtractCoordinatesPipeline({'input_coordinates': coordinates, 'cpus': '2',
                                          **params}, output)
        job.run()
        return job

    def _calls(self):
        with open('calls.log') as f:
            calls = [json.loads(line) for line in f]
        os.remove('calls.log')
        return [c for c in calls if c[:2] != ['sh', '-c']]

    @staticmethod
    def _particles(output):
        counts = {}
        for row in StarFile.getTableFromFile('particles', f'{output}/particles.star'):
            counts[row.rlnTomoName] = counts.get(row.rlnTomoName, 0) + 1
        return counts

    def test_pytom(self):
        self._pytom()
        job = self._run('PyTom/job001/optimisation_set.star', false_positives='7',
                        **{'pytom.tophat_filter': 'Yes'})
        self.assertEqual((job.PROGRAM, job.launcher), ('PYTOM', self.launchers[False]))
        self.assertEqual(self._particles('ExtractCoordinates/job010'), {'TS_01': 7, 'TS_02': 7})
        calls = self._calls()
        # Default, tophat and relion5 for each tomogram, with the cut-off
        self.assertEqual(len(calls), 6)
        for call in calls:
            self.assertEqual(call[call.index('--number-of-false-positives') + 1], '7.0')
            self.assertEqual(call[call.index('--particle-diameter') + 1], '60.0')
            self.assertEqual(call[call.index('-n') + 1], '500')
            self.assertIn('--ignore_tomogram_mask', call)
            self.assertNotIn('--cut-off', call)
        self.assertEqual(sum('--tophat-filter' in c for c in calls), 2)
        self.assertEqual(sum('--relion5-comp' in c for c in calls), 2)
        self.assertTrue(os.path.exists(
            'ExtractCoordinates/job010/Coordinates/TS_01_particles_tophat.star'))
        for name in ('optimisation_set.star', 'tomograms.star'):
            self.assertTrue(os.path.exists(f'ExtractCoordinates/job010/{name}'))

    def test_pytom_subset(self):
        # The coordinates of a subset of the picking job: its tomograms
        # only, from the score maps of the picking job
        self._pytom()
        self._job('Subset/job005', 'emw-subset-particles', {
            'input_set': 'PyTom/job001/optimisation_set.star'}, names=NAMES[1:])
        job = self._run('Subset/job005/optimisation_set.star', false_positives='4')
        self.assertEqual(job.picking.jobDir, 'PyTom/job001')
        self.assertEqual(self._particles('ExtractCoordinates/job010'), {NAMES[1]: 4})
        calls = self._calls()
        self.assertEqual(len(calls), 2)
        for call in calls:
            self.assertIn(f'{NAMES[1]}_job.json', ' '.join(call))

    def test_pytom_score_and_mask(self):
        # The picking job searched inside the masks: so does the extraction
        self._pytom(apply_mask='Yes')
        self._run('PyTom/job001/optimisation_set.star', min_score='0.3', max_particles='40',
                  particle_diameter='90')
        calls = self._calls()
        self.assertEqual(len(calls), 4)
        for call in calls:
            self.assertEqual(call[call.index('--cut-off') + 1], '0.3')
            self.assertNotIn('--number-of-false-positives', call)
            self.assertEqual(call[call.index('-n') + 1], '40')
            self.assertEqual(call[call.index('--particle-diameter') + 1], '90.0')
        # TS_01 has a mask, TS_02 has none
        self.assertEqual(sum('--tomogram-mask' in c for c in calls), 2)
        self.assertEqual(sum('--ignore_tomogram_mask' in c for c in calls), 2)

    def test_subset_with_other_masks(self):
        # A subset made with other masks (emw-apply-mask) has those in its
        # tomograms: the extraction is inside the masks the picking job
        # searched in (those of its score maps, and of the wizard counts)
        self._pytom(apply_mask='Yes')
        _mrc('Tomograms/other.mrc', (4, 4, 4))  # not on the tomogram grid
        self._job('Subset/job005', 'emw-apply-mask', {
            'input_set': 'PyTom/job001/optimisation_set.star'},
            masks={'TS_02': 'Tomograms/other.mrc'})
        job = self._run('Subset/job005/optimisation_set.star', false_positives='4')
        self.assertEqual(job.info.get('failed') or {}, {})
        calls = self._calls()
        for call in calls:
            masked = 'TS_01_job.json' in ' '.join(call)
            self.assertEqual('--tomogram-mask' in call, masked)
            self.assertEqual('--ignore_tomogram_mask' in call, not masked)
            if masked:
                self.assertTrue(call[call.index('--tomogram-mask') + 1].endswith('mask.mrc'))
                self.assertNotIn('other.mrc', ' '.join(call))
        self.assertEqual(len(calls), 4)

    def test_pytom_without_masks(self):
        # The picking job searched the whole tomograms: the masks of its
        # tomograms are not used (they filter a set in emw-apply-mask)
        self._pytom()
        self._run('PyTom/job001/optimisation_set.star', false_positives='2')
        self.assertTrue(all('--ignore_tomogram_mask' in c for c in self._calls()))

    def test_pytom_cutoff_of_the_particles(self):
        # Without a cut-off: the one the picking job ran with. Its params
        # say 1 false positive, its particles go down to the cut-off of 100
        # (e.g. set by its launcher): they are extracted with 100
        self._pytom()
        low = sm.cutoff_from_false_positives(100, 1e6, 0.05) + 1e-6
        t = Table(['rlnTomoName', 'rlnLCCmax'])
        for name in NAMES:
            for score in (0.6, 0.4, low):
                t.addRowValues(name, f'{score:.7f}')
        with StarFile('PyTom/job001/particles.star', 'w') as sf:
            sf.writeTable('particles', t)
        job = self._run('PyTom/job001/optimisation_set.star')
        self.assertTrue(job.cutoffFromParticles)
        for call in self._calls():
            self.assertEqual(call[call.index('--number-of-false-positives') + 1], '100.0')
        # A cut-off given is the one used
        job = self._run('PyTom/job001/optimisation_set.star', 'ExtractCoordinates/job011',
                        false_positives='2')
        self.assertFalse(job.cutoffFromParticles)
        for call in self._calls():
            self.assertEqual(call[call.index('--number-of-false-positives') + 1], '2.0')

    def test_pytom_without_gpu(self):
        self._pytom()
        os.environ['FAKE_NO_GPU'] = '1'
        job = self._run('PyTom/job001/optimisation_set.star', false_positives='7')
        self.assertEqual(sorted(job.info['failed']), list(NAMES))
        self.assertIn(NO_GPU_ERROR, job.info['failed']['TS_01'])
        # No tomogram extracted: the job fails
        self.assertTrue(os.path.exists('ExtractCoordinates/job010/RELION_JOB_EXIT_FAILURE'))

    def test_pytme_rewrites_the_pickle(self):
        # The template of the matching is gone (the tmp folder of its job):
        # the program gets a copy pointing to the template of the job params
        self._pytme('/gone/tmp/template.mrc')
        job = self._run('PyTME/job002/optimisation_set.star', false_positives='6',
                        **{'pytme.min_distance': '40'})
        self.assertEqual(job.PROGRAM, 'PYTME')
        self.assertEqual(self._particles('ExtractCoordinates/job010'), {'TS_01': 6, 'TS_02': 6})
        calls = self._calls()
        self.assertEqual(len(calls), 6)  # relion5, relion4 and orientations
        for call in calls:
            self.assertEqual(call[0], 'postprocess')
            self.assertEqual(call[call.index('--n-false-positives') + 1], '6.0')
            self.assertEqual(call[call.index('--min-distance') + 1], '4')
            self.assertEqual(call[call.index('--min-boundary-distance') + 1], '2')
            self.assertEqual(call[call.index('--num-peaks') + 1], '500')
            self.assertNotIn('--min-score', call)
            self.assertNotIn('--target-mask', call)
        # The score of pyTME is the score of the particles
        rows = StarFile.getTableFromFile('particles', 'ExtractCoordinates/job010/particles.star')
        self.assertAlmostEqual(float(rows[0].rlnLCCmax), 0.9)

    def test_pytme_cli_and_job_cutoff(self):
        # The template is still there: the pickle is used as it is; without
        # a cut-off, the one of the picking job
        self._pytme(os.path.join(self.root, 'template.mrc'), cli=True, apply_mask='Yes')
        self._run('PyTME/job002/optimisation_set.star')
        self.assertEqual(self._particles('ExtractCoordinates/job010'), {'TS_01': 3, 'TS_02': 3})
        calls = self._calls()
        self.assertTrue(all(c[:2] == ['pytme', 'postprocess'] for c in calls))
        self.assertEqual(sum('--target-mask' in c for c in calls), 3)
        # Extracted again from the extraction (a job of the project, with
        # its job.star): the score maps of the picking job
        RelionStar.write_jobstar('emw-extract-coordinates', {
            'input_coordinates': 'PyTME/job002/optimisation_set.star'},
            'ExtractCoordinates/job010/job.star')
        self._run('ExtractCoordinates/job010/optimisation_set.star', 'ExtractCoordinates/job011',
                  min_score='0.2')
        calls = self._calls()
        for call in calls:
            self.assertEqual(call[call.index('--min-score') + 1], '0.2')
            self.assertNotIn('--n-false-positives', call)

    def test_errors(self):
        self._job('Other/job005', 'emw-subset-particles', {})
        with self.assertRaisesRegex(Exception, 'template matching'):
            self._run('Other/job005/optimisation_set.star')
        self._pytom()
        with self.assertRaisesRegex(Exception, 'false positives'):
            self._run('PyTom/job001/optimisation_set.star', 'ExtractCoordinates/job012',
                      false_positives='-2')


if __name__ == '__main__':
    unittest.main()
