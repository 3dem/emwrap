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
emw-maskseg: sessions, splits, trainers, the flow of the job (training masks
drawn or accepted, training, prediction of the others; with nnU-Net and the
worker replaced by fakes) and the volume work of worker.py (grid,
resampling, prepare / postprocess).

    python -m unittest emwrap.tests.test_maskseg

The worker tests need scipy and SimpleITK (the MASKSEG environment), they
are skipped without them. worker.py is loaded from its file, so they also
run in that environment without emtools:

    maskseg.sh python emwrap/tests/test_maskseg.py
"""

import os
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
        from emwrap.maskseg.maskseg import MaskSegJob as P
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


def _mrc(path, data, angpix=10.0):
    import mrcfile
    with mrcfile.new(path, overwrite=True) as mrc:
        mrc.set_data(np.asarray(data))
        mrc.voxel_size = angpix


# 8 tomograms of 40 x 40 x 20 voxels, of two sessions; S1_Position_1 to 3
# have an input mask
def _run(job):
    """ The job as ProcessingPipeline.run runs it: prerun, the pipeline of
    the folds (its threads) and postrun. """
    from emtools.jobs import Pipeline
    job.prerun()
    Pipeline.run(job)
    job.postrun()


MASKSEG_DIMS = [40, 40, 20]
MASKSEG_NAMES = [f'S{1 + i // 4}_Position_{i + 1}' for i in range(8)]


@unittest.skipUnless(HAS_EMWRAP, 'emwrap (emtools) not available')
class TestMaskSegJob(unittest.TestCase):
    """ The flow of emw-maskseg, with the tools (nnU-Net, worker.py) faked. """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cwd = os.getcwd()
        os.chdir(self.tmp.name)
        os.makedirs('Input')
        lines = ['', 'data_global', '', 'loop_'] + [f'_{c}' for c in (
            'rlnTomoName', 'rlnTomoTiltSeriesPixelSize', 'rlnTomoTomogramBinning',
            'rlnTomoSizeX', 'rlnTomoSizeY', 'rlnTomoSizeZ', 'rlnTomoReconstructedTomogram',
            'emwTomoMask')]
        base = np.zeros(MASKSEG_DIMS[::-1], np.int8)
        base[:, :, :20] = 1
        for i, n in enumerate(MASKSEG_NAMES):
            _mrc(f'Input/{n}.mrc', np.zeros(MASKSEG_DIMS[::-1], np.float32))
            mask = 'None'
            if i < 3:
                mask = f'Input/{n}_mask.mrc'
                _mrc(mask, base)
            lines.append(f'{n} 1.0 10.0 400 400 200 Input/{n}.mrc {mask}')
        with open('Input/tomograms.star', 'w') as f:
            f.write('\n'.join(lines) + '\n')

    def tearDown(self):
        os.chdir(self.cwd)
        self.tmp.cleanup()

    def _job(self, out='Job', **kwargs):
        from emwrap.maskseg.maskseg import MaskSegJob
        args = {'input_tomograms': 'Input/tomograms.star', 'launcher_maskseg': '/usr/bin/env',
                'cpus': 1,
                'train.folds': '1', 'train.val_fraction': 40}
        args.update(kwargs)
        os.makedirs(out, exist_ok=True)
        job = MaskSegJob(args, os.path.abspath(out))
        calls = []

        def runTool(label, toolArgs, env=None):
            calls.append(label)
            if label == 'plan_and_preprocess':
                os.makedirs(os.path.join(job.nnunetDirs['nnUNet_preprocessed'],
                                         'Dataset501_TomoMask'))
            elif label.startswith('train_fold'):
                os.makedirs(job._resultsDir(), exist_ok=True)

        def runWorker(label, command, tasks):
            calls.append(label)
            if command == 'prepare':
                return [{'case': t['case'], 'fraction': 0.3,
                         'tomo_dims_zyx': MASKSEG_DIMS[::-1]} for t in tasks]
            if command == 'evaluate':
                return [{'case': t['case'], 'tomo': t['tomo'], 'dice': 0.9,
                         'boundary_A': 100.0} for t in tasks]
            for t in tasks:  # postprocess: the predicted masks
                _mrc(t['mask'], np.ones(MASKSEG_DIMS[::-1], np.int8))
            return [{'tomo': t['tomo'], 'fraction': 0.3, 'uncertain_ratio': 0.1,
                     'disagreement': None} for t in tasks]

        job.runTool, job.runWorker = runTool, runWorker
        return job, calls

    @staticmethod
    def _masks(out='Job'):
        from emtools.metadata import StarFile
        t = StarFile.getTableFromFile('global', f'{out}/tomograms.star')
        return {r.rlnTomoName: r.emwTomoMask for r in t}

    def _drawings(self):
        """ 3 drawn, 2 accepted (their input masks) and one set to no mask. """
        import json
        N = MASKSEG_NAMES
        square = 'z10: 10,10 30,10 30,30 10,30'
        return json.dumps(
            [{'tomo': N[0], 'mode': 'accept', 'borders': '', 'contours': ''},
             {'tomo': N[1], 'mode': 'accept', 'borders': '', 'contours': ''},
             {'tomo': N[3], 'mode': 'draw', 'borders': '', 'contours': square},
             {'tomo': N[4], 'mode': 'draw', 'borders': '', 'contours': square},
             {'tomo': N[5], 'mode': 'draw', 'borders': '', 'contours': square},
             {'tomo': N[6], 'mode': 'none', 'borders': '', 'contours': ''}])

    def test_train_infer(self):
        import json
        N = MASKSEG_NAMES
        job, calls = self._job(mode='0', drawings=self._drawings())
        _run(job)
        masks = self._masks()
        # The accepted input masks as they are, the drawn ones, the one set
        # to no mask, and the others predicted: N[2] (its input mask was not
        # accepted, replaced) and N[7]
        self.assertEqual(masks[N[0]], f'Input/{N[0]}_mask.mrc')
        self.assertFalse(os.path.exists(f'Job/masks/{N[0]}.mrc'))
        for n in N[3:6]:
            self.assertEqual(masks[n], f'Job/masks/{n}.mrc')
        self.assertEqual(masks[N[6]], 'None')
        for n in (N[2], N[7]):
            self.assertEqual(masks[n], f'Job/masks/{n}.mrc')
        with open('Job/infer_cases.json') as f:
            self.assertEqual([c['tomo'] for c in json.load(f)], [N[2], N[7]])
        # Trained only on the 5 drawn / accepted ones
        with open('Job/model.json') as f:
            self.assertEqual(json.load(f)['trained_on'], [N[0], N[1], N[3], N[4], N[5]])
        # Before the GPUs, then each fold trained and predicted with on a GPU
        # (evaluated in the output thread), then the masks
        self.assertEqual(calls, ['prepare', 'plan_and_preprocess', 'prepare_infer',
                                 'train_fold0', 'predict_fold0', 'evaluate_fold0',
                                 'postprocess'])
        self.assertTrue(os.path.exists('Job/confidence.json'))
        nodes = open('Job/RELION_OUTPUT_NODES.star').read()
        self.assertIn('Job/model.json', nodes)
        self.assertIn('Job/tomograms.star', nodes)

    def test_folds_on_gpus(self):
        # 2 folds (by session) on 2 GPUs: each fold trained, predicted with
        # and evaluated once, and the predictions of both folds averaged
        import json
        job, calls = self._job(mode='0', drawings=self._drawings(), gpus='2',
                               **{'train.folds': '2'})
        _run(job)
        for step in ('train_fold', 'predict_fold', 'evaluate_fold'):
            self.assertEqual(sorted(c for c in calls if c.startswith(step)),
                             [f'{step}0', f'{step}1'])
        for fold in (0, 1):  # Its prediction, after its training
            self.assertLess(calls.index(f'train_fold{fold}'),
                            calls.index(f'predict_fold{fold}'))
        self.assertEqual(calls[-1], 'postprocess')
        with open('Job/model.json') as f:
            model = json.load(f)
        self.assertEqual(model['folds'], [0, 1])
        self.assertNotIn('results_abs', model)
        with open('Job/report.json') as f:
            self.assertEqual(json.load(f)['summary']['folds'], 2)
        # A fold that fails makes the job fail (no outputs)
        job, calls = self._job(out='Job2', mode='0', drawings=self._drawings(), gpus='2',
                               **{'train.folds': '2'})
        tool = job.runTool

        def _fails(label, args, env=None):
            if label == 'train_fold1':
                raise Exception('nnU-Net failed')
            return tool(label, args, env)
        job.runTool = _fails
        with self.assertRaisesRegex(Exception, 'nnU-Net failed'):
            _run(job)
        self.assertFalse(os.path.exists('Job2/model.json'))

    def test_train_only(self):
        N = MASKSEG_NAMES
        job, calls = self._job(mode='1', drawings=self._drawings())
        _run(job)
        masks = self._masks()
        # The others keep their input mask (N[2]) or have none (N[7])
        self.assertEqual(masks[N[2]], f'Input/{N[2]}_mask.mrc')
        self.assertEqual(masks[N[7]], 'None')
        self.assertEqual(masks[N[3]], f'Job/masks/{N[3]}.mrc')
        self.assertNotIn('postprocess', calls)
        # Not enough training tomograms; no drawings
        import json
        few = json.dumps(json.loads(self._drawings())[:3])
        with self.assertRaisesRegex(Exception, 'at least 5'):
            _run(self._job(out='Job2', mode='1', drawings=few)[0])
        with self.assertRaisesRegex(Exception, 'drawn or accepted'):
            _run(self._job(out='Job3', mode='1', drawings='[]')[0])

    def test_input_masks(self):
        # 'Draw the training masks?' No: trained on the masks of the input
        # tomograms, e.g. the output of a job that drew them
        N = MASKSEG_NAMES
        with self.assertRaisesRegex(Exception, 'at least 5'):  # Only 3 input masks
            _run(self._job(mode='1', draw_masks='No')[0])
        _run(self._job(mode='1', drawings=self._drawings())[0])  # 6 masks
        import json
        job, calls = self._job(out='Job2', mode='0', draw_masks='No',
                               input_tomograms='Job/tomograms.star',
                               drawings=self._drawings())  # Ignored
        _run(job)
        with open('Job2/model.json') as f:
            self.assertEqual(json.load(f)['trained_on'], N[:6])
        self.assertNotIn('drawn.json', os.listdir('Job2'))
        masks = self._masks('Job2')
        # The training masks as they were, the others (without a mask) predicted
        self.assertEqual(masks[N[3]], f'Job/masks/{N[3]}.mrc')
        for n in N[6:]:
            self.assertEqual(masks[n], f'Job2/masks/{n}.mrc')
        with self.assertRaisesRegex(Exception, 'have no masks'):
            _run(self._job(out='Job3', mode='1', draw_masks='No',
                           input_tomograms=self._noMasksStar())[0])

    def _noMasksStar(self):
        with open('Input/tomograms.star') as f:
            text = f.read()
        for n in MASKSEG_NAMES[:3]:
            text = text.replace(f'Input/{n}_mask.mrc', 'None')
        with open('Input/no_masks.star', 'w') as f:
            f.write(text)
        return 'Input/no_masks.star'

    def test_infer_only(self):
        N = MASKSEG_NAMES
        _run(self._job(mode='1', drawings=self._drawings())[0])
        with self.assertRaisesRegex(Exception, 'select the model'):
            self._job(out='Job2', mode='2')
        # Only the tomograms without a mask (the default), then all
        job, calls = self._job(out='Job2', mode='2', **{'infer.model': 'Job/model.json'})
        _run(job)
        masks = self._masks('Job2')
        self.assertEqual(masks[N[0]], f'Input/{N[0]}_mask.mrc')
        self.assertEqual(masks[N[7]], f'Job2/masks/{N[7]}.mrc')
        self.assertEqual(calls, ['prepare_infer', 'predict_fold0', 'postprocess'])
        self.assertFalse(os.path.exists('Job2/model.json'))
        job, _ = self._job(out='Job3', mode='2', **{'infer.model': 'Job',
                                                     'infer.only_missing': 'No'})
        _run(job)
        self.assertEqual(self._masks('Job3')[N[0]], f'Job3/masks/{N[0]}.mrc')

    def test_run_tool(self):
        # The commands really run with the launcher (batch_execute): here
        # /usr/bin/env, so the 'env VAR=value' arguments of nnunetEnv work
        from emtools.jobs import Args
        from emwrap.maskseg.maskseg import MaskSegJob
        os.makedirs('Job', exist_ok=True)
        job = MaskSegJob({'input_tomograms': 'Input/tomograms.star', 'mode': '2', 'cpus': 3,
                          'infer.model': 'x', 'launcher_maskseg': '/usr/bin/env'},
                         os.path.abspath('Job'))
        self.assertEqual(job._get_launcher(), '/usr/bin/env')
        env = job.nnunetEnv(gpu=0)
        self.assertEqual(list(env)[0], 'env')
        self.assertIn('nnUNet_n_proc_DA=3', env)
        self.assertIn(f"nnUNet_raw={os.path.abspath('Job/nnUNet_raw')}", env)
        test = 'test "$nnUNet_n_proc_DA" = 3 -a -n "$CUDA_VISIBLE_DEVICES" && echo ran in $PWD'
        log = job.runTool('check_env', Args({'sh': '', '-c': test}), env=env)
        self.assertTrue(log.endswith('Job/logs/check_env.log'))
        with open(log) as f:
            self.assertIn(f'ran in {os.getcwd()}', f.read())  # The project folder
        with self.assertRaisesRegex(Exception, 'exit code'):
            job.runTool('fails', Args({'false': ''}))
        self.assertIn('check_env', job.info['batches'])
        # The worker command: python worker.py <command> TASKS -o OUT -j N
        seen = []
        job.runTool = lambda label, args, env=None: (
            seen.append(args.toList()), open(args['-o'], 'w').write('[1]'))
        self.assertEqual(job.runWorker('prepare', 'prepare', [{'case': 'c'}]), [1])
        cmd = seen[0]
        self.assertEqual((cmd[0], os.path.basename(cmd[1]), cmd[2]), ('python', 'worker.py', 'prepare'))
        self.assertEqual(cmd[3:], [os.path.abspath('Job/prepare.json'), '-o',
                                   os.path.abspath('Job/prepare_results.json'), '-j', '3'])

    def test_wizard(self):
        from emtools.utils import FolderManager
        from emwrap.base.wizards import Wizards, WizardError
        project = FolderManager(self.tmp.name)
        N = MASKSEG_NAMES
        params = {'input_tomograms': 'Input/tomograms.star', 'mode': '0', 'drawings': '[]'}
        result = Wizards.open(project, 'emw-maskseg', 'mask_draw', params)
        self.assertEqual(result['ui'], 'MaskDrawWizard')
        self.assertTrue(result['data']['training'])
        # An accepted mask is a row; too few for training: a warning
        applied = Wizards.apply(project, 'emw-maskseg', 'mask_draw', params,
                                {'drawings': {N[0]: {'mode': 'accept'}, N[1]: {'mode': 'keep'}}})
        self.assertEqual([(r['tomo'], r['mode']) for r in applied['params']['drawings']],
                         [(N[0], 'accept')])
        self.assertTrue(any('at least 5' in w for w in applied['warnings']))
        with self.assertRaises(WizardError):  # No input mask to accept
            Wizards.apply(project, 'emw-maskseg', 'mask_draw', params,
                          {'drawings': {N[7]: {'mode': 'accept'}}})
        # Only when the job trains
        with self.assertRaises(WizardError):
            Wizards.open(project, 'emw-maskseg', 'mask_draw', dict(params, mode='2'))
        # and draws its training masks
        with self.assertRaises(WizardError):
            Wizards.open(project, 'emw-maskseg', 'mask_draw', dict(params, draw_masks='No'))
        # emw-mask-draw: not a training, nothing to accept
        self.assertFalse(Wizards.open(project, 'emw-mask-draw', 'mask_draw',
                                      params)['data']['training'])
        with self.assertRaises(WizardError):
            Wizards.apply(project, 'emw-mask-draw', 'mask_draw', params,
                          {'drawings': {N[0]: {'mode': 'accept'}}})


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
