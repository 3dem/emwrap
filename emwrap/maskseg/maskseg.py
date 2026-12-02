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
emw-maskseg: the masks of a set of tomograms (e.g. the nuclear region) by
segmentation, with an nnU-Net v2 model trained on masks drawn or accepted
in the job (as emw-denoiset or emw-missalignment: train and infer, train
only or infer only).

Training (modes Train & Infer and Train only):
  1. The training masks, one of ('draw_masks'):
     - Yes: the tomograms drawn or accepted in the *Draw tomogram masks*
       wizard (the 'drawings' table, as emw-mask-draw). Their masks are
       drawn by the same code (emwrap.base.mask_draw.MaskDrawer):
       masks/<tomoName>.mrc; an accepted input mask is used as it is ->
       drawn.json.
     - No: the masks of the input tomograms (emwTomoMask), e.g. the output
       of emw-mask-draw or emw-apply-mask: all the tomograms with a mask.
     Only these tomograms are used for training -> cases.json.
  2. Each tomogram (normalized) and its mask (>= threshold) on the working
     grid (worker.py prepare) -> nnUNet_raw/Dataset501_TomoMask.
  3. nnUNetv2_plan_and_preprocess, the splits (validation tomograms, by
     session) and nnUNetv2_train of each fold (one per GPU at a time).
  4. Validation: Dice and boundary distance of each validation tomogram
     (worker.py evaluate) -> report.json.
  5. model.json: the model (TomoMaskModel), also for other emw-maskseg jobs
     (Infer only).

Inference (modes Train & Infer and Infer only):
  1. The tomograms to predict. Train & Infer: all the tomograms that are
     not in the training (their input masks, if any, are replaced). Infer
     only (with the model of another job): all, or only those without a
     mask.
  2. Each one on the working grid of the model (worker.py prepare) and
     nnUNetv2_predict (with probabilities), the folds of the model on the
     GPUs.
  3. worker.py postprocess: probabilities/<tomoName>.mrc (working grid,
     0-1), masks/<tomoName>.mrc (int8 on the tomogram grid, 1 = mask) and
     previews/<tomoName>.png, with the confidence of each one
     (confidence.json, flagged.txt).

Output: tomograms.star, the input tomograms with the emwTomoMask column:
the drawn / accepted masks of the training and the predicted ones (Train
only: the drawn / accepted ones and the input masks of the others), for
emw-apply-mask, the pickers, the viewers and emw-mask-draw (to correct the
predictions).
"""

import os
import json

import numpy as np

from emtools.jobs import Args
from emtools.utils import Color
from emtools.metadata import RelionStar

from emwrap.base.wizards import to_float, to_bool
from emwrap.base.apply_mask import MASK_COLUMN, NO_MASK
from emwrap.base.mask_draw import (MaskDrawer, _Row, read_drawings, tomogram_rows,
                                   write_tomograms)
from emwrap.base.subset_ts import OUTPUT_NODE_LABELS
from .common import (MaskSegPipeline, DATASET_ID, DATASET_NAME, CONFIGURATION,
                     MODEL_FORMAT, MODEL_NODE_TYPE, NETWORKS, trainer_name, session_of,
                     split_by_groups)

MODE_TRAIN_INFER = 0
MODE_TRAIN = 1
MODE_INFER = 2
MODES = {MODE_TRAIN_INFER: 'Train & Infer', MODE_TRAIN: 'Train only', MODE_INFER: 'Infer only'}
# Tomograms with a drawn or accepted mask needed to train
MIN_TRAINING = 5


def load_model(path, project=None):
    """ The model.json of an emw-maskseg job, with the absolute 'results'. """
    if os.path.isdir(path):
        path = os.path.join(path, 'model.json')
    if not os.path.exists(path):
        raise Exception(f"The model was not found: {path} (the model.json of an "
                        "emw-maskseg job, or its folder).")
    with open(path) as f:
        model = json.load(f)
    if model.get('format') != MODEL_FORMAT:
        raise Exception(f"{path} is not a model of emw-maskseg.")
    results = model['results']
    if not os.path.isabs(results):
        results = project.join(results) if project is not None else results
    if not os.path.isdir(results):
        raise Exception(f"The nnU-Net results of the model were not found: {results}")
    model['results_abs'] = os.path.abspath(results)
    return model


class MaskSegJob(MaskSegPipeline, MaskDrawer):
    name = 'emw-maskseg'

    # Default limits of the masks to check, (uncertain ratio, disagreement).
    # The mean of several folds has more voxels between 0.2 and 0.8 than one
    # model. Chosen on the previews of the Chlamydomonas nuclear masks
    # (5 folds, 62 tomograms: the masks below them follow the nucleus).
    LIMITS_ONE_MODEL = (0.2, None)
    LIMITS_FOLDS = (0.5, 0.6)
    EMPTY_FRACTION = 0.01  # Masks of less than this fraction are checked

    def __init__(self, args, output):
        MaskSegPipeline.__init__(self, args, output)
        a = self._args
        self.inTomoStar = a['input_tomograms']
        try:
            self.mode = int(str(a.get('mode', MODE_TRAIN_INFER) or MODE_TRAIN_INFER).strip())
        except ValueError:
            self.mode = None
        if self.mode not in MODES:
            raise Exception(f"Invalid 'mode': {a.get('mode')!r} (0: Train & Infer, "
                            "1: Train only, 2: Infer only).")
        self.doTrain = self.mode in (MODE_TRAIN_INFER, MODE_TRAIN)
        self.doInfer = self.mode in (MODE_TRAIN_INFER, MODE_INFER)
        # Training
        # The training masks: drawn or accepted in the wizard, or the masks
        # of the input tomograms
        self.drawTraining = to_bool(a.get('draw_masks', True))
        self.drawings = (read_drawings(a.get('drawings'))
                         if self.doTrain and self.drawTraining else [])
        self.threshold = to_float(a.get('train.threshold'))
        self.threshold = 0.5 if self.threshold is None else self.threshold
        self.workingAngpix = to_float(a.get('train.working_angpix')) or 40.0
        self.network = str(a.get('train.network') or '0')
        if self.network not in NETWORKS:
            raise Exception(f"Invalid 'train.network': {self.network!r}")
        self.epochs = int(to_float(a.get('train.epochs')) or 250)
        self.trainer = trainer_name(self.epochs)
        self.nFolds = int(to_float(a.get('train.folds')) or 1)
        self.valFraction = (to_float(a.get('train.val_fraction')) or 15) / 100.0
        self.bySession = to_bool(a.get('train.split_by_session', True))
        # Inference
        self.modelPath = (a.get('infer.model') or '').strip()
        if self.mode == MODE_INFER and not self.modelPath:
            raise Exception("Infer only: select the model (model.json of an emw-maskseg job).")
        self.onlyMissing = to_bool(a.get('infer.only_missing', True))
        thr = to_float(a.get('infer.threshold'))
        self.inferThreshold = 0.5 if thr is None else thr
        # Empty: the defaults of one model or of several folds (_limits)
        self.uncertainLimit = to_float(a.get('infer.uncertain_limit'))
        self.disagreementLimit = to_float(a.get('infer.disagreement_limit'))
        self.cleanup = to_bool(a.get('infer.cleanup', False))

    # ---------------------- Training ----------------------------------
    def _trainingMasks(self, rows, inputMasks):
        """ {tomoName: mask} of the training: the drawn and accepted masks
        of the drawings (MaskDrawer.drawMasks), or the masks of the input
        tomograms. Also the tomograms set to no mask (mode none). """
        if not self.drawTraining:
            if not inputMasks:
                raise Exception(f"The input tomograms have no masks ({MASK_COLUMN}) to "
                                "train on: use tomograms with masks (e.g. the output of "
                                "emw-mask-draw or emw-apply-mask), or set 'Draw the "
                                "training masks?' to Yes and draw them.")
            self.log(f"Training masks: the masks of the input tomograms ({MASK_COLUMN}), "
                     f"{Color.green(len(inputMasks))} of the {len(rows)} tomograms")
            return dict(inputMasks), []
        if not self.drawings:
            raise Exception("No tomogram was drawn or accepted for training: open the "
                            "'Draw tomogram masks' wizard (only the drawn and accepted "
                            "masks are used).")
        drawnMasks, results = self.drawMasks(rows, inputMasks, self.drawings)
        with open(self.join('drawn.json'), 'w') as f:
            json.dump(results, f, indent=1)
        training = {n: m for n, m in drawnMasks.items() if m is not None}
        noMask = [n for n, m in drawnMasks.items() if m is None]
        accepted = sum(1 for r in results if r['mode'] == 'accept' and r['fraction'] is None)
        self.log(f"Training masks: {Color.green(len(training))} ({len(training) - accepted} "
                 f"drawn, {accepted} accepted) of the {len(rows)} tomograms"
                 + (f"; set to no mask: {', '.join(noMask)}" if noMask else ''))
        ignored = [n for n in inputMasks if n not in drawnMasks]
        if ignored:
            self.log(f"{len(ignored)} input masks ({MASK_COLUMN}) were not accepted: not "
                     f"used for training")
        return training, noMask

    def _trainingCases(self, rows, training):
        cases = []
        for r in rows:
            name = r['rlnTomoName']
            if name not in training:
                continue
            tomo = RelionStar.getTomogram(r)
            if not os.path.exists(tomo):
                self.log(Color.warn(f"Tomogram {name}: {tomo} not found, skipped."))
                continue
            apix = RelionStar.getTomoPixelSize(_Row(r))
            cases.append({'case': f'tomo_{len(cases):04d}', 'tomo': name,
                          'session': session_of(name),
                          'tomogram': os.path.abspath(tomo), 'apix': apix,
                          'mask': os.path.abspath(training[name]), 'mask_apix': apix,
                          'flips': ''})
        if len(cases) < MIN_TRAINING:
            raise Exception(f"Only {len(cases)} tomograms with a "
                            f"{'drawn or accepted ' if self.drawTraining else ''}mask: at "
                            f"least {MIN_TRAINING} are needed for training.")
        return cases

    def _datasetDir(self, *p):
        return os.path.join(self.nnunetDirs['nnUNet_raw'], DATASET_NAME, *p)

    def _prepare(self, cases):
        for d in ('imagesTr', 'labelsTr'):
            os.makedirs(self._datasetDir(d), exist_ok=True)
        tasks = [dict(c, working_apix=self.workingAngpix, threshold=self.threshold,
                      image=self._datasetDir('imagesTr', f"{c['case']}_0000.nii.gz"),
                      label=self._datasetDir('labelsTr', f"{c['case']}.nii.gz"))
                 for c in cases]
        results = {r['case']: r for r in self.runWorker('prepare', 'prepare', tasks)}
        empty = [c['tomo'] for c in cases if results[c['case']].get('fraction', 0) == 0]
        if empty:
            self.log(Color.warn(f"{len(empty)} masks are empty on the working grid: "
                                f"{', '.join(empty[:10])}"))
        with open(self._datasetDir('dataset.json'), 'w') as f:
            json.dump({'channel_names': {'0': 'cryoET'},
                       'labels': {'background': 0, 'mask': 1},
                       'numTraining': len(cases), 'file_ending': '.nii.gz',
                       'description': f'Tomogram masks at {self.workingAngpix:g} A/px '
                                      f'({self.name} {self.outputDir})'}, f, indent=1)

    def _splits(self, cases):
        names = [c['case'] for c in cases]
        groups = {c['case']: (c['session'] if self.bySession else c['case']) for c in cases}
        splits = split_by_groups(names, groups, self.valFraction, self.nFolds)
        fn = os.path.join(self.nnunetDirs['nnUNet_preprocessed'], DATASET_NAME,
                          'splits_final.json')
        with open(fn, 'w') as f:
            json.dump(splits, f, indent=1)
        for i, s in enumerate(splits):
            sessions = sorted({groups[n] for n in s['val']})
            # nnU-Net's numbering, from 0 (its fold_<i> folder)
            self.log(f"Fold {i}: {len(s['train'])} training, {Color.green(len(s['val']))} "
                     f"validation tomograms ({len(sessions)} "
                     f"{'sessions' if self.bySession else 'groups'})")
        return splits

    def _resultsDir(self):
        plans = NETWORKS[self.network][1]
        return os.path.join(self.nnunetDirs['nnUNet_results'], DATASET_NAME,
                            f'{self.trainer}__{plans}__{CONFIGURATION}')

    def _train(self, cases):
        """ Train the model on the cases: report.json and model.json. Return
        the model file (project path). """
        planner, plans = NETWORKS[self.network]
        sessions = sorted({c['session'] for c in cases})
        self.log(f"Training tomograms: {Color.bold(len(cases))} ({len(sessions)} sessions), "
                 f"working pixel size {Color.bold(self.workingAngpix)} A, "
                 f"{self.epochs} epochs, {self.nFolds} fold(s), network {plans}")
        with open(self.join('cases.json'), 'w') as f:
            json.dump(cases, f, indent=1)

        self._prepare(cases)
        self.runTool('plan_and_preprocess', Args({
            'nnUNetv2_plan_and_preprocess': '', '-d': DATASET_ID, '-c': CONFIGURATION,
            '-pl': planner, '-np': self.cpus, '--verify_dataset_integrity': ''}),
            env=self.nnunetEnv())
        splits = self._splits(cases)

        def _fold(fold, threadIndex):
            gpu = self.gpuList[threadIndex] if self.gpuList else 0
            # nnUNetv2_train DATASET CONFIGURATION FOLD (positional)
            self.runTool(f'train_fold{fold}', Args({
                'nnUNetv2_train': [DATASET_ID, CONFIGURATION, fold], '-tr': self.trainer,
                '-p': plans, '--npz': ''}), env=self.nnunetEnv(gpu=gpu))
        self.runParallel(_fold, range(len(splits)))

        # Validation of each fold
        byCase = {c['case']: c for c in cases}
        tasks = []
        for i, s in enumerate(splits):
            predDir = os.path.join(self._resultsDir(), f'fold_{i}', 'validation')
            tasks += [{'case': n, 'tomo': byCase[n]['tomo'], 'fold': i,
                       'pred_dir': predDir, 'working_apix': self.workingAngpix,
                       'label': self._datasetDir('labelsTr', f'{n}.nii.gz')}
                      for n in s['val']]
        evals = self.runWorker('evaluate', 'evaluate', tasks)
        return self._writeModel(cases, splits, evals, plans)

    def _writeModel(self, cases, splits, evals, plans):
        dice = np.array([e['dice'] for e in evals])
        bd = [e['boundary_A'] for e in evals if e['boundary_A'] is not None]
        summary = {'tomograms': len(cases), 'folds': len(splits),
                   'validation_tomograms': len(evals),
                   'dice_mean': round(float(dice.mean()), 4),
                   'dice_median': round(float(np.median(dice)), 4),
                   'dice_ge_090': int((dice >= 0.9).sum()),
                   'boundary_mean_A': round(float(np.mean(bd)), 1) if bd else None,
                   'working_angpix': self.workingAngpix, 'epochs': self.epochs,
                   'network': plans}
        self.log(f"Validation Dice: mean {Color.green(f'{dice.mean():.3f}')}, median "
                 f"{np.median(dice):.3f}, >= 0.90: {(dice >= 0.9).sum()} / {len(dice)}"
                 + (f", mean boundary error {np.mean(bd):.0f} A" if bd else ''))
        for e in sorted(evals, key=lambda e: e['dice'])[:5]:
            self.log(f"  lowest: {e['tomo']} Dice {e['dice']:.3f}")
        with open(self.join('report.json'), 'w') as f:
            json.dump({'summary': summary, 'validation': evals, 'splits': splits}, f, indent=1)

        model = {'format': MODEL_FORMAT,
                 'results': self.projectPath(self._resultsDir()),
                 'dataset_id': DATASET_ID, 'dataset_name': DATASET_NAME,
                 'configuration': CONFIGURATION, 'trainer': self.trainer,
                 'plans': plans, 'folds': list(range(len(splits))),
                 'working_angpix': self.workingAngpix, 'threshold': self.threshold,
                 'validation': summary,
                 'trained_on': [c['tomo'] for c in cases]}
        modelFile = self.join('model.json')
        with open(modelFile, 'w') as f:
            json.dump(model, f, indent=1)
        self.info['summary'].update(training=summary)
        return self.toProjectPath(modelFile)

    # ---------------------- Inference ---------------------------------
    def _inferCases(self, rows, names):
        cases = []
        for r in rows:
            if r['rlnTomoName'] not in names:
                continue
            tomo = RelionStar.getTomogram(r)
            if not os.path.exists(tomo):
                raise Exception(f"Tomogram {r['rlnTomoName']}: {tomo} not found.")
            cases.append({'case': f'tomo_{len(cases):04d}', 'tomo': r['rlnTomoName'],
                          'tomogram': os.path.abspath(tomo),
                          'apix': RelionStar.getTomoPixelSize(_Row(r))})
        return cases

    def _predict(self, model, cases):
        os.makedirs(self.join('images'), exist_ok=True)
        w = model['working_angpix']
        tasks = [dict(c, working_apix=w, image=self.join('images', f"{c['case']}_0000.nii.gz"))
                 for c in cases]
        prepared = {r['case']: r for r in self.runWorker('prepare_infer', 'prepare', tasks)}
        # The model's own results folder (nnUNet_results); the
        # dataset-folders are not used for prediction
        resultsRoot = os.path.dirname(os.path.dirname(model['results_abs']))
        # One prediction per fold (their mean is the probability, and how
        # much they disagree is a confidence of the mask), on the GPUs
        folds = [str(f) for f in model['folds']]
        predDirs = [self.join('predictions', f'fold_{f}') for f in folds]

        def _fold(i, threadIndex):
            gpu = self.gpuList[threadIndex] if self.gpuList else 0
            self.runTool(f'predict_fold{folds[i]}', Args({
                'nnUNetv2_predict': '', '-i': os.path.abspath(self.join('images')),
                '-o': os.path.abspath(predDirs[i]),
                '-d': model['dataset_id'], '-c': model['configuration'],
                '-tr': model['trainer'], '-p': model['plans'], '-f': folds[i],
                '--save_probabilities': ''}),
                env=self.nnunetEnv(gpu=gpu, nnUNet_results=resultsRoot))
        self.runParallel(_fold, range(len(folds)))
        return prepared, [os.path.abspath(d) for d in predDirs]

    def _infer(self, modelPath, rows, names):
        """ Predict the masks of the tomograms (names): {tomoName: mask} and
        their confidence. """
        model = load_model(modelPath, self.project)
        self.log(f"Model: {Color.bold(modelPath)} ({model['plans']}, folds "
                 f"{model['folds']}, {model['working_angpix']:g} A/px, validation Dice "
                 f"{model.get('validation', {}).get('dice_mean')})")
        cases = self._inferCases(rows, names)
        if not cases:
            return {}, []
        with open(self.join('infer_cases.json'), 'w') as f:
            json.dump(cases, f, indent=1)
        prepared, predDirs = self._predict(model, cases)
        for d in ('masks', 'probabilities', 'previews'):
            os.makedirs(self.join(d), exist_ok=True)
        tasks = [dict(c, working_apix=model['working_angpix'], threshold=self.inferThreshold,
                      tomo_dims_zyx=prepared[c['case']]['tomo_dims_zyx'],
                      pred_dirs=predDirs, cleanup=self.cleanup,
                      image=self.join('images', f"{c['case']}_0000.nii.gz"),
                      mask=self.join('masks', f"{c['tomo']}.mrc"),
                      probability=self.join('probabilities', f"{c['tomo']}.mrc"),
                      preview=self.join('previews', f"{c['tomo']}.png"))
                 for c in cases]
        confidence = self.runWorker('postprocess', 'postprocess', tasks)
        masks = {c['tomo']: self.fixOutputPath(os.path.join('masks', f"{c['tomo']}.mrc"))
                 for c in cases}
        return masks, self._flag(confidence)

    def _limits(self, confidence):
        """ The (uncertain ratio, disagreement) limits: the given ones, or the
        defaults of one model or of several folds. """
        folds = any(c.get('disagreement') is not None for c in confidence)
        u, d = self.LIMITS_FOLDS if folds else self.LIMITS_ONE_MODEL
        return (u if self.uncertainLimit is None else self.uncertainLimit,
                d if self.disagreementLimit is None else self.disagreementLimit)

    def _flag(self, confidence):
        """ Flag the masks to check, and write confidence.json and
        flagged.txt (comma separated, e.g. for 'Exclude masks' of
        emw-apply-mask or emw-subset-particles after checking them). """
        uLimit, dLimit = self._limits(confidence)
        flagged = []
        for c in confidence:
            d = c.get('disagreement')
            c['flag'] = bool(c['uncertain_ratio'] > uLimit or c['fraction'] < self.EMPTY_FRACTION
                             or (d is not None and dLimit is not None and d > dLimit))
            if c['flag']:
                flagged.append(c['tomo'])
        with open(self.join('confidence.json'), 'w') as f:
            json.dump(confidence, f, indent=1)
        with open(self.join('flagged.txt'), 'w') as f:
            f.write(', '.join(flagged) + '\n')
        order = lambda c: (-c['flag'], -(c.get('disagreement') or c['uncertain_ratio']))
        for c in sorted(confidence, key=order):
            d = c.get('disagreement')
            self.log(f"{Color.bold(c['tomo'])}: mask {c['fraction'] * 100:.1f}% of the "
                     f"tomogram, uncertain {c['uncertain_ratio']:.2f}"
                     + (f", folds disagreement {d:.2f}" if d is not None else '')
                     + (Color.warn('  <- check it') if c['flag'] else ''))
        if flagged:
            self.log(Color.warn(
                f"{len(flagged)} of {len(confidence)} masks to check (uncertain ratio > "
                f"{uLimit:g}" + (f", folds disagreement > {dLimit:g}" if dLimit is not None else '')
                + f" or almost empty), in flagged.txt: {', '.join(flagged)}"))
        self.log(f"Previews of all the masks (check them, not only the flagged ones): "
                 f"{Color.bold(self.join('previews'))}")
        return confidence

    # ---------------------- The job -----------------------------------
    def prerun(self):
        rows, inputMasks = tomogram_rows(self.inTomoStar)
        names = [r['rlnTomoName'] for r in rows]
        self.log(f"Mode: {Color.bold(MODES[self.mode])}; tomograms: {len(rows)}, with an "
                 f"input mask: {len(inputMasks)}")
        self.info['summary'] = {'mode': MODES[self.mode], 'tomograms': len(rows)}
        outputs = []
        modelPath = self.modelPath
        if self.doTrain:
            training, noMask = self._trainingMasks(rows, inputMasks)
            modelPath = self._train(self._trainingCases(rows, training))
            outputs.append([modelPath, MODEL_NODE_TYPE])
            # Train only: the others keep their input masks
            masks = dict(inputMasks)
            for n in noMask:
                masks.pop(n, None)
            masks.update(training)
            toPredict = [n for n in names if n not in training and n not in noMask]
        else:
            masks = dict(inputMasks) if self.onlyMissing else {}
            toPredict = [n for n in names if not (self.onlyMissing and n in inputMasks)]

        confidence = []
        if self.doInfer:
            self.log(f"Tomograms to predict: {Color.green(len(toPredict))}"
                     + (" (those that are not in the training)" if self.doTrain
                        else " (only those without a mask)" if self.onlyMissing else ""))
            predicted, confidence = self._infer(modelPath, rows, set(toPredict))
            replaced = [n for n in predicted if n in inputMasks]
            if replaced:
                self.log(Color.warn(f"{len(replaced)} input masks ({MASK_COLUMN}) replaced "
                                    f"by the predictions: {', '.join(replaced)}"))
            masks.update(predicted)
        outputs.append([self._writeTomograms(rows, masks), OUTPUT_NODE_LABELS['Tomograms']])
        self.info['summary'].update(
            predicted=len(confidence),
            with_mask=sum(1 for n in names if masks.get(n, NO_MASK) != NO_MASK),
            flagged=[c['tomo'] for c in confidence if c['flag']], model=modelPath)
        self.writeRelionOutputNodes(outputs)
        self.writeInfo()

    def _writeTomograms(self, rows, masks):
        tomoStar = self.join('tomograms.star')
        write_tomograms(tomoStar, rows, masks)
        return self.toProjectPath(tomoStar)


if __name__ == '__main__':
    MaskSegJob.main()
