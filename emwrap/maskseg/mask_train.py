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
emw-mask-train: train an nnU-Net v2 model of tomogram masks (e.g. the
nuclear region) from tomograms with masks.

Steps (outputs in the job folder):
  1. Match the masks to the input tomograms (by name, or the emwTomoMask
     column of an emw-apply-mask output) -> cases.json.
  2. Put each tomogram (normalized) and its mask (>= threshold) on its
     working grid (worker.py prepare) -> nnUNet_raw/Dataset501_TomoMask.
  3. nnUNetv2_plan_and_preprocess, the splits (validation tomograms, by
     session) and nnUNetv2_train of each fold (one per GPU at a time).
  4. Validation: Dice and boundary distance of each validation tomogram
     (worker.py evaluate) -> report.json.
  5. model.json: the model for emw-mask-predict.
"""

import os
import json

import numpy as np

from emtools.utils import Color
from emtools.metadata import StarFile, RelionStar

from emwrap.base.wizards import to_float, to_bool
from emwrap.base.apply_mask import (MASK_COLUMN, NO_MASK, list_masks,
                                    match_masks, read_mask, MaskError)
from .common import (MaskSegPipeline, DATASET_ID, DATASET_NAME, CONFIGURATION,
                     MODEL_FORMAT, MODEL_NODE_TYPE, NETWORKS, trainer_name, session_of,
                     split_by_groups)

SOURCE_FOLDER = 0    # MRC files of a folder, matched by name
SOURCE_INPUT = 1     # emwTomoMask of the input tomograms (emw-apply-mask)
SOURCE_SET = 2       # emwTomoMask of another tomograms set


class MaskTrainPipeline(MaskSegPipeline):
    name = 'emw-mask-train'

    def __init__(self, args, output):
        MaskSegPipeline.__init__(self, args, output)
        a = self._args
        self.inTomoStar = a['input_tomograms']
        self.maskSource = int(a.get('mask_source') or SOURCE_FOLDER)
        if self.maskSource not in (SOURCE_FOLDER, SOURCE_INPUT, SOURCE_SET):
            raise Exception(f"Invalid 'mask_source': {a.get('mask_source')!r}")
        self.masksFolder = (a.get('masks_folder') or '').strip()
        self.masksPattern = (a.get('masks_pattern') or '').strip()
        self.masksTomograms = (a.get('masks_tomograms') or '').strip()
        self.maskAngpix = to_float(a.get('mask_angpix'))
        self.flips = ''.join(k for k in 'xyz' if to_bool(a.get(f'flip_{k}', False)))
        self.threshold = to_float(a.get('threshold'))
        self.threshold = 0.5 if self.threshold is None else self.threshold
        self.workingAngpix = to_float(a.get('working_angpix')) or 40.0
        self.network = str(a.get('network') or '0')
        if self.network not in NETWORKS:
            raise Exception(f"Invalid 'network': {self.network!r}")
        self.epochs = int(to_float(a.get('epochs')) or 250)
        self.trainer = trainer_name(self.epochs)
        self.nFolds = int(to_float(a.get('folds')) or 1)
        self.valFraction = (to_float(a.get('val_fraction')) or 15) / 100.0
        self.bySession = to_bool(a.get('split_by_session', True))

    # ------------------------------------------------------------------
    def _tomoRows(self):
        return list(StarFile.getTableFromFile('global', self.inTomoStar, guessType=False))

    def _findMasks(self, rows):
        """ {tomoName: (mask path, mask pixel size, flips)}. """
        names = [r.rlnTomoName for r in rows]
        if self.maskSource == SOURCE_FOLDER:
            files = list_masks(self.masksFolder)
            matches, ambiguous, unused = match_masks(names, files, self.masksPattern)
            self.log(f"Masks folder {Color.bold(self.masksFolder)}: {len(files)} files, "
                     f"{Color.green(len(matches))} of the {len(names)} tomograms")
            for n, others in sorted(ambiguous.items()):
                self.log(Color.warn(f"Tomogram {n}: several masks, using {matches[n]}, "
                                    f"not: {', '.join(others)} (set 'Mask name pattern')."))
            masks = {}
            for n, f in matches.items():
                path = os.path.join(self.masksFolder, f)
                angpix = self.maskAngpix or read_mask(path)[1]
                if not angpix:
                    raise Exception(f"The mask {path} has no pixel size in its header: "
                                    "set 'Mask pixel size'.")
                masks[n] = (path, angpix, self.flips)
            return masks
        # Selection masks of emw-apply-mask, on the tomogram grid
        source = self.inTomoStar if self.maskSource == SOURCE_INPUT else self.masksTomograms
        table = StarFile.getTableFromFile('global', source, guessType=False)
        if not table.hasColumn(MASK_COLUMN):
            raise Exception(f"{source} has no masks ({MASK_COLUMN} column): use the "
                            "tomograms of an emw-apply-mask job.")
        apix = {r.rlnTomoName: RelionStar.getTomoPixelSize(r) for r in rows}
        masks = {r.rlnTomoName: (getattr(r, MASK_COLUMN), apix[r.rlnTomoName], '')
                 for r in table if r.rlnTomoName in apix
                 and getattr(r, MASK_COLUMN) not in (NO_MASK, '')}
        self.log(f"Masks of {Color.bold(source)}: {Color.green(len(masks))} of the "
                 f"{len(names)} tomograms")
        return masks

    def _cases(self):
        rows = self._tomoRows()
        try:
            masks = self._findMasks(rows)
        except MaskError as e:
            raise Exception(str(e))
        cases = []
        for r in rows:
            if r.rlnTomoName not in masks:
                continue
            tomo = RelionStar.getTomogram(r)
            if not os.path.exists(tomo):
                self.log(Color.warn(f"Tomogram {r.rlnTomoName}: {tomo} not found, skipped."))
                continue
            mask, maskApix, flips = masks[r.rlnTomoName]
            cases.append({'case': f'tomo_{len(cases):04d}', 'tomo': r.rlnTomoName,
                          'session': session_of(r.rlnTomoName),
                          'tomogram': os.path.abspath(tomo),
                          'apix': RelionStar.getTomoPixelSize(r),
                          'mask': os.path.abspath(mask), 'mask_apix': maskApix,
                          'flips': flips})
        if len(cases) < 5:
            raise Exception(f"Only {len(cases)} tomograms with masks: at least 5 are needed.")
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
                                      f'(emw-mask-train {self.outputDir})'}, f, indent=1)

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
            self.log(f"Fold {i}: {len(s['train'])} training, {Color.green(len(s['val']))} "
                     f"validation tomograms ({len(sessions)} "
                     f"{'sessions' if self.bySession else 'groups'})")
        return splits

    def _resultsDir(self):
        plans = NETWORKS[self.network][1]
        return os.path.join(self.nnunetDirs['nnUNet_results'], DATASET_NAME,
                            f'{self.trainer}__{plans}__{CONFIGURATION}')

    def prerun(self):
        planner, plans = NETWORKS[self.network]
        cases = self._cases()
        sessions = sorted({c['session'] for c in cases})
        self.log(f"Training tomograms: {Color.bold(len(cases))} ({len(sessions)} sessions), "
                 f"working pixel size {Color.bold(self.workingAngpix)} A, "
                 f"{self.epochs} epochs, {self.nFolds} fold(s), network {plans}")
        with open(self.join('cases.json'), 'w') as f:
            json.dump(cases, f, indent=1)

        self._prepare(cases)
        env = self.nnunetEnv()
        self.runTool('plan_and_preprocess', [
            'nnUNetv2_plan_and_preprocess', '-d', DATASET_ID, '-c', CONFIGURATION,
            '-pl', planner, '-np', self.cpus, '--verify_dataset_integrity'], env=env)
        splits = self._splits(cases)

        def _train(fold, threadIndex):
            gpu = self.gpuList[threadIndex] if self.gpuList else 0
            self.runTool(f'train_fold{fold}', [
                'nnUNetv2_train', DATASET_ID, CONFIGURATION, fold, '-tr', self.trainer,
                '-p', plans, '--npz'], env=self.nnunetEnv(gpu=gpu))
        self.runParallel(_train, range(len(splits)))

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
        self._writeOutputs(cases, splits, evals, plans)

    def _writeOutputs(self, cases, splits, evals, plans):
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
        self.info['summary'] = summary
        self.writeRelionOutputNodes([[self.toProjectPath(modelFile), MODEL_NODE_TYPE]])
        self.writeInfo()


if __name__ == '__main__':
    MaskTrainPipeline.main()
