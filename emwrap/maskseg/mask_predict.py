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
emw-mask-predict: the masks of a set of tomograms with a model of
emw-mask-train.

Steps (outputs in the job folder):
  1. The tomograms to predict: all, or only those without a mask
     (emwTomoMask None or no column).
  2. Each one on the working grid of the model (worker.py prepare) and
     nnUNetv2_predict (with probabilities), the folds of the model on the
     GPUs.
  3. worker.py postprocess: probabilities/<tomoName>.mrc (working grid,
     0-1) and masks/<tomoName>.mrc (int8 selection mask on the tomogram
     grid, 1 = mask), with the confidence of each one (confidence.json).
  4. tomograms.star: the input tomograms with the emwTomoMask column (the
     predicted masks, and the existing ones when only those without a mask
     are predicted), for emw-apply-mask, the pickers and the viewer.
"""

import os
import json

from emtools.utils import Color
from emtools.metadata import StarFile, Table, RelionStar

from emwrap.base.wizards import to_float, to_bool
from emwrap.base.apply_mask import MASK_COLUMN, NO_MASK
from emwrap.base.subset_ts import OUTPUT_NODE_LABELS
from .common import MaskSegPipeline, MODEL_FORMAT


def load_model(path, project=None):
    """ The model.json of emw-mask-train, with the absolute 'results'. """
    if os.path.isdir(path):
        path = os.path.join(path, 'model.json')
    if not os.path.exists(path):
        raise Exception(f"The model was not found: {path} (the model.json of an "
                        "emw-mask-train job, or its folder).")
    with open(path) as f:
        model = json.load(f)
    if model.get('format') != MODEL_FORMAT:
        raise Exception(f"{path} is not a model of emw-mask-train.")
    results = model['results']
    if not os.path.isabs(results):
        results = project.join(results) if project is not None else results
    if not os.path.isdir(results):
        raise Exception(f"The nnU-Net results of the model were not found: {results}")
    model['results_abs'] = os.path.abspath(results)
    return model


class MaskPredictPipeline(MaskSegPipeline):
    name = 'emw-mask-predict'

    def __init__(self, args, output):
        MaskSegPipeline.__init__(self, args, output)
        a = self._args
        self.inTomoStar = a['input_tomograms']
        self.modelPath = (a.get('model') or '').strip()
        self.onlyMissing = to_bool(a.get('only_missing', True))
        thr = to_float(a.get('threshold'))
        self.threshold = 0.5 if thr is None else thr
        # Empty: the defaults of one model or of several folds (_limits)
        self.uncertainLimit = to_float(a.get('uncertain_limit'))
        self.disagreementLimit = to_float(a.get('disagreement_limit'))
        self.cleanup = to_bool(a.get('cleanup', False))

    def _predict(self, model, cases):
        os.makedirs(self.join('images'), exist_ok=True)
        w = model['working_angpix']
        tasks = [dict(c, working_apix=w, image=self.join('images', f"{c['case']}_0000.nii.gz"))
                 for c in cases]
        prepared = {r['case']: r for r in self.runWorker('prepare', 'prepare', tasks)}
        # The model's own results folder (nnUNet_results); the
        # dataset-folders are not used for prediction
        resultsRoot = os.path.dirname(os.path.dirname(model['results_abs']))
        # One prediction per fold (their mean is the probability, and how
        # much they disagree is a confidence of the mask), on the GPUs
        folds = [str(f) for f in model['folds']]
        predDirs = [self.join('predictions', f'fold_{f}') for f in folds]

        def _predict(i, threadIndex):
            gpu = self.gpuList[threadIndex] if self.gpuList else 0
            self.runTool(f'predict_fold{folds[i]}', [
                'nnUNetv2_predict', '-i', self.join('images'), '-o', predDirs[i],
                '-d', model['dataset_id'], '-c', model['configuration'],
                '-tr', model['trainer'], '-p', model['plans'], '-f', folds[i],
                '--save_probabilities'], env=self.nnunetEnv(gpu=gpu, nnUNet_results=resultsRoot))
        self.runParallel(_predict, range(len(folds)))
        return prepared, [os.path.abspath(d) for d in predDirs]

    def prerun(self):
        model = load_model(self.modelPath, self.project)
        rows = list(StarFile.getTableFromFile('global', self.inTomoStar, guessType=False))
        hasColumn = bool(rows) and hasattr(rows[0], MASK_COLUMN)
        existing = {r.rlnTomoName: getattr(r, MASK_COLUMN) for r in rows
                    if hasColumn and getattr(r, MASK_COLUMN) not in (NO_MASK, '')}
        cases = []
        for r in rows:
            if self.onlyMissing and r.rlnTomoName in existing:
                continue
            tomo = RelionStar.getTomogram(r)
            if not os.path.exists(tomo):
                raise Exception(f"Tomogram {r.rlnTomoName}: {tomo} not found.")
            cases.append({'case': f'tomo_{len(cases):04d}', 'tomo': r.rlnTomoName,
                          'tomogram': os.path.abspath(tomo),
                          'apix': RelionStar.getTomoPixelSize(r)})
        self.log(f"Model: {Color.bold(self.modelPath)} ({model['plans']}, folds "
                 f"{model['folds']}, {model['working_angpix']:g} A/px, validation Dice "
                 f"{model.get('validation', {}).get('dice_mean')})")
        self.log(f"Tomograms: {len(rows)}, with a mask: {len(existing)}, to predict: "
                 f"{Color.green(len(cases))}"
                 + (" (only those without a mask)" if self.onlyMissing else ""))
        masks = {} if not self.onlyMissing else dict(existing)
        confidence = []
        if cases:
            with open(self.join('cases.json'), 'w') as f:
                json.dump(cases, f, indent=1)
            prepared, predDirs = self._predict(model, cases)
            for d in ('masks', 'probabilities', 'previews'):
                os.makedirs(self.join(d), exist_ok=True)
            tasks = [dict(c, working_apix=model['working_angpix'], threshold=self.threshold,
                          tomo_dims_zyx=prepared[c['case']]['tomo_dims_zyx'],
                          pred_dirs=predDirs, cleanup=self.cleanup,
                          image=self.join('images', f"{c['case']}_0000.nii.gz"),
                          mask=self.join('masks', f"{c['tomo']}.mrc"),
                          probability=self.join('probabilities', f"{c['tomo']}.mrc"),
                          preview=self.join('previews', f"{c['tomo']}.png"))
                     for c in cases]
            confidence = self.runWorker('postprocess', 'postprocess', tasks)
            for c in cases:
                masks[c['tomo']] = self.fixOutputPath(os.path.join('masks', f"{c['tomo']}.mrc"))
            replaced = [c['tomo'] for c in cases if c['tomo'] in existing]
            if replaced:
                self.log(Color.warn(f"{len(replaced)} input masks ({MASK_COLUMN}) replaced "
                                    f"by the predictions: {', '.join(replaced)}"))
        self._writeOutputs(rows, masks, confidence)

    # Default limits of the masks to check, (uncertain ratio, disagreement).
    # The mean of several folds has more voxels between 0.2 and 0.8 than one
    # model. Chosen on the previews of the Chlamydomonas nuclear masks
    # (5 folds, 62 tomograms: the masks below them follow the nucleus).
    LIMITS_ONE_MODEL = (0.2, None)
    LIMITS_FOLDS = (0.5, 0.6)
    EMPTY_FRACTION = 0.01  # Masks of less than this fraction are checked

    def _limits(self, confidence):
        """ The (uncertain ratio, disagreement) limits: the given ones, or the
        defaults of one model or of several folds. """
        folds = any(c.get('disagreement') is not None for c in confidence)
        u, d = self.LIMITS_FOLDS if folds else self.LIMITS_ONE_MODEL
        return (u if self.uncertainLimit is None else self.uncertainLimit,
                d if self.disagreementLimit is None else self.disagreementLimit)

    def _writeOutputs(self, rows, masks, confidence):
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
        # The flagged ones, comma separated (e.g. for 'Exclude masks' of
        # emw-apply-mask after checking them)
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
        columns = list(rows[0]._fields) if rows else []
        out = Table([c for c in columns if c != MASK_COLUMN] + [MASK_COLUMN])
        for r in rows:
            values = r._asdict()
            values[MASK_COLUMN] = masks.get(r.rlnTomoName, NO_MASK)
            out.addRowValues(**values)
        tomoStar = self.join('tomograms.star')
        with StarFile(tomoStar, 'w') as sf:
            sf.writeTable('global', out, computeFormat='left', timeStamp=True)
        self.info['summary'] = {'tomograms': len(rows), 'predicted': len(confidence),
                                'with_mask': sum(1 for v in masks.values() if v != NO_MASK),
                                'flagged': flagged, 'model': self.modelPath}
        self.writeRelionOutputNodes([[self.toProjectPath(tomoStar), OUTPUT_NODE_LABELS['Tomograms']]])
        self.writeInfo()


if __name__ == '__main__':
    MaskPredictPipeline.main()
