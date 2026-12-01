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
Common parts of emw-maskseg (maskseg.py): the nnU-Net conventions, the
splits and the base pipeline that runs the tools.

The volume work (worker.py) and nnU-Net run with the MASKSEG launcher (an
environment with nnU-Net v2 and PyTorch), the job only prepares the tasks
and collects the results. Each job keeps its own nnU-Net folders (nnUNet_raw,
nnUNet_preprocessed, nnUNet_results) in the job folder, so the dataset id is
always the same (DATASET_ID).

The model (model.json of emw-maskseg) describes the trained nnU-Net
model (its results folder, configuration, trainer, plans and folds) and the
working pixel size of its tomograms.
"""

import os
import re
import json
import threading

from emtools.jobs import Args, Batch

from emwrap.base import ProcessingPipeline
from emwrap.base.job_resources import count_job_cpus

DATASET_ID = 501
DATASET_NAME = 'Dataset501_TomoMask'
CONFIGURATION = '3d_fullres'
MODEL_FORMAT = 'emw-maskseg-1'
# Output node of the model (model.json), as the DenoisET / Miss-Alignment
# models: the last part is the pointerClass of the forms (TomoMaskModel)
MODEL_NODE_TYPE = 'TomogramGroupMetadata.star.relion.tomo.TomoMaskModel'
WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'worker.py')

# Networks (form value -> nnU-Net planner, plans)
NETWORKS = {
    '0': ('ExperimentPlanner', 'nnUNetPlans'),
    '1': ('nnUNetPlannerResEncM', 'nnUNetResEncUNetMPlans'),
}


def trainer_name(epochs):
    """ nnU-Net trainer of a number of epochs (1000: the default one). """
    epochs = int(epochs)
    if epochs == 1000:
        return 'nnUNetTrainer'
    if epochs not in (5, 10, 20, 50, 100, 250, 500, 750, 2000):
        raise Exception(f"Unsupported number of epochs: {epochs} "
                        "(5, 10, 20, 50, 100, 250, 500, 750, 1000 or 2000).")
    return f'nnUNetTrainer_{epochs}epochs'


_SESSION_RE = re.compile(r'^(.+?)_(?:Position_?\d+|pos\d+|lam\d+_pos\d+|ts_?\d+|\d+)$', re.I)


def session_of(tomoName):
    """ The session (acquisition) of a tomogram, from its name without the
    trailing position (e.g. 11082023_BrnoKrios_Arctis_Autotem_Position_88 ->
    11082023_BrnoKrios_Arctis_Autotem), used to keep the tomograms of a
    session in the same split. The whole name if there is no position. """
    m = _SESSION_RE.match(tomoName)
    return m.group(1) if m else tomoName


def split_by_groups(names, groups, val_fraction, n_folds=1):
    """ Train / validation splits (nnU-Net splits_final.json) keeping the
    tomograms of a group together. n_folds=1: one split with about
    val_fraction of the tomograms for validation; n_folds > 1: the groups
    in n_folds folds of similar size (cross-validation). Deterministic. """
    byGroup = {}
    for n in names:
        byGroup.setdefault(groups[n], []).append(n)
    # Largest groups first, then by name (deterministic)
    order = sorted(byGroup, key=lambda g: (-len(byGroup[g]), g))
    if n_folds <= 1:
        target = max(1, int(round(len(names) * val_fraction)))
        val = []
        # Alternate large and small groups, so validation has both
        for g in order[1::2] + order[0::2]:
            if len(val) >= target:
                break
            if len(val) + len(byGroup[g]) <= target * 1.5 or not val:
                val.extend(byGroup[g])
        val = set(val)
        if not val or len(val) == len(names):
            raise Exception("Could not make a validation split: use more "
                            "tomograms or another validation fraction.")
        return [{'train': sorted(n for n in names if n not in val),
                 'val': sorted(val)}]
    folds = [[] for _ in range(n_folds)]
    for g in order:  # The largest groups first, to the smallest fold
        min(folds, key=len).extend(byGroup[g])
    if any(not f for f in folds):
        raise Exception(f"Not enough groups (sessions) for {n_folds} folds.")
    return [{'train': sorted(n for n in names if n not in set(f)), 'val': sorted(f)}
            for f in folds]


class MaskSegPipeline(ProcessingPipeline):
    """ Base of emw-maskseg: running the worker and nnU-Net with the
    MASKSEG launcher (batch_execute, as the other wrappers), each command
    with its log in logs/<label>.log. """
    PROGRAM = 'MASKSEG'

    def __init__(self, args, output):
        ProcessingPipeline.__init__(self, args, output)
        try:
            self.cpus = max(1, count_job_cpus(self._args) if self._args.get('cpus') else 4)
        except ValueError:
            raise Exception(f"'cpus' should be a number, got {self._args.get('cpus')!r}.")
        self.gpuList = self.get_gpu_list(self._args.get('gpus', '') or '1')
        self.nnunetDirs = {k: self.join(k) for k in
                           ('nnUNet_raw', 'nnUNet_preprocessed', 'nnUNet_results')}
        self._infoLock = threading.Lock()

    def _get_launcher(self):
        """ The launcher of the environment with nnU-Net v2 and PyTorch: the
        one of the form, or the MASKSEG program of EMWRAP_CONFIG. """
        return (str(self._args.get('launcher_maskseg', '') or '').strip()
                or ProcessingPipeline.get_launcher(self.PROGRAM))

    def nnunetEnv(self, gpu=None, **dirs):
        """ The environment of an nnU-Net command, as the first arguments of
        the launcher ('env VAR=value ...', as emw-missalignment): the nnU-Net
        folders of the job (or dirs), the data loading processes and the
        GPU. """
        env = {k: os.path.abspath(v) for k, v in {**self.nnunetDirs, **dirs}.items()}
        env['nnUNet_n_proc_DA'] = self.cpus
        if gpu is not None:
            # The GPUs of the job (LSF sets CUDA_VISIBLE_DEVICES), by index
            visible = [g for g in os.environ.get('CUDA_VISIBLE_DEVICES', '').split(',') if g]
            env['CUDA_VISIBLE_DEVICES'] = visible[gpu] if gpu < len(visible) else gpu
        args = Args({'env': ''})
        args.update({f'{k}={v}': '' for k, v in env.items()})
        return args

    def runTool(self, label, args, env=None):
        """ Run a command with the launcher (batch_execute), from the
        project folder and with its log in logs/<label>.log: an exception if
        it fails. args: the program and its arguments (Args, the positional
        ones with an empty value); env: nnunetEnv. """
        os.makedirs(self.join('logs'), exist_ok=True)
        logFile = self.join('logs', f'{label}.log')
        cmd = Args(env or {})
        cmd.update(args)
        batch = Batch(id=label, path=self.path)
        self.batch_execute(label, batch, cmd, logfile=logFile, work_dir='.')
        with self._infoLock:  # The folds run in threads
            self.updateBatchInfo(batch)
        return logFile

    def runWorker(self, label, command, tasks):
        """ worker.py <command> for the tasks (written to <label>.json),
        in self.cpus processes. Returns its results. """
        tasksFile = os.path.abspath(self.join(f'{label}.json'))
        with open(tasksFile, 'w') as f:
            json.dump(tasks, f, indent=1)
        outFile = os.path.abspath(self.join(f'{label}_results.json'))
        self.runTool(label, Args({'python': WORKER, command: tasksFile,
                                  '-o': outFile, '-j': self.cpus}))
        with open(outFile) as f:
            return json.load(f)

    def runParallel(self, func, items):
        """ func(item, gpuIndex) for the items, one thread per GPU (e.g. the
        folds of a training, each one a command of minutes or hours). """
        errors = []
        queue = list(items)
        lock = threading.Lock()

        def _work(gpu):
            while True:
                with lock:
                    if not queue or errors:
                        return
                    item = queue.pop(0)
                try:
                    func(item, gpu)
                except Exception as e:
                    with lock:
                        errors.append(e)

        threads = [threading.Thread(target=_work, args=(i,))
                   for i in range(max(1, len(self.gpuList)))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise errors[0]
