# maskseg: the environment of emw-mask-train and emw-mask-predict

`emw-mask-train` and `emw-mask-predict` train and apply an
[nnU-Net v2](https://github.com/MIC-DKFZ/nnUNet) model of tomogram masks
(e.g. the nuclear region). This folder has their emwrap code. The heavy work
runs in a separate Python environment, called `maskseg` here. emwrap runs it
through the `MASKSEG` launcher.

| File | Runs in | What it does |
|---|---|---|
| `mask_train.py`, `mask_predict.py`, `common.py` | the emwrap environment | the jobs: prepare the tasks, run the tools with the launcher, collect the results |
| `worker.py` | the `maskseg` environment | volume work: put tomograms and masks on the working grid, evaluate the predictions, write the masks, probabilities, previews and confidence |
| `nnUNetv2_plan_and_preprocess`, `nnUNetv2_train`, `nnUNetv2_predict` | the `maskseg` environment | nnU-Net's commands |

`worker.py` does not import emwrap: it only needs the packages below, and
runs with the environment's own `python`.

## 1. Create the environment

Any conda or miniforge installation works. The versions below are the tested
ones.

```bash
conda create -y -n maskseg python=3.12 pip
conda activate maskseg

# PyTorch with CUDA: choose the build that matches the GPU driver of the
# cluster (CUDA 12.8 here; see https://pytorch.org/get-started/locally/)
pip install torch torchvision --index-url https://download.pytorch.org/whl/cu128

# nnU-Net v2 (it also installs dynamic_network_architectures,
# batchgenerators, SimpleITK, scipy, ...), and what worker.py needs
pip install nnunetv2==2.8.1 mrcfile matplotlib
```

Tested versions:

| Package | Version |
|---|---|
| python | 3.12 |
| nnunetv2 | 2.8.1 |
| torch / torchvision | 2.11.0+cu128 / 0.26.0+cu128 |
| dynamic_network_architectures | 0.4.4 |
| batchgenerators / batchgeneratorsv2 | 0.25.6 / 0.3.8 |
| numpy | 2.5.5 |
| scipy | 1.18.1 |
| SimpleITK | 2.5.8 |
| mrcfile | 1.5.4 |
| matplotlib | 3.11.2 (previews) |

Keep nnU-Net at a tested version. The jobs call its commands, its trainers
(`nnUNetTrainer_<N>epochs`) and its planners (`nnUNetPlannerResEncM`), and
they read its output folders, all of which can change between versions.

Check the environment on a GPU node:

```bash
conda activate maskseg
python -c "import torch, nnunetv2, SimpleITK, scipy, mrcfile; print(torch.__version__, torch.cuda.is_available())"
which nnUNetv2_train nnUNetv2_predict
```

## 2. The launcher

A launcher is a script that runs its arguments inside the environment. For
example `scripts/maskseg.sh`, with the path of your conda:

```bash
#!/bin/bash
# Launcher of the 'maskseg' conda env (nnU-Net v2, PyTorch) for the
# emw-mask-train / emw-mask-predict jobs
source /path/to/miniforge3/etc/profile.d/conda.sh
conda activate maskseg

"$@"
```

Make it executable (`chmod +x scripts/maskseg.sh`) and check it:

```bash
scripts/maskseg.sh python -c "import nnunetv2; print('ok')"
```

## 3. Register it in EMWRAP_CONFIG

Add the `MASKSEG` program to the programs of `EMWRAP_CONFIG`, next to the
other launchers:

```json
"MASKSEG": {"launcher": "$SCRIPTS/maskseg.sh"}
```

A job can also use another launcher, set in the *MaskSeg* field of its form.
When that field is empty, the job uses the `MASKSEG` launcher of
`EMWRAP_CONFIG`.

## 4. Notes

- **No nnU-Net setup.** Each job keeps nnU-Net's folders (`nnUNet_raw`,
  `nnUNet_preprocessed`, `nnUNet_results`) in its job folder and sets their
  variables, and `nnUNet_n_proc_DA` (the *Threads* of the form), itself. Do
  not set them in the launcher.
- **GPUs.** Training and prediction need a GPU: run the jobs on a GPU queue.
  Each fold trains on one GPU, and the job uses the GPUs the queue gives it
  (`CUDA_VISIBLE_DEVICES`).
- **Tests.** `emwrap/tests/test_maskseg.py` has the tests of the jobs (they
  need emwrap) and of `worker.py` (they need scipy, SimpleITK and mrcfile),
  each skipped without its packages:
  - jobs, in the emwrap environment:
    `python -m unittest emwrap.tests.test_maskseg`
  - `worker.py`, in the `maskseg` environment (the file itself, not the
    `emwrap.tests` package, which imports emwrap):
    `scripts/maskseg.sh python emwrap/tests/test_maskseg.py`
- **Logs.** Each command logs to `logs/<step>.log` in the job folder. A failing
  step stops the job, which shows the end of that log.
