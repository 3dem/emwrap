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

""" Extract coordinates again from the score maps of a template matching
job (emw-extract-coordinates), with another cut-off or particle diameter,
without repeating the matching. The particles are taken inside the masks of
the tomograms of the picking job if it searched only inside them (not the
masks of the input, e.g. of a subset made with other masks; to filter a set
with other masks: emw-apply-mask, emw-subset-particles).

The input is the coordinates (optimisation_set.star) of an emw-pytom or
emw-pytme job, of another emw-extract-coordinates job or of a subset of one
of them (emw-subset-particles): then the score maps are those of the picking
job the coordinates come from, and the tomograms those of the input (e.g.
the ones of a subset). The program is recognised from
the picking job, and its own extraction is run on the score map of each
tomogram, as the picking job does after the matching:

    emw-pytom: pytom_extract_candidates.py, on <tsName>_job.json with
        <tsName>_scores.mrc and <tsName>_angles.mrc.
    emw-pytme: 'pytme postprocess' (or 'postprocess' of pyTME 0.3.3), on
        <tsName>_match.pickle.

The params left empty are those of the picking job (particle diameter,
maximum number of particles, cut-off, distances). A cut-off given here (a
number of false positives and / or a score) replaces the one of the picking
job; without one, the cut-off is the one the picking job ran with: the one
of its params or, when its particles go under it (e.g. a cut-off set by the
launcher of the program), the one they show (score_maps.used_cutoff). The
launcher is the one of the picking job unless given.

Outputs, as the picking jobs (see PickingPipeline): tomograms.star,
particles.star, optimisation_set.star and the per-tomogram STAR files in
Coordinates/. The score maps are not copied: they stay in the picking job,
that must be kept.
"""

import json
import os

from emtools.utils import Color, FolderManager

from .picking_pipeline import PickingPipeline
from .score_maps import (PickingJob, ScoreMapError, PYTOM, PYTME, choice_bool,
                         job_dir_of, pytme_pickle_args, rewrite_pytme_pickle,
                         used_settings)
from .wizards import to_bool, to_int


class _Extractor:
    """ Extracts the coordinates of one tomogram (a batch) from its score
    map of the picking job, with the program of that job. """

    def __init__(self, pipeline, acq, subargs):
        self.pipeline = pipeline
        self.acq = acq
        self.subargs = subargs

    def process_batch(self, batch, launcher=None):
        batch.create()
        batch.mkdir('output')
        if self.pipeline.picking.program == PYTOM:
            self._pytom(batch, launcher)
        else:
            self._pytme(batch, launcher)

    # ---- PyTom -----------------------------------------------------------
    def _pytom(self, batch, launcher):
        """ pytom_extract_candidates.py reads the job json and, from its
        'output_dir', the maps named after the tomogram file: the json is
        written in the batch (with full paths) next to links to the maps. """
        from emwrap.pytom.pytom import PyTom

        p = self.pipeline
        picking = p.picking
        tsName = batch['tsName']
        jsonFile = p.projectFile(picking.coordsFile(tsName, 'job.json'))
        with open(jsonFile) as f:
            info = json.load(f)

        for key in ('tomogram', 'template', 'mask'):
            if info.get(key):
                info[key] = p.projectFile(info[key])
            if not info.get(key) or not os.path.exists(info[key]):
                raise Exception(f"The {key} of the PyTom job was not found: "
                                f"{info.get(key)}")
        # The mask is given in the command (or ignored), not from the json
        info['tomogram_mask'] = None
        outputDir = os.path.abspath(batch.join('output'))
        info['output_dir'] = outputDir
        tomoId = os.path.splitext(os.path.basename(info['tomogram']))[0]
        for suffix in ('scores.mrc', 'angles.mrc'):
            src = p.projectFile(picking.coordsFile(tsName, suffix))
            if not os.path.exists(src):
                raise Exception(f"The PyTom {suffix} of {tsName} was not found: {src}")
            os.symlink(os.path.abspath(src),
                       os.path.join(outputDir, f'{tomoId}_{suffix}'))
        with open(os.path.join(outputDir, f'{tomoId}_job.json'), 'w') as f:
            json.dump(info, f, indent=4)

        extraArgs = {}
        if mask := batch.get('tomogram_mask', None):
            extraArgs['--tomogram-mask'] = batch.link(mask, absolute=True)
        else:
            extraArgs['--ignore_tomogram_mask'] = ''
        picker = PyTom(self.acq, {'pytom': {}, 'pytom_extract': self.subargs})
        try:
            picker.extract(batch, launcher, f'output/{tomoId}_job.json', extraArgs)
        except Exception:
            if self._noCudaDevice(batch):
                raise Exception(NO_GPU_ERROR)
            raise

    @staticmethod
    def _noCudaDevice(batch):
        """ True if the program stopped because the node has no GPU. """
        try:
            with open(batch.join('batch.log'), errors='replace') as f:
                return 'no CUDA-capable device' in f.read()
        except OSError:
            return False

    # ---- pyTME -----------------------------------------------------------
    def _pytme(self, batch, launcher):
        from emwrap.pytme.pytme import PyTME

        p = self.pipeline
        tsName = batch['tsName']
        src = p.projectFile(p.picking.scoreFile(tsName))
        if not os.path.exists(src):
            raise Exception(f"The pyTME scores of {tsName} were not found: {src}")
        pickleFn = self._pytmePickle(batch, launcher, os.path.abspath(src))
        tomoMask = None
        if mask := batch.get('tomogram_mask', None):
            tomoMask = batch.link(mask, absolute=True)
        picker = PyTME(self.acq, {'pytme': {}, 'pytme_postprocess': self.subargs})
        picker.postprocess(batch, launcher, pickleFn, tomoMask)

    def _pytmePickle(self, batch, launcher, src):
        """ The pickle for 'pytme postprocess', in the batch folder: a link
        to the one of the picking job if the template and mask it was
        matched with are still where it says (the batch folder of the
        picking job, in its tmp), else a copy that points to those of the
        picking job params. pyTME reads them to know the template box. """
        from emwrap.pytme.pytme import PyTME

        p = self.pipeline
        name = os.path.basename(src)
        args = pytme_pickle_args(src)
        stored = [getattr(args, k, None) for k in ('template', 'template_mask')]
        if args is None or all(not f or os.path.exists(f) for f in stored):
            return batch.link(src, absolute=True)

        params = p.picking.params
        template = params.get('pytme.template')
        mask = params.get('pytme.template-mask') or None
        if not template or not os.path.exists(p.projectFile(template)):
            raise Exception(f"The template of the pyTME job was not found: {template}")
        template = batch.link(p.projectFile(template), absolute=True)
        mask = batch.link(p.projectFile(mask), absolute=True) if mask else None
        if str(stored[0] or '').endswith('_pad.mrc'):
            # Matched with the padded template (pyTME 0.3.3, see _padTemplate)
            template, mask = PyTME(self.acq, {})._padTemplate(batch, template, mask)
        batch.log(f"The template of the matching is not in {stored[0]} any more, "
                  f"copying the scores to point to {template}")
        rewrite_pytme_pickle(
            src, batch.join(name),
            template=os.path.abspath(batch.join(template)),
            template_mask=os.path.abspath(batch.join(mask)) if mask else None)
        return name


# pytom-match-pick imports cupy and voltools, which fail in a node without
# a GPU, also for the extraction (that runs in the CPU)
NO_GPU_ERROR = ("pytom_extract_candidates.py does not start in a node without "
                "a GPU (although the extraction runs in the CPU): set 'GPUs' "
                "to 1 and run the job in a queue with GPUs.")


class ExtractCoordinatesPipeline(PickingPipeline):
    """ emw-extract-coordinates: the coordinates of the tomograms of a
    picking job, extracted again from its score maps (see the module doc).
    One tomogram per batch and 'threads' of them at a time. No GPU is used,
    but PyTom needs one in the node to start (see NO_GPU_ERROR). """
    name = 'emw-extract-coordinates'
    LABEL = 'Extract coordinates'
    # What the extraction of each program also writes (PyTom: the particles
    # with the tophat filter and the plot of its fit; pyTME: the orientations)
    OPTIONAL_SUFFICES = ['particles_tophat.star', 'extraction_graph.svg',
                         'orientations.tsv']

    def __init__(self, args, output):
        args = dict(args)
        project = FolderManager(args.get('working_dir', os.getcwd()))
        coordinates = (args.get('input_coordinates') or '').strip()
        try:
            self.picking = PickingJob.fromCoordinates(project, coordinates)
            tomoStar = os.path.join(self.picking.jobDir, 'tomograms.star')
            self.picking.tomograms()
            # The tomograms of the input: fewer than those of the picking
            # job when it is a subset
            inputStar = os.path.join(job_dir_of(project, coordinates), 'tomograms.star')
            if os.path.exists(project.join(inputStar)):
                tomoStar = inputStar
        except ScoreMapError as e:
            raise Exception(f"emw-extract-coordinates: {e}")
        self.PROGRAM = 'PYTOM' if self.picking.program == PYTOM else 'PYTME'
        self.LABEL = f'{self.picking.label} extraction'
        self.MASKS_OF = f'the tomograms of {self.picking.jobDir}'
        self.inputCoordinates = coordinates

        args['input_tomograms'] = tomoStar
        # Inside the masks of the tomograms if the picking job searched only
        # inside them: the masks of that job (_inputMask), not those of the
        # input (other masks: emw-apply-mask, emw-subset-particles)
        args['apply_mask'] = self.picking.applyMask
        # GPUs are only reserved for PyTom to start (see NO_GPU_ERROR), the
        # processing threads are those of 'cpus'
        args['gpus'] = (args.get('gpus') or '') if self.picking.program == PYTOM else ''
        # The picking job has finished: no need to wait for more tomograms
        args.setdefault('wait.timeout', 1)
        args.setdefault('wait.sleep', 1)
        if not args.get('launcher'):
            args['launcher'] = self.picking.params.get('launcher') or ''
        PickingPipeline.__init__(self, args, output)
        self.threads = max(1, to_int(args.get('cpus')) or 1)
        self.settings = self.picking.settings({
            'diameter': args.get('particle_diameter'),
            'max_particles': args.get('max_particles'),
            'false_positives': args.get('false_positives'),
            'min_score': args.get('min_score'),
            'min_distance': args.get('pytme.min_distance'),
            'boundary_distance': args.get('pytme.boundary_distance'),
            'mask_edges': choice_bool(args.get('pytme.mask_edges')),
            'apply_mask': self.applyMask,
        })
        if errors := self.settings.validate():
            raise Exception(f"emw-extract-coordinates: {' '.join(errors)}")
        # Without a cut-off: the one the picking job ran with, that its
        # particles show when it is not the one of its params
        self.cutoffFromParticles, self.cutoffError = False, None
        if not any(str(args.get(k) or '').strip() for k in PickingJob.CUTOFF_KEYS):
            # (the job finds the peaks of the tomograms whose noise is not
            # known yet, so the answer does not depend on what was looked
            # at before in the wizard)
            if self.picking.program == PYTME:
                self.log("Checking the cut-off the particles of the picking job show "
                         "(the score maps not read yet are read, some seconds each).")
            try:
                used = used_settings(self.picking, self.picking.jobDir, compute=True)[1]
            except Exception as e:
                used, self.cutoffError = None, str(e)
            if used:
                self.settings.false_positives = used.get('false_positives')
                self.settings.min_score = used.get('min_score')
                self.cutoffFromParticles = True
        self.subargs = self._subargs(args)

    @staticmethod
    def _choice(value):
        """ The value of a select with 'As the picking job' (None). """
        value = str(value or '').strip()
        return None if value.lower() in ('', 'job') else value

    def _subargs(self, args):
        """ The settings as the params of the extraction of the program
        ('pytom_extract' of emw-pytom, 'pytme_postprocess' of emw-pytme). """
        s = self.settings
        if self.picking.program == PYTOM:
            return {
                'n': s.max_particles,
                'particle-diameter': s.diameter,
                'cut-off': s.min_score,
                'number-of-false-positives': s.false_positives,
                'tophat-filter': to_bool(args.get('pytom.tophat_filter', False)),
                'tophat-connectivity': to_int(args.get('pytom.tophat_connectivity')) or 1,
            }
        if not s.max_particles:
            raise Exception("emw-extract-coordinates: give the maximum number "
                            "of particles.")
        return {
            'particle-diameter': s.diameter,
            'num-peaks': s.max_particles,
            'min-distance': s.min_distance,
            'min-boundary-distance': s.boundary_distance,
            'mask-edges': s.mask_edges,
            'min-score': s.min_score,
            'n-false-positives': s.false_positives,
            'peak-caller': (self._choice(args.get('pytme.peak_caller'))
                            or self.picking.params.get('pytme_postprocess.peak-caller')
                            or 'PeakCallerMaximumFilter'),
        }

    def _gpuGroups(self):
        """ One processing thread per tomogram at a time, none uses GPUs. """
        return [[] for _ in range(self.threads)]

    def _createPicker(self, args, gpu):
        return _Extractor(self, self.acq, dict(self.subargs))

    def _coordinateValues(self, coord):
        if self.picking.program == PYTME:
            values = {c: getattr(coord, c) for c in self.PARTICLES_COLUMNS
                      if c != 'rlnLCCmax'}
            values['rlnLCCmax'] = coord.pytmeScore
            return values
        return PickingPipeline._coordinateValues(self, coord)

    def _inputMask(self, row):
        """ The mask the picking job searched the tomogram in: its score
        map only has scores there, and the wizard counts the particles
        inside it. Not the one of the input row: a subset made with other
        masks (emw-apply-mask, emw-subset-particles) has those in its
        tomograms.star. """
        return self.picking.tomogram(row.rlnTomoName)['mask']

    def prerun(self):
        s = self.settings
        self.log(f"Coordinates: {Color.bold(self.inputCoordinates)} "
                 f"(tomograms: {self.inTomoStar})")
        self.log(f"Score maps: {Color.bold(self.picking.jobDir)} "
                 f"({self.picking.jobType}, {Color.green(self.picking.label)})")
        source = (" (the one the particles of the picking job show, not the one "
                  "of its params)" if self.cutoffFromParticles else "")
        self.log(f"Cut-off: {Color.green(s.cutoffText())}{source}; particle "
                 f"diameter: {s.diameter:g} A; at most {s.max_particles} particles "
                 f"per tomogram; {self.threads} threads")
        if self.cutoffError:
            self.log(Color.warn("The cut-off the particles of the picking job show "
                                f"could not be checked ({self.cutoffError}): using "
                                "the one of its params."))
        self.info['summary'] = {
            'picking_job': self.picking.jobDir, 'program': self.picking.program,
            'settings': s.asDict()}
        PickingPipeline.prerun(self)


if __name__ == '__main__':
    ExtractCoordinatesPipeline.main()
