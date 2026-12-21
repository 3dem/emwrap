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

""" Wizard of emw-extract-coordinates (see emwrap.base.wizards): how many
coordinates a cut-off gives, from the score maps of a picking job. """

import os

from .score_maps import (PickingJob, ScoreMapError, FLOOR_FALSE_POSITIVES, PYTOM, PYTME,
                         choice_bool,
                         candidates, loaded_candidates, counts_curve, score_curve,
                         tomogram_count, job_dir_of, job_particle_scores,
                         used_settings)
from .wizards import Wizard, WizardAdaptor, WizardError, to_float, to_int

# Particles of the selected tomogram sent to be drawn over it
MAX_SHOWN = 20000
# Among the params a host opens the wizard with (not one of the job): the
# names of the tomograms of the input to show, with spaces between them
TOMOGRAMS_PARAM = 'tomo_names'


class ExtractCoordinatesWizard(Wizard):
    """ The cut-off of the coordinates extracted from the score maps of a
    template matching job (emw-pytom, emw-pytme): how the number of
    particles changes with it, in each tomogram and in the whole set.

    The peaks of a tomogram are found once from its score map (seconds per
    tomogram, emwrap.base.score_maps.candidates, kept in the project), as
    its program finds them; the counts of any cut-off then come from that
    list. The UI asks for the tomograms not analysed yet one at a time
    (preview with 'analyse'), so the counts are those of the tomograms
    analysed so far.

    The cut-off is given one way or the other: a number of false positives
    per tomogram (each tomogram then has its own score cut-off, from the
    noise of its score map) or a score (the same in every tomogram); the
    counts of a tomogram tell both (tomogram_count: cutoff, falsePositives).
    The particle diameter can also be changed: it gives other peaks, so the
    tomograms are analysed again for it (each list is kept).

    Inputs (from the adaptor):
        coordinates: the coordinates of the picking job, of an
            emw-extract-coordinates job or of a subset of them (required)
        tomograms: names of the tomograms of the input to show (a list, or
            a text with spaces); empty: all of them
        false_positives, min_score: the cut-off
        max_particles: maximum number of particles per tomogram
        diameter: particle diameter (A)
        min_distance, boundary_distance, mask_edges: how the peaks are
            found (pyTME; they are not changed here)
        Empty values are those of the picking job; an empty cut-off is
        the one of the job of the input coordinates: the one its particles
        show when they go under the cut-off of its params
        (score_maps.used_cutoff, e.g. a cut-off set by the launcher of the
        program), so the wizard starts with the particles of the input.

    Data: program, label, job (the picking job), input (the job of the
        coordinates), peaks (the settings of the peaks), jobDiameter (the
        particle diameter of the picking job), distanceFixed (pyTME with a
        distance between peaks given: the diameter does not change them),
        jobCutoff (the cut-off of the job of the input coordinates:
        false_positives, min_score, max_particles; 'about': it is the one
        its particles show and 'params': the text of the one of its params,
        that they do not follow), floorFalsePositives,
        tomograms: those of the input coordinates (of the 'tomograms'
        asked for), in the order of the picking job, each one {kind:
        'tomogram' (the host adds the request of its viewer pane), name,
        path, mask, picks (of the input coordinates), analysed, scores (it
        has a score map)}.
    Preview (outputs: the cut-off values, particle_diameter and,
        optionally, 'analyse': names of tomograms to analyse now,
        'tomogram': the one shown): counts ({name: tomogram_count}) of the
        tomograms analysed for that diameter, total, analysed, diameter,
        curve and scoreCurve (counts_curve, score_curve of those
        tomograms), and 'shown': {name, diameter, x, y, z, score
        (decreasing), count} of the tomogram shown.
    Outputs (from the UI): false_positives or min_score (the other one
        None), max_particles, particle_diameter (and 'program', for the
        adaptor).
    """
    ui = 'ExtractCoordinatesWizard'
    label = 'Score cut-off'
    preview_on_open = True

    def _job(self, inputs):
        coordinates = str(inputs.get('coordinates') or '').strip()
        if not coordinates:
            raise WizardError("Select the input coordinates (of a template matching "
                              "job) before opening the wizard.")
        if not os.path.exists(self.join(coordinates)):
            raise WizardError(f"The input coordinates were not found: {coordinates}")
        try:
            job = PickingJob.fromCoordinates(self.project, coordinates)
            job.tomograms()
        except ScoreMapError as e:
            raise WizardError(str(e))
        return job, job_dir_of(self.project, coordinates)

    @staticmethod
    def _overrides(values):
        return {k: values.get(k) for k in (
            'diameter', 'max_particles', 'false_positives', 'min_score',
            'min_distance', 'boundary_distance', 'mask_edges')}

    def _settings(self, job, values):
        settings = job.settings(self._overrides(values))
        if errors := settings.validate():
            raise WizardError(errors)
        return settings

    def _inputPicks(self, job, inputDir):
        """ {tomoName: number of particles} of the input coordinates: of
        its tomograms (fewer than those of the picking job in a subset),
        with the particles it has in each one. """
        if inputDir == job.jobDir:
            return {t['name']: t['picks'] for t in job.tomograms()}
        from emtools.metadata import StarFile
        star = self.join(os.path.join(inputDir, 'tomograms.star'))
        if not os.path.exists(star):
            return {t['name']: 0 for t in job.tomograms()}
        picks = {}
        for row in StarFile.getTableFromFile('global', star, guessType=False):
            if row is not None:
                picks[row.rlnTomoName] = int(float(getattr(row, 'rlnParticleNumber', 0) or 0))
        # A subset of the particles keeps the counts of its input
        if PickingJob.extractionJobDir(self.project, inputDir) != inputDir:
            try:
                scores = job_particle_scores(self.project, inputDir)
                picks = {name: len(scores.get(name, ())) for name in picks}
            except Exception:
                pass  # e.g. particles without their scores
        return picks

    @staticmethod
    def _names(value):
        """ The tomogram names asked for (a list or a text), None: all. """
        if isinstance(value, str):
            value = value.split()
        names = {str(v).strip() for v in (value or []) if str(v).strip()}
        return names or None

    def prepare(self, inputs):
        job, inputDir = self._job(inputs)
        settings = self._settings(job, inputs)
        picks = self._inputPicks(job, inputDir)
        asked = self._names(inputs.get('tomograms'))
        if asked is not None and not asked & set(picks):
            raise WizardError(f"None of the tomograms asked for is in {inputDir}.")
        tomograms, missing = [], []
        for t in job.tomograms():
            if t['name'] not in picks or (asked is not None and t['name'] not in asked):
                continue
            scores = job.hasScores(t['name'])
            if not scores:
                missing.append(t['name'])
            tomograms.append({
                'kind': 'tomogram', 'name': t['name'], 'path': t['tomogram'],
                'mask': t['mask'] if settings.apply_mask else None,
                'coordinates': None,
                'picks': picks.get(t['name'], 0), 'scores': scores,
                'analysed': scores and loaded_candidates(job, t['name'], settings) is not None,
            })
        if not tomograms:
            raise WizardError(f"None of the tomograms of {inputDir} is in "
                              f"{job.jobDir}/tomograms.star.")
        if len(missing) == len(tomograms):
            raise WizardError(
                f"The score maps of {job.jobDir} were not found (Coordinates/"
                f"*_{'scores.mrc' if job.program == 'pytom' else 'match.pickle'}): "
                "the coordinates can not be extracted again.")
        jobSettings = job.settings()
        # The cut-off of the input coordinates: the wizard starts there
        # unless another one is given
        recorded = job.settingsOf(inputDir)
        inputSettings, used = used_settings(job, inputDir)
        if not any(str(inputs.get(k) or '').strip() for k in PickingJob.CUTOFF_KEYS):
            settings.false_positives = inputSettings.false_positives
            settings.min_score = inputSettings.min_score
        jobCutoff = {'false_positives': inputSettings.false_positives,
                     'min_score': inputSettings.min_score,
                     'max_particles': inputSettings.max_particles}
        if used:
            jobCutoff.update(about=True, params=recorded.cutoffText(),
                             false_positives=used.get('false_positives'),
                             min_score=used.get('min_score'))
        return {
            'inputs': {
                'false_positives': settings.false_positives,
                'min_score': settings.min_score,
                'max_particles': settings.max_particles,
                # As given in the form (empty: the one of the picking job)
                'particle_diameter': to_float(inputs.get('diameter')),
            },
            'data': {
                'program': job.program, 'label': job.label, 'job': job.jobDir,
                'input': inputDir,
                'peaks': {k: getattr(settings, k) for k in (
                    'diameter', 'min_distance', 'boundary_distance', 'mask_edges',
                    'apply_mask')},
                'jobDiameter': jobSettings.diameter,
                'distanceFixed': bool(job.program == PYTME and settings.min_distance),
                'jobCutoff': jobCutoff,
                'floorFalsePositives': FLOOR_FALSE_POSITIVES,
                'tomograms': tomograms,
            },
            # The tomograms without a score map are marked in the list
            'warnings': [],
        }

    def _values(self, outputs, prepared):
        """ The values of the UI: the cut-off, the maximum number of
        particles and the particle diameter (None: empty). """
        fp = to_float(outputs.get('false_positives'))
        score = to_float(outputs.get('min_score'))
        n = to_int(outputs.get('max_particles'))
        diameter = to_float(outputs.get('particle_diameter'))
        errors = []
        if diameter is not None and not diameter > 0:
            errors.append("The particle diameter should be a positive number.")
        if fp is not None and not fp > 0:
            errors.append("The number of false positives should be positive.")
        if score is not None and score < 0:
            errors.append("The score cut-off should not be negative.")
        if n is not None and n < 1:
            errors.append("The maximum number of particles should be at least 1.")
        if errors:
            raise WizardError(errors)
        return {'false_positives': fp, 'min_score': score, 'max_particles': n,
                'particle_diameter': diameter}

    def preview(self, outputs, prepared):
        data = prepared['data']
        try:
            job = PickingJob(self.project, data['job'])
        except ScoreMapError as e:
            raise WizardError(str(e))
        values = self._values(outputs, prepared)
        peaks = dict(data['peaks'])
        # The diameter of the UI (empty: the one of the picking job, as the
        # job will take it)
        peaks['diameter'] = values['particle_diameter'] or data.get('jobDiameter')
        # The cut-off of the UI, as it is (an empty value is no value)
        settings = job.settings(peaks)
        if errors := settings.validate():
            raise WizardError(errors)
        settings.false_positives = values['false_positives']
        settings.min_score = values['min_score']
        settings.max_particles = values['max_particles'] or settings.max_particles

        names = [t['name'] for t in data['tomograms'] if t['scores']]
        warnings = []
        for name in outputs.get('analyse') or []:
            if name in names:
                # Whatever fails in one tomogram (its score map, its mask)
                # is a warning: the others are still counted
                try:
                    candidates(job, name, settings)
                except Exception as e:
                    warnings.append(f"{name}: {str(e) or type(e).__name__}")

        found = {}
        for name in names:
            c = loaded_candidates(job, name, settings)
            if c is not None:
                found[name] = c
        counts = {name: tomogram_count(c, settings) for name, c in found.items()}
        result = {
            'counts': counts,
            'total': sum(c['count'] for c in counts.values()),
            'analysed': len(found),
            'diameter': settings.diameter,
            'curve': counts_curve(list(found.values()), settings),
            'scoreCurve': score_curve(list(found.values()), settings),
        }
        shown = outputs.get('tomogram')
        if shown in found:
            c = found[shown]
            n = min(len(c), MAX_SHOWN)
            result['shown'] = {
                'name': shown, 'diameter': settings.diameter,
                'x': c.xyz[:n, 0].tolist(), 'y': c.xyz[:n, 1].tolist(),
                'z': c.xyz[:n, 2].tolist(),
                'score': [round(float(v), 5) for v in c.scores[:n]],
                'count': counts[shown]['count'],
            }
        return {'data': result, 'warnings': warnings}

    def finalize(self, outputs, prepared):
        values = self._values(outputs, prepared)
        # Without both, the job would use the cut-off of the picking job,
        # not what the wizard showed
        if values['false_positives'] is None and values['min_score'] is None:
            raise WizardError("Give the number of false positives or the score "
                              "cut-off (a score of 0 is no cut-off).")
        values['program'] = prepared['data']['program']
        return {'outputs': values, 'warnings': []}


class ExtractCoordinatesAdaptor(WizardAdaptor):
    """ emw-extract-coordinates <-> ExtractCoordinatesWizard """
    wizard = ExtractCoordinatesWizard

    def toWizard(self, params):
        return {
            'coordinates': params.get('input_coordinates'),
            # Not a param of the job: the tomograms of the input a host
            # opens the wizard for (e.g. those selected in a table)
            'tomograms': params.get(TOMOGRAMS_PARAM),
            'diameter': params.get('particle_diameter'),
            'max_particles': params.get('max_particles'),
            'false_positives': params.get('false_positives'),
            'min_score': params.get('min_score'),
            'min_distance': params.get('pytme.min_distance'),
            'boundary_distance': params.get('pytme.boundary_distance'),
            'mask_edges': choice_bool(params.get('pytme.mask_edges')),
        }

    def fromWizard(self, outputs, params):
        def _value(v):
            return '' if v is None else f'{v:g}'

        values = {
            'false_positives': _value(outputs['false_positives']),
            'min_score': _value(outputs['min_score']),
            'max_particles': _value(outputs['max_particles']),
            'particle_diameter': _value(outputs.get('particle_diameter')),
        }
        # PyTom's extraction does not start in a node without a GPU (see
        # extract_coordinates.NO_GPU_ERROR)
        if outputs.get('program') == PYTOM and not str(params.get('gpus') or '').strip():
            values['gpus'] = '1'
        return values
