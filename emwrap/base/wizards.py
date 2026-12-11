# **************************************************************************
# *
# * Authors:     J.M. de la Rosa Trevin (delarosatrevin@gmail.com)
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

""" Wizards: interactive helpers that set some parameters of a job form.

A wizard has three parts (see docs/wizards.md):

  - Wizard: the tool-agnostic logic. prepare() validates the inputs and
    resolves the data shown in the UI when the wizard is opened, finalize()
    validates the values selected by the user when OK is pressed, and the
    optional preview() computes new data for the values being selected
    (e.g. a tentative mask). Its 'ui' names the emflow component that
    renders it.
  - WizardAdaptor: maps the params of a given job type to the wizard
    inputs (toWizard) and the wizard outputs back to params (fromWizard).
  - The 'wizards' entry of the job form JSON, that tells which adaptor to
    use and which params show the wizard button.

Wizards never save or run the job: OK only returns new values for some
form params, the user still saves or launches the job.
"""

import importlib
import os

import numpy as np

from emtools.metadata import StarFile, RelionStar

from .config import ProcessingConfig
from .job_form import JobValidationError


class WizardError(JobValidationError):
    """ Raised by wizards and adaptors when they can not run, e.g. a missing
    input. The errors are shown to the user and the wizard is not opened. """


def to_float(value):
    """ Return value as float, or None if empty or not a number. """
    try:
        return None if value is None or str(value).strip() == '' else float(value)
    except (TypeError, ValueError):
        return None


def to_int(value):
    """ Return value as int (rounded), or None if empty or not a number. """
    v = to_float(value)
    return None if v is None else int(round(v))


def to_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ('yes', 'true', '1')


class Wizard:
    """ Base class of the wizards. """
    ui = None  # Name of the emflow component that renders the wizard
    label = ''
    # The data of preview() for the first values is sent when it opens
    preview_on_open = False

    def __init__(self, project):
        """ project: the ProjectManager (or any FolderManager) of the job,
        relative paths of the params are resolved from its path. """
        self.project = project

    def join(self, path):
        return path if os.path.isabs(path) else self.project.join(path)

    def prepare(self, inputs):
        """ Validate the inputs and resolve the data needed by the UI.
        Raise WizardError if the wizard can not run.

        Return a dict with:
            inputs: initial values of the editable fields
            data: read-only values (e.g. the input pixel size)
            warnings: list of messages shown in the dialog
        """
        return {'inputs': inputs, 'data': {}, 'warnings': []}

    def preview(self, outputs, prepared):
        """ Compute data for the values being selected in the UI (outputs),
        while the wizard is open; prepared is the result of prepare().
        Raise WizardError if the values are not valid.

        Return a dict with:
            data: values merged into the data of the UI
            warnings: list of messages
        """
        raise WizardError(f"The wizard '{self.label}' has no preview.")

    def finalize(self, outputs, prepared):
        """ Validate the values selected in the UI when OK is pressed.
        prepared is the result of prepare() for the current form params,
        computed again on the server so read-only values are not taken
        from the client. Raise WizardError if the values are not valid.

        Return a dict with:
            outputs: the validated values, passed to the adaptor
            warnings: list of messages
        """
        return {'outputs': outputs, 'warnings': []}


class WizardAdaptor:
    """ Maps the params of a job type from/to the inputs/outputs of a wizard.
    The same wizard can be used by different job types (e.g. Relion and
    Warp), each one with its own adaptor. """
    wizard = None  # Wizard subclass

    def __init__(self, project):
        self.project = project
        self.warnings = []

    def join(self, path):
        return path if os.path.isabs(path) else self.project.join(path)

    def toWizard(self, params):
        """ Return the wizard inputs from the form params. """
        raise NotImplementedError

    def fromWizard(self, outputs, params):
        """ Return {param_name: value} with the form params to update from
        the wizard outputs. Messages for the user can be added to
        self.warnings. """
        raise NotImplementedError


class Wizards:
    """ Find the wizards of the job forms and run them. """

    @classmethod
    def get_form_wizards(cls, jobForm):
        return (jobForm or {}).get('wizards', [])

    @classmethod
    def get_spec(cls, jobType, wizardId):
        for spec in cls.get_form_wizards(ProcessingConfig.get_job_form(jobType)):
            if spec['id'] == wizardId:
                return spec
        raise WizardError(f"Wizard '{wizardId}' is not defined "
                          f"for job type '{jobType}'.")

    @classmethod
    def get_adaptor(cls, spec, project):
        """ Instantiate the adaptor class from its full name in the spec,
        e.g. emwrap.warp.wizards.WarpExportParticlesAdaptor """
        moduleName, className = spec['adaptor'].rsplit('.', 1)
        adaptorClass = getattr(importlib.import_module(moduleName), className)
        return adaptorClass(project)

    @classmethod
    def tag_form(cls, formDef, jobForm):
        """ Mark the params of formDef that open a wizard with
        'wizard': <wizard id> and copy the wizards (without the adaptor)
        to formDef['wizards']. """
        wizards = cls.get_form_wizards(jobForm)
        if not wizards:
            return

        paramWizards = {}
        for spec in wizards:
            for name in spec.get('params', []):
                paramWizards[name] = spec['id']

        def _tag(params):
            for p in params:
                if p.get('name') in paramWizards:
                    p['wizard'] = paramWizards[p['name']]
                _tag(p.get('params', []))

        for section in formDef['sections']:
            _tag(section['params'])

        formDef['wizards'] = [{'id': s['id'],
                               'label': s.get('label', s['id']),
                               'params': s.get('params', [])}
                              for s in wizards]

    @classmethod
    def _prepare(cls, project, jobType, wizardId, params):
        spec = cls.get_spec(jobType, wizardId)
        adaptor = cls.get_adaptor(spec, project)
        wizard = adaptor.wizard(project)
        prepared = wizard.prepare(adaptor.toWizard(params or {}))
        return spec, adaptor, wizard, prepared

    @classmethod
    def open(cls, project, jobType, wizardId, params):
        """ Called when the user opens the wizard, with the current values
        of the form (not saved yet). """
        spec, adaptor, wizard, prepared = cls._prepare(
            project, jobType, wizardId, params)
        data = dict(prepared.get('data', {}))
        warnings = prepared.get('warnings', []) + adaptor.warnings
        if wizard.preview_on_open:
            preview = wizard.preview(prepared.get('inputs', {}), prepared)
            data.update(preview.get('data', {}))
            warnings += preview.get('warnings', [])
        return {
            'id': wizardId,
            'label': spec.get('label', wizard.label),
            'ui': wizard.ui,
            'inputs': prepared.get('inputs', {}),
            'data': data,
            'warnings': warnings
        }

    @classmethod
    def preview(cls, project, jobType, wizardId, params, outputs):
        """ Called while the wizard is open, with the values being selected
        (outputs): new data for the UI (see Wizard.preview). """
        spec, adaptor, wizard, prepared = cls._prepare(
            project, jobType, wizardId, params)
        result = wizard.preview(outputs or {}, prepared)
        return {
            'data': result.get('data', {}),
            'warnings': result.get('warnings', [])
        }

    @classmethod
    def apply(cls, project, jobType, wizardId, params, outputs):
        """ Called when the user presses OK. Return the form params to
        update; nothing is saved. """
        spec, adaptor, wizard, prepared = cls._prepare(
            project, jobType, wizardId, params)
        adaptor.warnings = []
        result = wizard.finalize(outputs or {}, prepared)
        newParams = adaptor.fromWizard(result['outputs'], params or {})
        return {
            'params': newParams,
            'warnings': result.get('warnings', []) + adaptor.warnings
        }


# ---------------------- Tomography helpers --------------------------------

def tomograms_from_optimisation_set(project, optimisationSet):
    """ Return the tomograms STAR file referenced by an optimisation set,
    or None if it is not an optimisation set or has no tomograms. """
    if not optimisationSet:
        return None
    path = optimisationSet if os.path.isabs(optimisationSet) else project.join(optimisationSet)
    if not RelionStar.isTomoOptimisationSet(path):
        return None
    row = RelionStar.readTomoOptimisationSet(path)[0]
    return getattr(row, 'rlnTomoTomogramsFile', None) or None


def read_tiltseries_pixel_size(path):
    """ Read the tilt-series pixel size from the global table of a
    tomograms STAR file. Return (pixel_size, count, warnings). """
    try:
        table = StarFile.getTableFromFile('global', path)
    except Exception as e:
        raise WizardError(f"Could not read the tomograms from {path}: {e}")

    if not table or not len(table):
        raise WizardError(f"There are no tomograms in {path}.")

    if 'rlnTomoTiltSeriesPixelSize' not in table.getColumnNames():
        raise WizardError(f"{path} has no column rlnTomoTiltSeriesPixelSize.")

    sizes = sorted({round(float(row.rlnTomoTiltSeriesPixelSize), 4)
                    for row in table})
    warnings = []
    if len(sizes) > 1:
        warnings.append(f"The tilt-series have different pixel sizes "
                        f"({', '.join(map(str, sizes))}), using {sizes[0]}.")
    return sizes[0], len(table), warnings


class ExportTomoParticlesWizard(Wizard):
    """ Box and pixel size of the tomography particles exported (extracted)
    from the tilt-series.

    The input pixel size is the tilt-series pixel size, read from the
    tomograms STAR file. The binning factor relates the input and output
    pixel sizes; the input and output box sizes are independent.

    Inputs (from the adaptor):
        tomograms: tomograms STAR file (required)
        in_box: input box size (px), or in_box_angst (A)
        out_angpix: output pixel size (A/px)
        out_box: output box size (px)
        diameter: particle diameter (A), optional; by default half of the
            input box. It is the reference circle of the UI.

    Outputs (from the UI):
        in_box, out_angpix, out_box, diameter (in_angpix comes from prepare())
    """
    ui = 'ExportTomoParticlesWizard'
    label = 'Particles box and pixel size'

    def prepare(self, inputs):
        tomograms = inputs.get('tomograms')
        if not tomograms:
            raise WizardError("Select the input tomograms (or an optimisation "
                              "set with tomograms) before opening the wizard.")
        path = self.join(tomograms)
        if not os.path.exists(path):
            raise WizardError(f"Input tomograms file not found: {tomograms}")

        inAngpix, count, warnings = read_tiltseries_pixel_size(path)

        outAngpix = to_float(inputs.get('out_angpix')) or inAngpix
        outBox = to_int(inputs.get('out_box'))
        inBox = to_int(inputs.get('in_box'))
        if not inBox and (inBoxAngst := to_float(inputs.get('in_box_angst'))):
            inBox = int(round(inBoxAngst / inAngpix))
        # Without one of the box sizes, take the same size in A
        if not inBox and outBox:
            inBox = int(round(outBox * outAngpix / inAngpix))
        if not outBox and inBox:
            outBox = int(round(inBox * inAngpix / outAngpix))

        diameter = to_float(inputs.get('diameter'))
        if not diameter or diameter <= 0:
            diameter = round(inBox * inAngpix / 2, 2) if inBox else None

        return {
            'inputs': {
                'in_box': inBox or 0,
                'out_angpix': outAngpix,
                'out_box': outBox or 0,
                'binning': round(outAngpix / inAngpix, 4),
                'diameter': diameter
            },
            'data': {
                'tomograms': tomograms,
                'tomograms_count': count,
                'in_angpix': inAngpix
            },
            'warnings': warnings
        }

    def finalize(self, outputs, prepared):
        inAngpix = prepared['data']['in_angpix']
        outAngpix = to_float(outputs.get('out_angpix'))
        inBox = to_int(outputs.get('in_box'))
        outBox = to_int(outputs.get('out_box'))
        diameter = to_float(outputs.get('diameter'))

        errors = []
        if not outAngpix or outAngpix <= 0:
            errors.append("The output pixel size should be a positive number.")
        if not inBox or inBox <= 0:
            errors.append("The input box size should be a positive integer.")
        if not outBox or outBox <= 0:
            errors.append("The output box size should be a positive integer.")
        if diameter is not None and diameter <= 0:
            errors.append("The particle diameter should be a positive number.")
        if errors:
            raise WizardError(errors)

        warnings = []
        if outAngpix < inAngpix:
            warnings.append("The output pixel size is smaller than the input "
                            "one, the particles will be upsampled.")
        for label, box in [('input', inBox), ('output', outBox)]:
            if box % 2:
                warnings.append(f"The {label} box size ({box} px) is odd.")

        return {
            'outputs': {
                'in_angpix': inAngpix,
                'in_box': inBox,
                'in_box_angst': round(inBox * inAngpix, 2),
                'out_angpix': outAngpix,
                'out_box': outBox,
                'out_box_angst': round(outBox * outAngpix, 2),
                'binning': round(outAngpix / inAngpix, 4),
                'diameter': diameter
            },
            'warnings': warnings
        }


# ---------------------- Volume helpers -------------------------------------

def read_volume_header(path):
    """ Dimensions [X, Y, Z] and voxel size (A, or None if unknown) of an
    MRC volume, from its header. """
    import mrcfile
    try:
        with mrcfile.mmap(path, mode='r', permissive=True) as mrc:
            shape = mrc.data.shape
            angpix = float(mrc.voxel_size.x)
    except Exception as e:
        raise WizardError(f"Could not read the volume {path}: {e}")
    if len(shape) < 3:
        raise WizardError(f"{path} is not a volume (dimensions: {shape}).")
    zdim, ydim, xdim = shape[-3:]
    return [int(xdim), int(ydim), int(zdim)], (angpix if angpix > 0 else None)


class VolumeMaskWizard(Wizard):
    """ Check the mask of a volume: a map (a mask file) or a sphere (its
    diameter). With a mask map, it takes precedence over the sphere.

    The volume and the mask are shown in emflow's VolumeViewer (Slices and
    3D volume). The data items with 'kind': 'volume' are the volumes to show;
    the host adds the request of their density ('density') to them.

    Inputs (from the adaptor):
        volume: the volume (required)
        mask: mask map, optional; on the same box as the volume
        diameter: diameter of the spherical mask (A), optional; by default
            80% of the box

    Outputs (from the UI):
        diameter (A), only changed with the spherical mask
    """
    ui = 'VolumeMaskWizard'
    label = 'Mask'

    def _volume(self, path, label):
        full = self.join(path)
        if not os.path.exists(full):
            raise WizardError(f"The {label} was not found: {path}")
        dims, angpix = read_volume_header(full)
        return {'kind': 'volume', 'path': path, 'dimensions': dims,
                'voxelSize': angpix}

    def prepare(self, inputs):
        if not inputs.get('volume'):
            raise WizardError("Select the input map before opening the wizard.")
        volume = self._volume(inputs['volume'], 'map')
        mask = self._volume(inputs['mask'], 'mask') if inputs.get('mask') else None
        if mask and mask['dimensions'] != volume['dimensions']:
            raise WizardError(
                f"The mask ({' x '.join(map(str, mask['dimensions']))}) and the "
                f"map ({' x '.join(map(str, volume['dimensions']))}) have "
                f"different dimensions.")

        angpix = volume['voxelSize']
        warnings = []
        if not angpix:
            warnings.append("The map has no pixel size in its header, "
                            "the diameter is shown only in pixels.")
        boxAngst = min(volume['dimensions']) * (angpix or 1)
        diameter = to_float(inputs.get('diameter'))
        if not diameter or diameter <= 0:
            diameter = round(0.8 * boxAngst, 2)
        if mask:
            warnings.append("The mask map is used, the spherical mask "
                            "(diameter) is not shown.")

        return {
            'inputs': {
                'mask_type': 'map' if mask else 'sphere',
                'diameter': diameter
            },
            'data': {
                'volume': volume,
                'mask': mask,
                'angpix': angpix,
                'box_angst': boxAngst
            },
            'warnings': warnings
        }

    def finalize(self, outputs, prepared):
        maskType = 'map' if prepared['data']['mask'] else 'sphere'
        diameter = to_float(outputs.get('diameter'))
        warnings = []
        if maskType == 'sphere':
            if not diameter or diameter <= 0:
                raise WizardError("The mask diameter should be a positive number.")
            boxAngst = prepared['data']['box_angst']
            if diameter > boxAngst:
                warnings.append(f"The mask diameter ({diameter:g} A) is larger "
                                f"than the box ({boxAngst:g} A).")
        else:
            diameter = prepared['inputs']['diameter']
        return {
            'outputs': {
                'mask_type': maskType,
                'mask': prepared['data']['mask'],
                'diameter': round(diameter, 2)
            },
            'warnings': warnings
        }


class MaskCreateWizard(Wizard):
    """ Parameters of a 3D mask created from a map (as relion_mask_create):
    lowpass, initial threshold, extend and soft edge, with a tentative mask
    computed with numpy (emwrap.base.volume_mask) on the map downscaled to
    about 100 px. The tentative mask is only a guide: it is coarser and its
    edges are approximate.

    Inputs (from the adaptor):
        volume: the input map (required)
        threshold: initial binarization threshold (map units)
        lowpass: lowpass (A) before the threshold (None or <= 0: none)
        extend: pixels to extend (negative: shrink) the binary mask
        soft_edge: width (px) of the soft edge
        invert: invert the mask
        angpix: pixel size (A) of the lowpass (None or <= 0: the header one)

    Outputs (from the UI): threshold, lowpass, extend, soft_edge, invert
    Preview data: mask (VolumeDensity of the tentative mask), mask_fraction
    """
    ui = 'MaskCreateWizard'
    label = 'Mask'
    preview_on_open = True

    def prepare(self, inputs):
        from .volume_mask import load_binned_map

        if not inputs.get('volume'):
            raise WizardError("Select the input volume before opening the wizard.")
        path = self.join(inputs['volume'])
        if not os.path.exists(path):
            raise WizardError(f"The input volume was not found: {inputs['volume']}")
        dims, headerAngpix = read_volume_header(path)
        try:
            binned = load_binned_map(path)
        except Exception as e:
            raise WizardError(f"Could not read the volume {inputs['volume']}: {e}")

        angpix = to_float(inputs.get('angpix'))
        angpix = angpix if angpix and angpix > 0 else headerAngpix
        warnings = []
        if not angpix:
            warnings.append("The volume has no pixel size, the lowpass is not "
                            "applied (set the pixel size).")
        values = binned.data
        lo, hi = (float(v) for v in np.percentile(values, [0.1, 99.9]))
        threshold = to_float(inputs.get('threshold'))
        if threshold is None:
            threshold = float(values.mean() + 3 * values.std())
        lowpass = to_float(inputs.get('lowpass'))

        return {
            'inputs': {
                'threshold': threshold,
                'lowpass': lowpass if lowpass and lowpass > 0 else None,
                'extend': to_int(inputs.get('extend')) or 0,
                'soft_edge': to_int(inputs.get('soft_edge')) or 0,
                'invert': to_bool(inputs.get('invert', False))
            },
            'data': {
                'volume': {'kind': 'volume', 'path': inputs['volume'],
                           'dimensions': dims, 'voxelSize': headerAngpix},
                'angpix': angpix,
                'binning': binned.binning,
                'value_range': [lo, hi],
                'value_stats': {'min': float(values.min()),
                                'max': float(values.max()),
                                'mean': float(values.mean()),
                                'std': float(values.std())}
            },
            'warnings': warnings
        }

    def _values(self, outputs):
        """ The validated values of the outputs. """
        threshold = to_float(outputs.get('threshold'))
        lowpass = to_float(outputs.get('lowpass'))
        extend = to_int(outputs.get('extend')) or 0
        softEdge = to_int(outputs.get('soft_edge')) or 0
        errors = []
        if threshold is None:
            errors.append("The initial threshold should be a number.")
        if softEdge < 0:
            errors.append("The soft edge width should not be negative.")
        if errors:
            raise WizardError(errors)
        return {
            'threshold': threshold,
            'lowpass': lowpass if lowpass and lowpass > 0 else None,
            'extend': extend,
            'soft_edge': softEdge,
            'invert': to_bool(outputs.get('invert', False))
        }

    def preview(self, outputs, prepared):
        from .volume_mask import load_binned_map, compute_mask, density_from_array

        values = self._values(outputs)
        data = prepared['data']
        binned = load_binned_map(self.join(data['volume']['path']))
        mask = compute_mask(binned, values['threshold'], values['lowpass'],
                            values['extend'], values['soft_edge'],
                            values['invert'], angpix=data['angpix'])
        fraction = float(mask.mean())
        warnings = []
        if fraction == 0:
            warnings.append("The mask is empty: lower the threshold.")
        elif fraction == 1:
            warnings.append("The mask covers the whole box: raise the threshold.")
        return {
            'data': {
                'mask': density_from_array(mask, binned.binning),
                'mask_fraction': round(fraction, 4)
            },
            'warnings': warnings
        }

    def finalize(self, outputs, prepared):
        return {'outputs': self._values(outputs), 'warnings': []}


def _shape_errors(e):
    """ The errors of a ValueError of emwrap.base.geometry_mask. """
    return e.args[0] if e.args and isinstance(e.args[0], list) else [str(e)]


class GeometryMaskWizard(Wizard):
    """ A binary mask made of geometric shapes (sphere, cylinder, box), each
    with its center, Euler angles and sizes in px (emwrap.base.geometry_mask),
    shown over the optional volume. The preview is the mask on the box
    downscaled to at most PREVIEW_SIZE px.

    Inputs (from the adaptor):
        volume: map, optional; gives the box and pixel size
        box: [X, Y, Z] box size (px), without volume
        angpix: pixel size (A), optional
        shapes: list of shapes (rows of geometry_mask.COLUMNS); without
            them the wizard starts with a sphere at the center of the box
        soft_edge: width (px) of the raised cosine soft edge (0: binary)

    Outputs (from the UI): shapes, soft_edge
    Preview data: mask (VolumeDensity), mask_fraction
    """
    ui = 'GeometryMaskWizard'
    label = 'Geometry mask'
    preview_on_open = True
    PREVIEW_SIZE = 128

    def prepare(self, inputs):
        from .geometry_mask import (mask_box, parse_shapes, parse_soft_edge,
                                    default_shape)

        try:
            dims, angpix = mask_box(self.project, inputs)
        except ValueError as e:
            raise WizardError(str(e))
        warnings = []
        try:
            shapes = parse_shapes(inputs.get('shapes'), dims)
        except ValueError as e:
            # Start from scratch, the user fixes the shapes in the wizard
            warnings += _shape_errors(e) + ["The shapes of the form are not "
                                            "valid, starting with a new one."]
            shapes = []
        try:
            softEdge = parse_soft_edge(inputs.get('soft_edge'))
        except ValueError as e:
            warnings += _shape_errors(e)
            softEdge = 0.0
        volume = inputs.get('volume')
        return {
            'inputs': {'shapes': shapes or [default_shape('sphere', dims)],
                       'soft_edge': softEdge},
            'data': {
                'volume': ({'kind': 'volume', 'path': volume, 'dimensions': dims,
                            'voxelSize': angpix} if volume else None),
                'dimensions': dims,
                'angpix': angpix,
                'binning': max(1, -(-max(dims) // self.PREVIEW_SIZE)),
                'defaults': {k: default_shape(k, dims) for k in ('sphere', 'cylinder', 'box')}
            },
            'warnings': warnings
        }

    def _values(self, outputs, prepared):
        """ The validated shapes and soft edge of the outputs. """
        from .geometry_mask import parse_shapes, parse_soft_edge
        errors = []
        try:
            shapes = parse_shapes(outputs.get('shapes'), prepared['data']['dimensions'])
            if not shapes:
                errors.append("Add at least one shape to the mask.")
        except ValueError as e:
            errors += _shape_errors(e)
        try:
            softEdge = parse_soft_edge(outputs.get('soft_edge'))
        except ValueError as e:
            errors += _shape_errors(e)
        if errors:
            raise WizardError(errors)
        return {'shapes': shapes, 'soft_edge': softEdge}

    def preview(self, outputs, prepared):
        from .geometry_mask import geometry_mask
        from .volume_mask import density_from_array

        values = self._values(outputs, prepared)
        f = prepared['data']['binning']
        mask = geometry_mask(values['shapes'], prepared['data']['dimensions'],
                             binning=f, soft_edge=values['soft_edge'])
        fraction = float(mask.mean())
        warnings = ["The mask is empty: the shapes are outside the box."] if fraction == 0 else []
        return {
            'data': {'mask': density_from_array(mask, f),
                     'mask_fraction': round(fraction, 4)},
            'warnings': warnings
        }

    def finalize(self, outputs, prepared):
        return {'outputs': self._values(outputs, prepared), 'warnings': []}


class GeometryMaskAdaptor(WizardAdaptor):
    """ emw-geometry-mask <-> GeometryMaskWizard. The shapes are the rows of
    the 'shapes' TableParam (a JSON list in the form values). """
    wizard = GeometryMaskWizard

    def toWizard(self, params):
        from .job_form import _parse_table_param_value
        shapes = params.get('shapes') or []
        if isinstance(shapes, str):
            try:
                shapes = _parse_table_param_value(shapes)
            except ValueError:
                shapes = []
        return {
            'volume': params.get('input_volume'),
            'box': [params.get(f'box_{a}') for a in 'xyz'],
            'angpix': params.get('angpix'),
            'soft_edge': params.get('soft_edge'),
            'shapes': shapes
        }

    def fromWizard(self, outputs, params):
        return {'shapes': outputs['shapes'], 'soft_edge': outputs['soft_edge']}


_HEADERS = {}  # {(path, mtime): (dims, angpix)} of the tomograms read


def _tomogram_header(path):
    """ read_volume_header of a tomogram, cached by file and time (the
    wizard reads them on every request). """
    key = (path, os.stat(path).st_mtime_ns)
    if key not in _HEADERS:
        _HEADERS[key] = read_volume_header(path)
    return _HEADERS[key]


def _read_confidence(folder):
    """ {tomoName: confidence} of the confidence.json of emw-maskseg in
    folder, or {}. """
    import json
    path = os.path.join(folder, 'confidence.json')
    try:
        with open(path) as f:
            return {c['tomo']: c for c in json.load(f) if isinstance(c, dict) and 'tomo' in c}
    except (OSError, ValueError):
        return {}


def tomogram_items(join, starPath, coordinates=None):
    """ The tomograms of a tomograms.star (full path) for a wizard that
    shows them one at a time (MaskDrawWizard, ManualPickWizard), in the
    order of the set: each one {'kind': 'tomogram' (the host adds the
    request of its viewer pane, 'pane'), 'name', 'path', 'mask': None,
    'dimensions' (X, Y, Z of its file), 'angpix', 'coordinates': a
    coordinates set whose particles the host shows over it, or None}.
    join: the full path of a project path. Also return the warnings (the
    tomograms that can not be shown are left out) and the input masks of
    the set, {tomoName: path} (emwTomoMask). """
    from .mask_draw import tomogram_rows, _Row

    rows, masks = tomogram_rows(starPath)
    tomograms, warnings = [], []
    for r in rows:
        name = r['rlnTomoName']
        try:
            tomo = RelionStar.getTomogram(r)
        except ValueError:
            warnings.append(f"{name}: no tomogram in the set, it is not shown.")
            continue
        full = join(tomo)
        if not os.path.exists(full):
            warnings.append(f"{name}: the tomogram was not found ({tomo}), it is not shown.")
            continue
        dims, headerAngpix = _tomogram_header(full)
        tomograms.append({
            'kind': 'tomogram', 'name': name, 'path': tomo, 'mask': None,
            'dimensions': dims,
            'angpix': RelionStar.getTomoPixelSize(_Row(r)) or headerAngpix,
            'coordinates': coordinates})
    return tomograms, warnings, masks


class MaskDrawWizard(Wizard):
    """ Draw or correct one mask per tomogram with contours (see
    emwrap.base.mask_draw): the tomograms of the input set, each one shown
    in emflow's VolumeViewer with its input mask; the user draws contours on
    Z slices and the borders of the lamella (lines on Y or X slices). The wizard only draws and
    checks the drawings: the masks are computed by the job (in parallel).

    Inputs (from the adaptor):
        tomograms: tomograms.star (required), e.g. of emw-maskseg, or
            an optimisation_set.star (TomoCoordinates / TomoParticles): its
            tomograms, with the coordinates shown over them
        drawings: the rows of the drawings table (mask_draw.COLUMNS)

    Data: tomograms, in the order of the set, each one with 'kind':
        'tomogram' (the host adds the request of its viewer pane, 'pane',
        with the coordinates of the tomogram in 'coordinates', if any),
        name, path, mask (input mask or None), dimensions, angpix,
        coordinates (the optimisation set or None), and flag / confidence
        of emw-maskseg (its confidence.json next to the tomograms.star,
        if any).
    Outputs (from the UI): drawings, {tomoName: {mode,
        contours: [{axis, index, points}], borders: [{side, axis, index,
        points}]}}.
    """
    ui = 'MaskDrawWizard'
    label = 'Draw tomogram masks'
    # The masks are for a training (MaskSegWizard): only the drawn and the
    # accepted ones are used, and the input masks can be accepted as they are
    training = False

    def _tomograms(self, starPath, coordinates=None):
        confidence = _read_confidence(os.path.dirname(starPath))
        tomograms, warnings, masks = tomogram_items(self.join, starPath, coordinates)
        for t in tomograms:
            name = t['name']
            mask = masks.get(name)
            if mask and not os.path.exists(self.join(mask)):
                warnings.append(f"{name}: the input mask was not found ({mask}).")
                mask = None
            c = confidence.get(name)
            t.update(mask=mask, flag=c.get('flag') if c else None, confidence=c)
        return tomograms, warnings

    def prepare(self, inputs):
        from .mask_draw import parse_drawing, tomograms_star

        if not inputs.get('tomograms'):
            raise WizardError("Select the input tomograms before opening the wizard.")
        if not os.path.exists(self.join(inputs['tomograms'])):
            raise WizardError(f"The input tomograms were not found: {inputs['tomograms']}")
        try:
            tomoStar, coordinates = tomograms_star(inputs['tomograms'], self.join)
        except ValueError as e:
            raise WizardError(str(e))
        star = self.join(tomoStar)
        if not os.path.exists(star):
            raise WizardError(f"The tomograms of the input were not found: {tomoStar}")
        tomograms, warnings = self._tomograms(star, coordinates)
        if not tomograms:
            raise WizardError("The input set has no tomograms to show.")
        byName = {t['name']: t for t in tomograms}
        drawings = {}
        for row in inputs.get('drawings') or []:
            name = str(row.get('tomo') or '').strip()
            if name not in byName:
                warnings.append(f"The drawing of {name or '(no name)'} is left out: "
                                f"not a tomogram of the input.")
                continue
            try:
                d = parse_drawing(row, byName[name]['dimensions'])
            except ValueError as e:
                warnings += e.args[0] + [f"The drawing of {name} is left out."]
                continue
            drawings[name] = {'mode': d['mode'], 'contours': d['contours'],
                              'borders': d['borders']}
        return {'inputs': {'drawings': drawings},
                'data': {'tomograms': tomograms, 'training': self.training},
                'warnings': warnings}

    def _drawing(self, t, values):
        """ The validated drawing of tomogram t (an item of the data), None
        if it changes nothing (the input mask as it is). """
        from .mask_draw import parse_drawing, BASE_MODES
        try:
            d = parse_drawing(dict(values or {}, tomo=t['name']), t['dimensions'])
        except ValueError as e:
            raise WizardError(e.args[0])
        if d['mode'] == 'keep' and not d['borders']:
            return None
        if d['mode'] == 'accept' and not self.training:
            raise WizardError(f"{t['name']}: masks are accepted only for a training "
                              f"(emw-maskseg).")
        if d['mode'] in BASE_MODES and not t['mask']:
            raise WizardError(f"{t['name']}: mode '{d['mode']}' needs an input mask, "
                              f"the tomogram has none.")
        return d

    def finalize(self, outputs, prepared):
        from .mask_draw import drawing_row

        drawings = outputs.get('drawings') or {}
        rows, errors = [], []
        for t in prepared['data']['tomograms']:
            values = drawings.get(t['name'])
            if not values:
                continue
            try:
                d = self._drawing(t, values)
            except WizardError as e:
                errors += e.args[0] if isinstance(e.args[0], list) else [str(e)]
                continue
            if d is not None:
                rows.append(drawing_row(t['name'], d))
        if errors:
            raise WizardError(errors)
        return {'outputs': {'drawings': rows}, 'warnings': self._warnings(rows)}

    def _warnings(self, rows):
        return [] if rows else ["No tomogram was drawn."]


class MaskSegWizard(MaskDrawWizard):
    """ The training masks of emw-maskseg, drawn as in MaskDrawWizard (the
    same UI, with data 'training': True): only the tomograms with a drawn or
    an accepted mask are used for training, so an input mask can also be
    accepted as it is (mode 'accept', a row of the table). """
    training = True

    def _warnings(self, rows):
        from emwrap.maskseg.maskseg import MIN_TRAINING
        n = sum(1 for r in rows if r['mode'] != 'none')
        if n >= MIN_TRAINING:
            return []
        return [f"{n} tomogram{'s' if n != 1 else ''} with a drawn or accepted mask: at "
                f"least {MIN_TRAINING} are needed for training."]


class MaskDrawAdaptor(WizardAdaptor):
    """ emw-mask-draw <-> MaskDrawWizard. The drawings are the rows of the
    'drawings' TableParam (a JSON list in the form values). """
    wizard = MaskDrawWizard

    def toWizard(self, params):
        from .mask_draw import read_drawings
        try:
            drawings = read_drawings(params.get('drawings'))
        except ValueError:
            self.warnings.append("The drawings of the form are not valid, starting "
                                 "without them.")
            drawings = []
        return {'tomograms': params.get('input_tomograms'), 'drawings': drawings}

    def fromWizard(self, outputs, params):
        return {'drawings': outputs['drawings']}


class MaskSegAdaptor(MaskDrawAdaptor):
    """ emw-maskseg <-> MaskSegWizard: the training masks (the 'drawings'
    TableParam), only when the job trains and draws its training masks
    ('draw_masks'). """
    wizard = MaskSegWizard

    def toWizard(self, params):
        from emwrap.maskseg.maskseg import MODE_INFER
        if str(params.get('mode', '') or '0').strip() == str(MODE_INFER):
            raise WizardError("The masks are drawn or accepted for the training: choose "
                              "'Train & Infer' or 'Train only'.")
        if not to_bool(params.get('draw_masks', True)):
            raise WizardError("The training uses the masks of the input tomograms: set "
                              "'Draw the training masks?' to Yes to draw or accept them.")
        return MaskDrawAdaptor.toWizard(self, params)


class ManualPickWizard(Wizard):
    """ Pick particles by hand on tomograms (see emwrap.base.manual_pick):
    the tomograms of the input set, each one shown in emflow's VolumeViewer;
    the user clicks the particles, centers them on the three sections and
    gives each one a label and whether it is a confident pick. The wizard
    only picks and checks the picks: the set is written by the job.

    Inputs (from the adaptor):
        tomograms: tomograms.star (required), or an optimisation_set.star
            (TomoCoordinates / TomoParticles): its tomograms, and its
            particles as the starting picks when there are no picks yet
        picks: the rows of the picks table (manual_pick.COLUMNS)
        diameter: of the particle (A), the size of the marker of a pick; it
            can be changed in the UI, and OK gives it back
        labels: the labels a pick can have (a comma separated list)
        reference: another coordinates set (optimisation_set.star, optional)
            shown over the tomograms while picking

    Data: tomograms, in the order of the set (tomogram_items; 'coordinates'
        is the reference set, or None), diameter (A), labels (a list),
        startedFrom (the input set when its particles are the starting
        picks, else None) and draftKey (of the project and the input, for
        the draft the UI keeps).
    Inputs / outputs of the UI: picks, {tomoName: [{x, y, z (voxels, see
        manual_pick), label ('' without one), confident (bool)}]}, and
        diameter (A, above 0; without it in the outputs: that of the inputs).
    """
    ui = 'ManualPickWizard'
    label = 'Pick particles'

    def _settings(self, inputs):
        """ The diameter (A), the labels and the reference set of the
        inputs, validated. """
        from .manual_pick import parse_labels, DEFAULT_LABELS

        diameter = to_float(inputs.get('diameter'))
        if diameter is None or not diameter > 0:
            raise WizardError("Set the particle diameter (A, above 0) before opening "
                              "the wizard: it is the size of the marker of a pick.")
        labels = inputs.get('labels')
        try:
            labels = parse_labels(DEFAULT_LABELS if labels is None else labels)
        except ValueError as e:
            raise WizardError(e.args[0])
        reference = str(inputs.get('reference') or '').strip() or None
        if reference:
            if not os.path.exists(self.join(reference)):
                raise WizardError(f"The reference coordinates were not found: {reference}")
            if not RelionStar.isTomoOptimisationSet(self.join(reference)):
                raise WizardError(f"The reference coordinates should be a coordinates or "
                                  f"particles set (optimisation_set.star): {reference}")
        return diameter, labels, reference

    def _checked(self, name, picks, dims, labels, warnings):
        """ The picks of a tomogram that are in its box, with a label of the
        list (else without one); what was changed goes to the warnings. """
        from .manual_pick import in_box

        inside = [p for p in picks if in_box(p, dims)]
        if len(inside) < len(picks):
            n = len(picks) - len(inside)
            warnings.append(f"{name}: {n} pick{'s' if n > 1 else ''} outside the tomogram "
                            f"left out.")
        unknown = sorted({p['label'] for p in inside if p['label'] and p['label'] not in labels})
        if unknown:
            warnings.append(f"{name}: label{'s' if len(unknown) > 1 else ''} "
                            f"{', '.join(unknown)} not in the labels of the job, removed "
                            f"from the picks.")
            inside = [dict(p, label=p['label'] if p['label'] in labels else '')
                      for p in inside]
        return inside

    def prepare(self, inputs):
        from .mask_draw import tomograms_star, tomogram_rows
        from .manual_pick import parse_picks, starting_picks

        if not inputs.get('tomograms'):
            raise WizardError("Select the input tomograms before opening the wizard.")
        if not os.path.exists(self.join(inputs['tomograms'])):
            raise WizardError(f"The input tomograms were not found: {inputs['tomograms']}")
        try:
            tomoStar, coordinates = tomograms_star(inputs['tomograms'], self.join)
        except ValueError as e:
            raise WizardError(str(e))
        star = self.join(tomoStar)
        if not os.path.exists(star):
            raise WizardError(f"The tomograms of the input were not found: {tomoStar}")
        diameter, labels, reference = self._settings(inputs)
        tomograms, warnings, _ = tomogram_items(self.join, star, reference)
        if not tomograms:
            raise WizardError("The input set has no tomograms to show.")
        byName = {t['name']: t for t in tomograms}

        picks, startedFrom = {}, None
        rows = inputs.get('picks') or []
        if not rows and coordinates:
            # No picks yet: those of the input set
            try:
                picks, w = starting_picks(coordinates, tomogram_rows(star)[0], self.join)
            except Exception as e:
                raise WizardError(f"The particles of {coordinates} can not be read: {e}")
            warnings += w
            startedFrom = coordinates
        for row in rows:
            name = str(row.get('tomo') or '').strip()
            if name not in byName:
                warnings.append(f"The picks of {name or '(no name)'} are left out: not a "
                                f"tomogram of the input.")
                continue
            try:
                picks[name] = picks.get(name, []) + parse_picks(row.get('picks'))
            except ValueError as e:
                warnings += [f"{name}: {m}" for m in e.args[0]]
                warnings.append(f"The picks of {name} are left out.")
        shown = {}
        for t in tomograms:
            checked = self._checked(t['name'], picks.get(t['name']) or [], t['dimensions'],
                                    labels, warnings)
            if checked:
                shown[t['name']] = checked
        hidden = [n for n in picks if n not in byName and picks[n]]
        if hidden:
            warnings.append(f"The picks of {len(hidden)} tomogram{'s' if len(hidden) > 1 else ''} "
                            f"that can not be shown are left out: {', '.join(hidden[:10])}"
                            + (' ...' if len(hidden) > 10 else ''))
        return {'inputs': {'picks': shown, 'diameter': diameter},
                'data': {'tomograms': tomograms, 'diameter': diameter, 'labels': labels,
                         'startedFrom': startedFrom,
                         'draftKey': f"{self.project.path}|{inputs['tomograms']}"},
                'warnings': warnings}

    def finalize(self, outputs, prepared):
        from .manual_pick import parse_picks, check_picks, picks_row

        picks = outputs.get('picks') or {}
        data = prepared['data']
        byName = {t['name']: t for t in data['tomograms']}
        errors = [f"{name}: not a tomogram of the input." for name in picks
                  if name not in byName and picks[name]]
        # The diameter set in the UI (the size of the marker tried there)
        diameter = data['diameter']
        if outputs.get('diameter') is not None:
            diameter = to_float(outputs['diameter'])
            if diameter is None or not diameter > 0:
                errors.append("The particle diameter should be above 0 (A).")
            else:
                diameter = round(diameter, 2)
        rows = []
        for t in data['tomograms']:
            name = t['name']
            if not picks.get(name):
                continue
            try:
                tomoPicks = parse_picks(picks[name])
            except ValueError as e:
                errors += [f"{name}: {m}" for m in e.args[0]]
                continue
            found = check_picks(name, tomoPicks, t['dimensions'], data['labels'])
            if found:
                errors += found
            elif tomoPicks:
                rows.append(picks_row(name, tomoPicks))
        if errors:
            raise WizardError(errors)
        return {'outputs': {'picks': rows, 'diameter': diameter},
                'warnings': [] if rows else ["No particle was picked."]}


class ManualPickAdaptor(WizardAdaptor):
    """ emw-manual-pick <-> ManualPickWizard. The picks are the rows of the
    'picks' TableParam (a JSON list in the form values); the particle
    diameter set in the wizard goes back to 'particle_diameter'. """
    wizard = ManualPickWizard

    def toWizard(self, params):
        from .mask_draw import read_table_rows
        try:
            picks = read_table_rows(params.get('picks'))
        except ValueError:
            self.warnings.append("The picks of the form are not valid, starting "
                                 "without them.")
            picks = []
        return {'tomograms': params.get('input_tomograms'), 'picks': picks,
                'diameter': params.get('particle_diameter'),
                'labels': params.get('labels'),
                'reference': params.get('reference_coordinates')}

    def fromWizard(self, outputs, params):
        return {'picks': outputs['picks'], 'particle_diameter': outputs['diameter']}
