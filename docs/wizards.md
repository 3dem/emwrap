# Job form wizards

A **wizard** is a dialog that helps the user set some parameters of a job
form interactively: it reads the current (unsaved) form values, may load data
from the project (e.g. the pixel size of the input tilt-series), lets the
user choose values with immediate feedback, and on **OK** writes new values
back into the form.

A wizard may also compute new data while it is open (`preview`), e.g. a
tentative mask for the values being chosen.

Wizards never save or launch the job. OK only fills form params; the user
still clicks Save or Launch, so the usual validation applies.

The wizards so far:

- `ExportTomoParticlesWizard`: box and pixel size of the particles exported
  from tilt-series, used by Warp `emw-warp-export_particles` and Relion
  `relion.pseudosubtomo`.
- `VolumeMaskWizard`: the mask of a map (a mask map or a sphere), used by
  Relion `relion.class3d.tomo` and `relion.refine3d.tomo`, and by Warp
  `emw-warp-mtools_create` (the species mask over the last Relion volume of
  the input `_data.star`, `WarpCreateSpeciesMaskAdaptor`).
- `MaskCreateWizard`: the parameters of a mask created from a map, with a
  tentative mask computed on the server (preview), used by
  `emw-relion-mask_create`.
- `PyTomTemplateWizard` (`emwrap/pytom/wizards.py`): the template and mask
  of `emw-pytom-create_template`, with a tentative template and mask
  computed on the server (preview).
- `GeometryMaskWizard`: the shapes (sphere, cylinder, box) of a binary mask,
  with the mask computed on the server (preview), used by
  `emw-geometry-mask`.
- `MaskDrawWizard`: one mask per tomogram drawn with contours on Z slices
  and the borders of the lamella (lines on Y / X slices), from scratch or
  correcting the input masks, used by `emw-mask-draw`; the wizard only
  draws, the job computes the masks (in parallel). `MaskSegWizard`: the
  same for the training masks of `emw-maskseg` (only the drawn and the
  accepted masks are used).
- `ManualPickWizard`: particles picked by hand on the tomograms of a set
  (a position, a label and a confident flag per pick), used by
  `emw-manual-pick`; the wizard only picks, the job writes the set.
- `ExtractCoordinatesWizard` (`emwrap/base/score_wizards.py`): the score
  cut-off of the coordinates extracted again from the score maps of a
  template matching job (PyTom or pyTME, recognised from the input), used
  by `emw-extract-coordinates`. It shows how many particles a cut-off (a
  number of false positives per tomogram, or a score) gives in each
  tomogram and in the set, also for another particle diameter: the peaks of
  a tomogram are found once from its score map for a diameter
  (`emwrap/base/score_maps.py`, numpy only, kept in
  `<project>/.emhub/score_maps`) and the counts of any cut-off come from
  that list, so the UI asks for the tomograms one at a time (preview with
  `analyse`). EMhub also opens it from the table of the coordinates of the
  picking jobs (Create subset, with another cut-off), where OK launches the
  job (see below).

## Architecture

A wizard has four parts. The logic and the adaptors are Python in emwrap, so
they can be tested without a browser and reused by other clients (MCP, CLI).
EMhub only exposes two endpoints, and emflow renders the dialog.

| Part | Where | What it does |
| --- | --- | --- |
| `Wizard` | `emwrap/base/wizards.py` (or `emwrap/<pkg>/wizards.py`) | Tool-agnostic logic. `prepare(inputs)` validates and resolves data when the dialog opens. `finalize(outputs, prepared)` validates the user's values on OK. `ui` names the emflow component. |
| `WizardAdaptor` | `emwrap/<pkg>/wizards.py` | Maps one job type's params to the wizard inputs (`toWizard`) and the wizard outputs back to params (`fromWizard`). The same wizard has one adaptor per job type. |
| Form spec | `config/forms/<jobtype>.json`, `wizards` | Which adaptor to use and which params show the wizard button. |
| UI component | `emflow/src/components/wizards/<Ui>.tsx` | Renders the wizard's body inside `WizardDialog` and reports the selected values. |

```
 ProtocolForm (emflow)            EMhub api.py                  emwrap
 ─────────────────────            ────────────                  ──────
 wand button on a param
   svc.openWizard(params) ──────► /api/wizard_open ───────────► Wizards.open()
                                                                  adaptor.toWizard(params)
                                                                  wizard.prepare(inputs)
   errors? → ValidationErrorsDialog ◄── {errors} or {ui, inputs, data, warnings}
   WizardDialog + <ui> component
   OK: svc.applyWizard(params, outputs) ► /api/wizard_apply ───► Wizards.apply()
                                                                  wizard.prepare(...)   (again, server side)
                                                                  wizard.finalize(outputs, prepared)
                                                                  adaptor.fromWizard(outputs, params)
   set returned params in the form ◄── {errors} or {params, warnings}
   (not saved)

 while open, if the wizard has a preview:
   svc.previewWizard(params, outputs) ► /api/wizard_preview ──► Wizards.preview()
                                                                  wizard.prepare(...)
                                                                  wizard.preview(outputs, prepared)
   merged into the component's data ◄── {errors} or {data, warnings}
```

### Rules

- **The wizard only fills the form.** `fromWizard` returns
  `{param_name: value}`; the job is never saved by a wizard.
- **Refuse early.** If a required input is missing or unreadable, raise
  `WizardError` from the adaptor or from `prepare()`. The dialog does not open
  and the user sees the errors. On OK, a `WizardError` from `finalize()` keeps
  the dialog open with the errors shown.
- **Don't trust read-only values from the client.** `Wizards.apply` runs
  `prepare()` again on the server and passes the result to `finalize()`, so
  values such as the input pixel size come from the project, not the browser.
- **Warnings are not errors.** Return them from `prepare()` (shown in the
  dialog), `finalize()`, or append them to `adaptor.warnings` (shown as toasts
  after OK).
- **Not in the workflow template editor.** Wizards need project data. The
  editor's service has no `openWizard`/`applyWizard`, so the wand button is
  hidden there.
- **One `wizards.py` per subpackage.** The framework and the generic wizards
  are in `emwrap/base/wizards.py`. Each tool's adaptors (and tool-specific
  wizards) go in its own subpackage: `emwrap/warp/wizards.py`,
  `emwrap/relion/wizards.py`, and so on.

## Wizard contract

```python
from emwrap.base.wizards import Wizard, WizardError, to_float, to_int

class MyWizard(Wizard):
    ui = 'MyWizard'            # emflow component name (WIZARD_COMPONENTS)
    label = 'My wizard'        # default dialog title

    def prepare(self, inputs):
        # inputs: canonical names, produced by the adaptor
        # self.project.join(path) / self.join(path) resolve project paths
        if not inputs.get('something'):
            raise WizardError("Select something first.")
        return {
            'inputs': {...},    # initial values of the editable fields
            'data': {...},      # read-only values shown in the UI
            'warnings': [],
        }

    def finalize(self, outputs, prepared):
        # outputs: what the UI component reported with onChange
        # prepared: the result of prepare(), computed again on the server
        return {'outputs': {...}, 'warnings': []}

    # Optional: new data while the wizard is open (UI prop `preview`)
    preview_on_open = False    # True: preview(inputs) data comes with open()

    def preview(self, outputs, prepared):
        return {'data': {...}, 'warnings': []}
```

The UI decides when to ask for a preview (`MaskCreateWizard`: a
Re-calculate button), but keep it fast: `MaskCreateWizard` works on the map downscaled to about 100 px.

Keep the wizard's input and output names **tool-agnostic** (units included in
the name or the docstring), so another job type only needs a new adaptor.

## Adaptor contract

```python
from emwrap.base.wizards import WizardAdaptor

class MyJobAdaptor(WizardAdaptor):
    wizard = MyWizard

    def toWizard(self, params):
        # params: current form values (strings/numbers/bools, not saved)
        return {'something': params.get('my_param')}

    def fromWizard(self, outputs, params):
        # outputs: the result of finalize()['outputs']
        # optionally: self.warnings.append("...")
        return {'my_param': outputs['something']}
```

Adaptors convert units and conventions, not just names. For example, Relion's
`pseudosubtomo` takes the box in Å plus a binned box in pixels, while Warp
takes an output pixel size plus a box in pixels.

## Form spec

Add a `wizards` list to the job form JSON (validated by
`config/forms/form-schema.json`):

```json
"wizards": [
    {
        "id": "export_box",
        "label": "Box and pixel size wizard",
        "adaptor": "emwrap.warp.wizards.WarpExportParticlesAdaptor",
        "params": ["ts_export_particles.output_angpix", "ts_export_particles.box"]
    }
],
```

- `id`: unique within the form. It is sent back as `wizard_id`.
- `label`: the dialog title and the button tooltip.
- `adaptor`: full Python path of the `WizardAdaptor` subclass. It is imported
  on demand and never sent to the browser.
- `params`: the params that show the wand button. EMhub
  (`get_form_definition` → `Wizards.tag_form`) adds `"wizard": "<id>"` to
  these params and copies `{id, label, params}` to the served form. A param
  inside a `Line` puts the button on the Line's row.

## UI component (emflow)

1. Create `emflow/src/components/wizards/<Ui>.tsx`, exporting a component
   that takes `WizardComponentProps`:
   ```ts
   { inputs: Record<string, any>;   // prepare()['inputs']
     data: Record<string, any>;     // prepare()['data'], read-only
     onChange: (outputs) => void }  // report the current values on every change
   ```
2. Register it in `WIZARD_COMPONENTS` in `WizardDialog.tsx` under the same
   name as `Wizard.ui`.
3. Follow the emflow rules (`.claude/skills/emflow-components`): use MUI,
   which portals into the overlay root, stay inside `.emflow-root`, and make
   no network calls of your own.
4. For testing without a server, add a fake to `dev/fakeService.js`
   (`openWizard`/`applyWizard`) and a protocol that uses it (see "Wizards
   (dev)" in the dev protocols drawer).

`WizardDialog` provides the title, warnings, errors, and the Cancel/OK
buttons. `ProtocolForm` sets the returned params (matched by name) and shows
warnings as toasts.

## Service and API contract

emflow `ProjectService` (both methods optional; without them the wizards are
disabled):

```ts
openWizard?(projectId, protocolId | null, protocolClassName, wizardId, params)
  -> { errors } | { id, label, ui, inputs, data, warnings }
applyWizard?(projectId, protocolId | null, protocolClassName, wizardId, params, outputs)
  -> { errors } | { params, warnings }
previewWizard?(projectId, protocolId | null, protocolClassName, wizardId, params, outputs)
  -> { errors } | { data, warnings }       // given to the component as `preview`
```

EMhub (`templates/project_widget_svc.html` → `blueprints/api.py`):

| Endpoint | attrs | result (`wizard`) |
| --- | --- | --- |
| `POST /api/wizard_open` | project args, `run_id` (null for a new job), `job_type`, `wizard_id`, `params` | `Wizards.open(...)` |
| `POST /api/wizard_apply` | same + `outputs` | `Wizards.apply(...)` |
| `POST /api/wizard_preview` | same + `outputs` | `Wizards.preview(...)` |

On open, EMhub adds the `density` request to the `data` items with
`kind: "volume"`, and the `pane` request (`/api/fetch_tomogram_pane`: the
tomogram's VolumeViewer pane with its mask) to the items of `data` lists
with `kind: "tomogram"`, so a wizard can list many tomograms and the viewer
loads only the one shown.

A `WizardError` is a `JobValidationError`, so `_handle_item` answers
`{errors: [...], status: 1}`. The svc returns these errors (it does not show
them) and emflow displays them.

## Example: ExportTomoParticlesWizard

- **Wizard** (`emwrap/base/wizards.py`): the input pixel size is the
  tilt-series pixel size (`rlnTomoTiltSeriesPixelSize` of the tomograms STAR;
  a warning if the tilt-series differ). Inputs: `tomograms`, `in_box` (or
  `in_box_angst`), `out_angpix`, `out_box`, `diameter`. The particle diameter
  (Å) defaults to half of the input box when the form has none. Outputs:
  `in_box`, `out_angpix`, `out_box`, `diameter`, plus the derived
  `in_angpix`, `in_box_angst`, `out_box_angst` and `binning`.
- **UI** (`ExportTomoParticlesWizard.tsx`): an Input pane (read-only pixel
  size, box), a centre column with the binning factor (output pixel size =
  input × binning; editing either one updates the other) and the particle
  diameter in Å, and an Output pane (pixel size, box, "Match input"). The two
  box sizes are independent. Each pane draws its box at a common Å scale, with
  the other box dashed and the particle diameter as an orange reference
  circle that follows the diameter field. Each pane shows the diameter in px
  (at that pane's pixel size) and in Å. An empty diameter field falls back to
  half of the input box, which is shown as its placeholder.
- **Warp adaptor** (`emwrap/warp/wizards.py`): tomograms come from
  `input_tomograms` or the optimisation set in `input_coordinates`. The
  diameter comes from `ts_export_particles.diameter`. OK sets
  `ts_export_particles.output_angpix`, `ts_export_particles.box` and
  `ts_export_particles.diameter`. Warp has no input box, so the wizard derives
  it as the same size in Å.
- **Relion adaptor** (`emwrap/relion/wizards.py`): tomograms come from
  `in_tomograms` (direct entries) or `in_optimisation`. `box_size_angst` maps
  to and from the input box, and `binned_size_pix` to and from the output box.
  Relion derives the output pixel size as `box_size_angst / binned_size_pix`,
  so OK adds a warning when that differs from the wizard's pixel size. The
  form has no diameter: the wizard uses half of the box and OK does not save
  it.

## Example: VolumeMaskWizard

- **Wizard** (`emwrap/base/wizards.py`): inputs `volume` (required), `mask`
  (a mask map, optional) and `diameter` (Å, the spherical mask). The map and
  the mask must exist and have the same dimensions (`read_volume_header`,
  from the MRC header). A mask map takes precedence over the sphere; the
  diameter defaults to 80% of the box. `data.volume` and `data.mask` are
  `{kind: 'volume', path, dimensions, voxelSize}`. On OK, a sphere needs a
  positive diameter (a warning if it is larger than the box); with a mask
  map the diameter is not changed. Outputs: `mask_type`, `mask`, `diameter`.
- **Volumes in the data**: a data item with `kind: 'volume'` is a volume the
  UI shows. EMhub's `/api/wizard_open` adds `density` to it (the request of
  its density grid, `volume_density_source`), which emflow's VolumeViewer
  loads. Other wizards that show volumes can use the same convention.
- **UI** (`VolumeMaskWizard.tsx`): a VolumeViewer with the Slices and 3D
  volume tabs and the mask (map or sphere) drawn over both. The sphere
  diameter is changed in the viewer's mask panel (px and Å).
- **Relion adaptor** (`RelionReferenceMaskAdaptor`, Class3D and Refine3D):
  the volume is `fn_ref` (for a list of references, Volumes: a STAR file
  with rlnReferenceImage, e.g. the `input_references.star` of
  `emw-align-volumes`, the first one, with a warning), the mask
  `fn_mask` and the diameter `particle_diameter`. The wand is on
  `fn_mask` and `particle_diameter`.
  Without a mask, OK sets `particle_diameter`; with one, it sets nothing.

## Example: MaskCreateWizard

- **Wizard** (`emwrap/base/wizards.py`): inputs `volume` (required),
  `threshold`, `lowpass` (Å), `extend` and `soft_edge` (px of the map),
  `invert` and `angpix`. `prepare()` reads the map downscaled by an integer
  block mean to at most 100 px (`volume_mask.load_binned_map`, cached) and
  sends its value range for the threshold slider; without a threshold it
  starts at mean + 3σ. `preview()` (also on open) computes the tentative
  mask with numpy (`volume_mask.compute_mask`: lowpass with a raised cosine
  edge, threshold, extend or shrink by dilation with a ball through FFT
  convolutions, soft edge from dilations in half-pixel steps, invert) and
  sends it inline (`data.mask`, a VolumeDensity) with the share of the box
  it covers (`mask_fraction`); an empty or full mask adds a warning.
  It is a guide only: coarser, with approximate edges; the job still runs
  `relion_mask_create`.
- **UI** (`MaskCreateWizard.tsx`): the values on the left (threshold field
  and slider over the map values, lowpass, extend, soft edge, invert) and
  the map in a VolumeViewer (3D volume first, with the surface at the first
  threshold, and Slices) with the tentative mask over it. A new mask is
  asked with the Re-calculate button (not on each change), greyed out until
  a value changes and highlighted in orange then, with a spinner
  and a loading overlay on the viewer while it is computed.
- **Relion adaptor** (`RelionMaskCreateAdaptor`): only for masks from a
  volume (De novo creation refuses to open it). It maps
  `relion_mask_create.volume.*`: `i`, `ini_threshold`, `lowpass` (-1: none),
  `extend_inimask`, `width_soft_edge`, `invert` and `angpix`. The wand is on
  the threshold, extend, soft edge and lowpass.

## Example: PyTomTemplateWizard

- **Wizard** (`emwrap/pytom/wizards.py`, PyTom specific): inputs `volume`
  (required), `in_angpix` (default: the map header), `out_angpix` (default:
  the input one), `box` (default: the map box at the output pixel size),
  `radius` (default: 40% of the box) and `sigma` (default 1) in px of the
  output box, and `center`, `invert`, `mirror`. `preview()` (also on open)
  repeats PyTom's operations with numpy on the map downscaled to about
  100 px (`load_binned_map`, shared with MaskCreateWizard):
  `volume_mask.compute_template` centres it by the centre of mass of the
  positive density, resamples it to the output pixel size (Fourier crop or
  pad), crops or pads it to the output box, inverts and mirrors it (x);
  `volume_mask.spherical_mask` is the mask of `pytom_create_mask.py` (1
  inside the radius, a Gaussian fall-off of sigma, cut at 3 sigmas). Both
  are on the output box binned to at most 100 px and sent inline
  (`data.template`, `data.mask`, with `data.box`, `data.binning`,
  `data.angpix`). Warnings: an upsampled map, a radius larger than half of
  the box. The job still runs PyTom; the preview skips its lowpass.
- **UI** (`PyTomTemplateWizard.tsx`): the values on the left and the
  template with the mask over it in a VolumeViewer. It shares the
  Re-calculate button, its status and the viewer pane with
  `MaskCreateWizard` (`WizardPreview.tsx`).
- **Adaptor** (`PyTomCreateTemplateAdaptor`): maps
  `pytom_create_template.*` (`input-map`, `input-voxel-size-angstrom`,
  `output-voxel-size-angstrom`, `box-size`, `center`, `invert`, `mirror`)
  and `pytom_create_mask.radius` / `sigma`. The wand is on the Voxel Size
  line and on the mask radius and sigma; OK sets all of them.

## Example: GeometryMaskWizard

- **Job** (`emwrap/base/geometry_mask.py`, `emw-geometry-mask`): a binary
  mask, the union of shapes, each with a center (px, from the first voxel;
  empty: the center of the box `N // 2`), Euler angles `rot`, `tilt`, `psi`
  (degrees, ZYZ, Relion's `Euler_angles2matrix`: a voxel is inside if
  `A · (r - center)` is inside the shape) and its sizes in px: sphere
  `radius`, cylinder `radius` and `height` (along the rotated z), box
  `size_x`, `size_y`, `size_z`. The box and pixel size are those of the
  optional `input_volume`, else `box_x/y/z` (and `angpix`). `soft_edge` (px)
  adds a raised cosine outside the shapes, as `relion_mask_create
  --width_soft_edge`, over the exact distance to the nearest shape (signed
  distance functions; 0: a binary mask). The shapes are a `TableParam`
  (`shapes`, one row per shape) in the Shapes group of the Input section. Output `mask.mrc` (mask3d node,
  `VolumeMask`); EMhub's output viewer shows it over `input_volume`.
- **Wizard** (`emwrap/base/wizards.py`): inputs `volume`, `box`, `angpix`,
  `soft_edge` and `shapes`. `prepare()` resolves the box (a volume or the box size, else
  it refuses to open); without valid shapes it starts with a sphere at the
  center (invalid ones add warnings). `data.defaults` are the new shapes of
  each kind. `preview()` (also on open) computes the mask on the box binned
  to at most 128 px (`data.binning`), sent inline (`data.mask`,
  `mask_fraction`), with the soft edge. Outputs: `shapes` (validated, the
  sizes not used by a shape empty) and `soft_edge`.
- **UI** (`GeometryMaskWizard.tsx`): the list of shapes (select one, remove
  it, Add shape: a new shape of the current kind at the center), the
  editor of the selected one (kind, center, angles, sizes) and the soft edge
  (px, with its Å) on the left; the
  volume with the mask over it (without volume: the mask alone) in a
  VolumeViewer, with Re-calculate as in MaskCreateWizard.
- **Adaptor** (`GeometryMaskAdaptor`): the wand is on `soft_edge` and the
  `shapes` table; OK sets the soft edge and the rows (`ProtocolForm` sets a list, or a JSON list, returned for a
  `TableParam` as its rows).

## Example: MaskDrawWizard

- **Job** (`emwrap/base/mask_draw.py`, `emw-mask-draw`): input tomograms
  (Tomograms, e.g. of emw-maskseg; or TomoCoordinates / TomoParticles,
  `tomograms_star`: the masks are of their tomograms, the coordinates are
  only shown by the wizard) and the `drawings` `TableParam`, one
  row per drawn tomogram: `tomo`, `mode` (`draw`: the region of the
  contours, replacing the input mask; `add`, `subtract`: with the input
  mask; `keep`: the input mask, cut to the borders; `none`: no
  mask), `borders`
  (`"low y515: x,z x,z; high x500: z,y z,y"`: the lower and upper borders
  of the lamella, lines on Y / X slices; each border is the plane through
  the ends of its lines, least squares) and `contours` (`"z240: x,y x,y
  x,y; ..."`, closed polygons in section voxels, one per slice; Y and X
  slices are accepted too). The region: the signed distance to the edges
  of each contour, interpolated linearly along its axis between contours
  (the nearest one beyond the first and last), inside where <= 0 at the
  voxel centers; with contours on several axes, where all of them are.
  It runs in `cpus` processes, in two steps: the signed distance of each
  contour (saved in `sdf/`, removed at the end), then chunks of Z slices
  of each tomogram written into the mask file (`mrcfile.new_mmap`), so one
  tomogram also uses all the processes. Output `masks/<tomoName>.mrc` (int8,
  1 = mask) and `tomograms.star` with `emwTomoMask` (the drawn masks, and
  the input ones of the others unless `keep_others` is No); `drawn.json`.
- **Wizard** (`emwrap/base/wizards.py`): inputs `tomograms` and the rows.
  No preview: the wizard only draws. `prepare()` lists the tomograms in
  the order of the set (`kind: "tomogram"`, name, path, input mask,
  dimensions from the MRC header, cached, pixel size, `coordinates` (the
  input optimisation set, or None: EMhub adds the coordinates of the
  tomogram, with the sets of its input mask, to its pane), and `flag` /
  `confidence` from a `confidence.json` next to the tomograms.star); drawings of
  unknown tomograms or invalid ones are left out with a warning.
  `finalize()` validates every drawing (a mode that needs an input mask on
  a tomogram without one is an error) and returns the rows in the order of
  the set, without those that change nothing (`keep` without
  borders). Older rows with `z_min` / `z_max` (a flat slab, removed) are
  read without them.
- **UI** (`MaskDrawWizard.tsx`): see the emflow-components skill; the
  contours and borders are drawn with the VolumeViewer contour and border
  tools.
- **Adaptor** (`MaskDrawAdaptor`): the wand is on the `drawings` table; OK
  sets its rows.
- **Training masks** (`MaskSegWizard`, `MaskSegAdaptor`, `emw-maskseg`): the
  same wizard and UI for the masks a model is trained on, with data
  `training: true`. Only the tomograms with a drawn or an accepted mask are
  used, so the UI also offers the mode `accept` (the input mask as it is: a
  row of the table, not written again by the job) and says so; `finalize()`
  warns below 5 training tomograms. The adaptor refuses to open with
  `mode` 2 (Infer only) or with `draw_masks` No (the job then trains on
  the masks of the input tomograms), and the form shows the table only
  when the job trains and draws its masks. The job draws the masks with the same code as `emw-mask-draw`
  (`mask_draw.MaskDrawer`). In `MaskDrawWizard` itself `accept` is an error.

## Example: ManualPickWizard

- **Job** (`emwrap/base/manual_pick.py`, `emw-manual-pick`): input tomograms
  (Tomograms; or TomoCoordinates / TomoParticles: their tomograms and,
  while the picks table is empty, their particles as the picks,
  `starting_picks`), `particle_diameter` (A, only the size of the marker; the wizard can
  change it),
  `labels` (a free comma separated list, may be empty),
  `reference_coordinates` (optional, only shown by the wizard) and the
  `picks` `TableParam`, one row per tomogram: `tomo` and `picks`
  (`"x,y,z,label,confident; ..."`, voxels of the tomogram with one decimal,
  `format_picks` / `parse_picks`). Voxels are those of the viewers and the
  jobs: `centred A = (voxel - size / 2) * pixel size`, with the size
  (`rlnTomoSize* / rlnTomoTomogramBinning`) and pixel size of the tomogram's
  row (`tomogram_geometry`); the coordinate `i` is the center of the voxel
  `i`, so a click at the position `h` of a section is the coordinate
  `h - 0.5`. Output: `particles.star` (centred coordinates, zero angles,
  `emwPickLabel`, `emwPickConfident`; only the picks of `output_labels` and,
  with `only_confident`, the confident ones), `tomograms.star` (a copy of
  the input one) and `optimisation_set.star` (TomoCoordinates).
- **Wizard** (`emwrap/base/wizards.py`): inputs `tomograms`, the rows,
  `diameter`, `labels` and `reference`. No preview. `prepare()` lists the
  tomograms as `MaskDrawWizard` does (the same helper, `tomogram_items`;
  `coordinates` is the reference set, whose particles EMhub adds to the
  pane of each tomogram) and gives `diameter` (A), `labels`, `startedFrom`
  (the input set when its particles are the starting picks) and `draftKey`
  (project and input, for the draft the UI keeps in the browser); the
  inputs are `picks`, `{tomoName: [{x, y, z, label, confident}]}`, and
  `diameter` (the UI has a field to try other sizes). Picks of
  unknown tomograms, outside the box or with a label that is not in the
  list are left out or changed with a warning. `finalize()` validates the
  picks of the UI (tomogram names, inside the box, labels) and returns the
  rows in the order of the set and the `diameter` of the UI (above 0; the
  one of the form when the UI gives none); no picks at all is a warning.
- **UI** (`ManualPickWizard.tsx`): see the emflow-components skill; the
  picks are made with the VolumeViewer pick tool.
- **Adaptor** (`ManualPickAdaptor`): the wand is on the `picks` table; OK
  sets its rows and `particle_diameter`.

## Example: ExtractCoordinatesWizard

- **Job** (`emwrap/base/extract_coordinates.py`, `emw-extract-coordinates`):
  the coordinates of a template matching job (emw-pytom or emw-pytme,
  another extraction of its score maps or a subset of one of them,
  emw-subset-particles: the program is the one of the job with the score
  maps, `PickingJob.jobChain`, and the tomograms those of the input)
  extracted again with another cut-off or particle
  diameter, without repeating the matching. The particles are taken inside
  the masks of the tomograms of the picking job if it searched only inside
  them
  (there is no option for it: other masks are applied to a set with
  emw-apply-mask or emw-subset-particles). The extraction is the one of each program
  (`pytom_extract_candidates.py`, pyTME `postprocess`) on the score maps
  of the picking job; empty params are those of the picking job, and a
  cut-off given (`false_positives` and / or `min_score`) replaces both of
  the picking job. Without one the cut-off is the one the picking job ran
  with: the one of its params or, when its particles go under it (e.g. a
  cut-off set by the launcher of the program), the one they show
  (`score_maps.used_cutoff`). PyTom needs `gpus` 1: its program does not start in a
  node without a GPU (the extraction itself runs in the CPU).
- **Score maps** (`emwrap/base/score_maps.py`, numpy only): the peaks of a
  tomogram as its program finds them (PyTom: the highest score and a box
  of the particle diameter removed around it, and so on; pyTME: the local
  maxima at the minimum distance, `PeakCallerMaximumFilter`), down to the
  cut-off of `FLOOR_FALSE_POSITIVES`. The particles of any stricter
  cut-off are the first ones of that list, so it is found once per
  tomogram and peak settings (seconds) and kept in
  `<project>/.emhub/score_maps/<job>/<tomogram>.<settings>.npz` (the lists
  of the diameters tried are all kept).
  Not in the counts: the tophat filter of PyTom and the other peak callers
  of pyTME.
- **Wizard** (`emwrap/base/score_wizards.py`): inputs `coordinates` and the
  extraction params of the form, and `tomograms` (the param `tomo_names`,
  not one of the job: the names of the tomograms a host opens the wizard
  for, e.g. those selected in a table). `prepare()` lists the tomograms of
  the input coordinates (those asked for; with their pane, mask and whether
  they have a score map),
  the cut-off of the job of the input coordinates and the tomograms
  already analysed. Without a cut-off in the form the wizard starts at the
  one of that job: the one of its params or, when its particles go under
  it (the job ran with another one, e.g. set by the launcher of the
  program), the one they show (`score_maps.used_cutoff`: from the lowest
  particle of each tomogram and the noise of its scores; `jobCutoff.about`),
  so the first counts are the particles of the input.
  `preview()` analyses the tomograms asked (`analyse`) for the particle
  diameter of the UI, and returns for each analysed tomogram the particles
  at the cut-off with that cut-off both ways (its score and the false
  positives it accepts there: a number of false positives gives each
  tomogram its own score, from the noise of its map; a score is the same
  in all), the curves of particles against false positives and against
  score, and the peaks of one tomogram (`tomogram`). `finalize()` asks for
  one of the two cut-offs.
- **UI** (`ExtractCoordinatesWizard.tsx`): see the emflow-components skill.
- **Adaptor** (`ExtractCoordinatesAdaptor`): the wand is on the Score
  cut-off line; OK sets `false_positives`, `min_score` (one of them, the
  other is emptied), `max_particles`, `particle_diameter` and, for PyTom,
  `gpus` to 1 when empty.
- **From the results**: in EMhub the table of the coordinates of these
  jobs (and of their subsets; `emhub/data/processing/picking_scores.py`)
  has "Create subset" → "Another score cut-off…", which opens this wizard
  for the tomograms left checked (`tomo_names`) and launches the job with
  its values, in the queue of the picking job. With tomograms unchecked,
  an emw-subset-particles job with the checked ones is launched first and
  the extraction is scheduled on its coordinates.

## Tests

```bash
python -m unittest emwrap.tests.test_wizards
python -m unittest emwrap.tests.test_mask_draw
python -m unittest emwrap.tests.test_manual_pick
python -m unittest emwrap.tests.test_score_maps
python -m unittest emwrap.tests.test_extract_coordinates
```

The tests build a temporary project with STAR and MRC files and check form
tagging, the adaptors, and the error cases. Add a test for each new wizard and
adaptor.

## Adding a wizard: checklist

1. Write the `Wizard` subclass, generic in `emwrap/base/wizards.py` or
   tool-specific in `emwrap/<pkg>/wizards.py`.
2. Write a `WizardAdaptor` for each job type in that tool's `wizards.py`.
3. Add the `wizards` entry to each job form JSON.
4. Add the emflow component and register it in `WIZARD_COMPONENTS`.
5. Add unit tests (emwrap) and a fake in `dev/fakeService.js` (emflow).
6. Rebuild emflow and copy the bundle to EMhub (`./build_and_copy.sh`).
7. Update this page and the emflow-components skill.
