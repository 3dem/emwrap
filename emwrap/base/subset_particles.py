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

""" A subset of the particles of a TomoCoordinates / TomoParticles set
(emw-subset-particles), as emw-subset-ts makes subsets of tomograms. The
selection, by 'mode':

    0  Random selection of M particles (and the tomograms they belong to).
    1  Remove duplicate / near-edge particles: those closer than
       'edge_distance' to the tomogram box edges and, of the others, the
       duplicates (closer than 'duplicates_distance' to each other: the one
       with the highest score is kept, or the last one, as Relion's 'remove
       duplicates'; coordinates_compare.remove_duplicates).
    2  Remove by tomogram mask: keep the particles inside the mask of their
       tomogram, or outside of it. The masks are those of the tomograms
       (the emwTomoMask column, on the tomogram grid: emw-apply-mask,
       emw-mask-draw, emw-maskseg) of the input set, or of another tomograms
       set ('masks_tomograms'). A particle is inside where the mask is >=
       'threshold' (apply_mask.process_tomogram, see its module for the
       geometry). The tomograms without a mask keep all their particles, are
       left out, or make the job fail ('no_mask').
    3  Explicit tomogram names list     All the particles of the tomograms
    4  Match names from a second set    chosen by name, as emw-subset-ts
    5  Exclude names from a second set  does and with its code and params
                                        (SubsetTsPipeline._resolveSubsetNames).

Modes 0 and 1 were modes of emw-subset-ts (3 and 5), and mode 2 was done by
emw-apply-mask with coordinates as its input.

Output, written as emw-subset-ts does (SubsetTsPipeline._writeSubset):
optimisation_set.star with the particles.star of the selected particles and
tomograms.star (mode 2: with the masks used, emwTomoMask). info.json summary:
the counts.
"""

import random

from emtools.utils import Color
from emtools.metadata import StarFile, RelionStar

from emwrap.base.apply_mask import (
    MaskError, NO_MASK_CHOICES, NO_MASK_KEEP, NO_MASK_ERROR, exclude_masks,
    mask_params, parse_names, process_tomogram, set_mask_column, tomogram_dims,
    tomogram_masks)
from emwrap.base.subset_ts import (SubsetTsPipeline, MODE_EXPLICIT_NAMES,
                                   MODE_MATCH_SET, MODE_EXCLUDE_SET)
from emwrap.base.wizards import to_float

MODE_RANDOM = 0
MODE_DUPLICATES = 1
MODE_MASK = 2
MODE_NAMES = 3
MODE_MATCH = 4
MODE_EXCLUDE = 5
MODES = {MODE_RANDOM: 'Random selection of M particles',
         MODE_DUPLICATES: 'Remove duplicate / near-edge particles',
         MODE_MASK: 'Remove by tomogram mask',
         MODE_NAMES: 'Explicit tomogram names list',
         MODE_MATCH: 'Match names from a second set',
         MODE_EXCLUDE: 'Exclude names from a second set'}
# The modes that choose tomograms by name: those of emw-subset-ts, with its
# params ('subset_tomo_names', 'subset_match_set', 'subset_exclude_set')
TOMOGRAM_MODES = {MODE_NAMES: MODE_EXPLICIT_NAMES, MODE_MATCH: MODE_MATCH_SET,
                  MODE_EXCLUDE: MODE_EXCLUDE_SET}

# mask_keep: the particles kept by the masks
KEEP_INSIDE = 0
KEEP_OUTSIDE = 1


class SubsetParticlesPipeline(SubsetTsPipeline):
    """ emw-subset-particles: the particles to keep (self.particleIndexes)
    and their tomograms (self.subsetNames) are chosen here, by 'mode'
    (self.selection, see the module doc); the output is the one of
    emw-subset-ts. """
    name = 'emw-subset-particles'

    def __init__(self, args, output):
        mode = self._parseEnum(args.get('mode'), 'mode', tuple(MODES))
        # self.mode is the one of emw-subset-ts: its own for the modes that
        # choose tomograms by name (it reads their params), else unused (the
        # selection is made here, _prepareDeselection)
        args = dict(args)
        args['mode'] = str(TOMOGRAM_MODES.get(mode, MODE_EXPLICIT_NAMES))
        SubsetTsPipeline.__init__(self, args, output)
        self.selection = mode
        self.excludedTiltsMap = {}  # Tilts are excluded by emw-subset-ts
        a = self._args
        if mode == MODE_RANDOM:
            self.randomParticles = self._parseRandomCount(
                a.get('random_particles'), 'random_particles', 'particles')
            self.randomSeed = self._parseRandomSeed(a.get('random_seed'))
        elif mode == MODE_DUPLICATES:
            # Particles closer than this distance (A) are duplicates, and
            # those closer than edgeDistance (A) to the tomogram edges are
            # removed
            self.duplicatesDistance = self._parseDistance(
                a.get('duplicates_distance'), 'duplicates_distance')
            self.edgeDistance = self._parseDistance(
                a.get('edge_distance'), 'edge_distance')
            if not self.duplicatesDistance and not self.edgeDistance:
                raise Exception("'Remove duplicate / near-edge particles' needs a "
                                "'duplicates_distance' and/or an 'edge_distance' "
                                "(Angstrom).")
        elif mode == MODE_MASK:
            self.masksTomograms = (a.get('masks_tomograms') or '').strip()
            self.excludeNames = parse_names(a.get('exclude_masks'))
            threshold = to_float(a.get('threshold'))
            self.threshold = 0.5 if threshold is None else threshold
            self.invert = self._parseEnum(a.get('mask_keep'), 'mask_keep',
                                          (KEEP_INSIDE, KEEP_OUTSIDE)) == KEEP_OUTSIDE
            self.noMask = self._parseEnum(a.get('no_mask'), 'no_mask', NO_MASK_CHOICES)
            self.masks = {}  # {tomoName: mask (project path)}, for the column

    def _particlesTable(self):
        """ The particles table of the input set (an optimisation set). """
        inputStar = self.inputSet
        if not RelionStar.isTomoOptimisationSet(inputStar):
            raise Exception(
                "emw-subset-particles takes TomoCoordinates or TomoParticles "
                f"(an optimisation_set STAR file), got: {inputStar}. For a "
                "subset of tomograms or tilt series use emw-subset-ts.")
        ptsStar = self._getParticlesStar(inputStar)
        if not RelionStar.isTomoParticles(ptsStar):
            raise Exception(
                f"{ptsStar} is not a compliant tomography particles STAR file.")
        return StarFile.getTableFromFile(RelionStar.TOMO_PARTICLES_TABLE, ptsStar)

    # ---------------------- The modes ---------------------------------
    def _resolveRandomParticles(self, particlesTable):
        """ Randomly pick self.randomParticles particles
        (self.particleIndexes); the tomograms are those they belong to. """
        allTomoNames = self._resolveAllTomoNames(self.inputSet)
        # Only the particles of tomograms present in the set can be written.
        candidates = [i for i, row in enumerate(particlesTable)
                      if row.rlnTomoName in allTomoNames]

        if self.randomParticles > len(candidates):
            raise Exception(
                f"'random_particles' ({self.randomParticles}) is greater "
                "than the number of particles available in the input "
                f"set ({len(candidates)})."
            )
        rng = random.Random(self.randomSeed)
        self.particleIndexes = set(rng.sample(candidates, self.randomParticles))
        self.subsetNames = {particlesTable[i].rlnTomoName
                            for i in self.particleIndexes}
        seedMsg = f", seed={self.randomSeed}" if self.randomSeed is not None else ""
        self.log(f"Randomly selected {Color.green(self.randomParticles)} / "
                 f"{Color.bold(len(candidates))} particle(s){seedMsg}, from "
                 f"{Color.green(len(self.subsetNames))} / "
                 f"{Color.bold(len(allTomoNames))} tomogram(s).")
        self.info['summary'] = {'particles': len(candidates),
                                'kept': self.randomParticles,
                                'seed': self.randomSeed}

    def _resolveDuplicates(self, particlesTable):
        """ Keep the particles (self.particleIndexes) not closer than
        self.edgeDistance to the tomogram box edges and, of the others, not
        duplicates, computing the distances between the particles of each
        tomogram: of those within self.duplicatesDistance of each other, the
        one with the highest score is kept, or without a score, the last one
        (as Relion's 'remove duplicates'), see
        coordinates_compare.remove_duplicates. Every tomogram is kept. """
        from emwrap.base.coordinates_compare import remove_duplicates, tomo_geometry

        # For pixel coordinates and the edges
        tomograms = tomo_geometry(self.projectFile(self._getTomogramsStar(self.inputSet)))
        kept, scoreColumn, nEdge, nDup = remove_duplicates(
            particlesTable, self.duplicatesDistance, tomograms, self.edgeDistance)
        self.particleIndexes = set(kept)
        self.subsetNames = self._resolveAllTomoNames(self.inputSet)
        total = len(particlesTable)
        if self.edgeDistance:
            self.log(f"Edge distance: {Color.green(self.edgeDistance)} A, removing "
                     f"{Color.warn(nEdge)} of {total} particles near the edges")
        if self.duplicatesDistance:
            self.log(f"Duplicates distance: {Color.green(self.duplicatesDistance)} A, "
                     f"removing {Color.warn(nDup)} duplicates (kept the "
                     + (f"highest {scoreColumn})" if scoreColumn
                        else "last one, no score)"))
        self.info['summary'] = {
            'distance': self.duplicatesDistance, 'edge_distance': self.edgeDistance,
            'particles': total, 'near_edge': nEdge, 'duplicates': nDup,
            'kept': len(kept), 'score_column': scoreColumn}

    def _findMasks(self, tomoNames):
        """ {tomoName: mask} (as in the file) of the tomograms: of the input
        set, or of 'masks_tomograms'. """
        source = self.masksTomograms or self.inputSet
        table = self._readGlobalTable(self.projectFile(self._getTomogramsStar(source)))
        try:
            masks = tomogram_masks(table, tomoNames)
        except MaskError as e:
            raise Exception(
                f"The tomograms of {source} have {e}: " + (
                    "use tomograms with masks (e.g. of emw-apply-mask, "
                    "emw-mask-draw or emw-maskseg)." if self.masksTomograms else
                    "select the tomograms set with the masks ('Tomograms with "
                    "the masks': e.g. of emw-apply-mask, emw-mask-draw or "
                    "emw-maskseg)."))
        self.log(f"Masks from {Color.bold(source)}: {Color.green(len(masks))} of "
                 f"the {len(tomoNames)} tomograms")
        return masks

    def _resolveMasks(self, particlesTable):
        """ Keep the particles (self.particleIndexes) inside the mask of
        their tomogram, or outside of it (self.invert). The tomograms
        without a mask: by self.noMask. """
        from emwrap.base.coordinates_compare import tomo_positions, tomo_geometry

        tomoStar = self.projectFile(self._getTomogramsStar(self.inputSet))
        tomoRows = {r.rlnTomoName: r for r in self._readGlobalTable(tomoStar)}
        masks = self._findMasks(set(tomoRows))
        excluded = []
        if self.excludeNames:
            masks, excluded, unknown = exclude_masks(masks, self.excludeNames)
            self.log(f"Excluded masks: {Color.bold(len(excluded))} "
                     f"({', '.join(excluded)})")
            if unknown:
                self.log(Color.warn(f"{len(unknown)} excluded names are not of any "
                                    f"mask: {', '.join(unknown)}"))
        missing = sorted(set(tomoRows) - set(masks))
        if missing:
            msg = (f"{len(missing)} of {len(tomoRows)} tomograms have no mask: "
                   f"{', '.join(missing[:10])}{' ...' if len(missing) > 10 else ''}")
            # The excluded ones do not make the job fail
            if self.noMask == NO_MASK_ERROR and set(missing) - set(excluded):
                raise Exception(msg)
            self.log(Color.warn(msg + (", their particles are all kept."
                                       if self.noMask == NO_MASK_KEEP
                                       else ", they are left out.")))
        if not masks:
            raise Exception("No tomogram has a mask.")
        self.log(f"Threshold: {Color.bold(self.threshold)}, keeping the particles "
                 f"{Color.bold('outside' if self.invert else 'inside')} of the masks",
                 flush=True)

        positions = tomo_positions(particlesTable, tomo_geometry(tomoStar))
        params = mask_params(self.threshold, self.invert)
        kept, perTomo, keptNames = [], {}, set()
        for tomoName in sorted(tomoRows):
            rows = positions.get(tomoName)
            if tomoName not in masks:
                if self.noMask == NO_MASK_KEEP:
                    keptNames.add(tomoName)
                    if rows is not None:
                        kept.extend(rows[0] - 1)
                continue
            row = tomoRows[tomoName]
            tomoAngpix = RelionStar.getTomoPixelSize(row)
            if not tomoAngpix:
                raise Exception(f"Tomogram {tomoName} has no pixel size "
                                "(rlnTomoTiltSeriesPixelSize).")
            result = process_tomogram({
                'tomo': tomoName, 'mask': self.projectFile(masks[tomoName]),
                'tomo_angpix': tomoAngpix, 'dims': tomogram_dims(row, self.project),
                'positions': None if rows is None else (rows[0], rows[1]),
                'output': None, 'params': params})
            if 'error' in result:
                raise Exception(result['error'])
            kept.extend(result['kept'])
            self.log(result['text'], flush=True)
            perTomo[tomoName] = dict(result['info'], mask=masks[tomoName])
            self.masks[tomoName] = masks[tomoName]
            # Tomograms without selected particles are still kept
            keptNames.add(tomoName)

        self.subsetNames = keptNames
        self.particleIndexes = set(int(i) for i in kept)
        self.info['summary'] = {
            'tomograms': len(tomoRows), 'with_mask': len(perTomo),
            'without_mask': len(missing), 'excluded_masks': excluded,
            'threshold': self.threshold, 'invert': self.invert,
            'particles': len(particlesTable), 'kept': len(self.particleIndexes),
            'tomos': perTomo}
        self.log(f"Kept particles: {Color.green(len(self.particleIndexes))} "
                 f"/ {len(particlesTable)}")
        if not self.particleIndexes:
            raise Exception("No particle is kept by the masks.")

    # ---------------------- The job -----------------------------------
    def _prepareDeselection(self):
        particlesTable = self._particlesTable()
        self.log(f"Mode: {Color.bold(MODES[self.selection])}")
        if self.selection == MODE_RANDOM:
            self._resolveRandomParticles(particlesTable)
        elif self.selection == MODE_DUPLICATES:
            self._resolveDuplicates(particlesTable)
        elif self.selection == MODE_MASK:
            self._resolveMasks(particlesTable)
        else:
            # The tomograms by name, as emw-subset-ts: all their particles
            if self.selection == MODE_NAMES and not self.subsetNames:
                raise Exception("Missing or empty parameter 'subset_tomo_names': "
                                "the names (rlnTomoName) of the tomograms whose "
                                "particles are kept.")
            self._resolveSubsetNames(self.inputSet)
            kept = sum(1 for r in particlesTable if r.rlnTomoName in self.subsetNames)
            self.log(f"Kept particles: {Color.green(kept)} / {len(particlesTable)}, "
                     f"of {Color.green(len(self.subsetNames))} tomogram(s)")
            self.info['summary'] = {'particles': len(particlesTable), 'kept': kept,
                                    'tomograms': len(self.subsetNames)}
        self.info['summary']['mode'] = MODES[self.selection]

    def _writeSubset(self):
        SubsetTsPipeline._writeSubset(self)
        if self.selection == MODE_MASK:
            # The masks used, also when they are of another tomograms set
            set_mask_column(self.join('tomograms.star'), self.masks)


if __name__ == '__main__':
    SubsetParticlesPipeline.main()
