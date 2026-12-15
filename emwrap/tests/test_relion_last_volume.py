# **************************************************************************
# *
# * Authors:     Daniel Marchan Torres (daniel.marchan@stjude.org)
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

""" Volume shown by the species mask wizard for a Relion _data.star. """

import os
import tempfile
import unittest

from emwrap.warp.wizards import relion_last_volume, WizardError


class _Project:
    def __init__(self, path):
        self.path = path

    def join(self, *p):
        return os.path.join(self.path, *p)


class TestRelionLastVolume(unittest.TestCase):
    def _project(self, *files):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        os.makedirs(os.path.join(tmp.name, 'Refine3D/job001'))
        for fn in files:
            open(os.path.join(tmp.name, 'Refine3D/job001', fn), 'w').close()
        return _Project(tmp.name)

    def test_final_volume(self):
        p = self._project('run_class001.mrc', 'run_it025_half1_class001.mrc')
        self.assertEqual(relion_last_volume(p, 'Refine3D/job001/run_data.star'),
                         'Refine3D/job001/run_class001.mrc')

    def test_intermediate_refine_iteration(self):
        """ An auto-refine iteration only has half maps. """
        p = self._project('run_it024_half1_class001.mrc',
                          'run_it025_half1_class001.mrc',
                          'run_it025_half2_class001.mrc')
        self.assertEqual(
            relion_last_volume(p, 'Refine3D/job001/run_it025_data.star'),
            'Refine3D/job001/run_it025_half1_class001.mrc')

    def test_classification_iteration(self):
        p = self._project('run_it025_class001.mrc')
        self.assertEqual(
            relion_last_volume(p, 'Refine3D/job001/run_it025_data.star'),
            'Refine3D/job001/run_it025_class001.mrc')

    def test_running_job_uses_last_iteration(self):
        p = self._project('run_it009_half1_class001.mrc',
                          'run_it010_half1_class001.mrc',
                          'run_it010_class001.mrc')
        self.assertEqual(relion_last_volume(p, 'Refine3D/job001/run_data.star'),
                         'Refine3D/job001/run_it010_class001.mrc')
        p = self._project('run_it009_half1_class001.mrc',
                          'run_it010_half1_class001.mrc')
        self.assertEqual(relion_last_volume(p, 'Refine3D/job001/run_data.star'),
                         'Refine3D/job001/run_it010_half1_class001.mrc')

    def test_no_volume(self):
        p = self._project('run_it010_half2_class001.mrc')
        with self.assertRaises(WizardError):
            relion_last_volume(p, 'Refine3D/job001/run_data.star')


if __name__ == '__main__':
    unittest.main()
