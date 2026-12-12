"""
ProcessingConfig.get_projects_root: EMWRAP_CONFIG['projects_root'], the root
of the folder browser when creating a project in EMhub.

    python -m unittest emwrap.tests.test_config_projects_root
"""
import os
import tempfile
import unittest
import unittest.mock

from emwrap.base.config import ProcessingConfig


class TestProjectsRoot(unittest.TestCase):

    def _root(self, config):
        with unittest.mock.patch.object(ProcessingConfig, '_config', config):
            return ProcessingConfig.get_projects_root()

    def test_projects_root(self):
        self.assertIsNone(self._root({}))
        self.assertIsNone(self._root({'projects_root': ''}))
        self.assertIsNone(self._root({'projects_root': '/does/not/exist'}))
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(self._root({'projects_root': tmp + '/'}),
                             os.path.abspath(tmp))
            # A file is not a root
            f = os.path.join(tmp, 'file.txt')
            open(f, 'w').close()
            self.assertIsNone(self._root({'projects_root': f}))
        self.assertEqual(self._root({'projects_root': '~'}),
                         os.path.expanduser('~'))


if __name__ == '__main__':
    unittest.main()
