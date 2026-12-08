import tempfile
import unittest
from pathlib import Path

from benchmark.roles.release_work import bounded_directory


class ReleaseBoundsTests(unittest.TestCase):
    def test_only_an_exact_child_is_allowed(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve()
            self.assertEqual(bounded_directory(root,root/'trial'),root/'trial')
            for unsafe in (root,root.parent,root/'trial'/'nested',root/'..'/'outside'):
                with self.subTest(path=unsafe):
                    with self.assertRaisesRegex(AssertionError,'exact parent'):
                        bounded_directory(root,unsafe)


if __name__=='__main__':
    unittest.main()
