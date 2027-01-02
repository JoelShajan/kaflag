import argparse
import unittest

from package import release_version


class VersionTest(unittest.TestCase):
    def test_release_and_candidate(self):
        for version in ("v1.0.0", "v1.3.10", "v1.0.0-rc.1", "v1.2.0-rc.12"):
            with self.subTest(version=version):
                self.assertEqual(release_version(version), version)

    def test_invalid_versions(self):
        for version in ("", "latest", "1.0.0", "v1.0", "v1.01.0", "v1.0.00",
                        "v0.1.0-preview.2", "v1.0.0-rc.0", "v1.0.0-rc.01",
                        "v1.0.0+local", "v1.0.0\n", "v1.0.0/other"):
            with self.subTest(version=version), self.assertRaises(argparse.ArgumentTypeError):
                release_version(version)
