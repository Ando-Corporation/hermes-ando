import hashlib
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest

from release import package, verify


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "repo"
        self.root.mkdir()
        files = {"LICENSE": "MIT\n", "__init__.py": "# plugin\n",
                 "plugin.yaml": 'name: ando-platform\nversion: "0.2.14"\n',
                 "plugin/plugin.yaml": 'name: ando-platform\nversion: "0.2.14"\n'}
        for name, data in files.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(data)
        self.manifest = {"version": "0.2.14", "ando_commit": "a" * 40,
                         "source_dirty": False, "license_supplied": True,
                         "sha256": {p: hashlib.sha256(s.encode()).hexdigest() for p, s in files.items()}}
        self.write_manifest()
        self.git("init", "-q")
        self.git("add", ".")
        self.git("-c", "user.name=CI", "-c", "user.email=ci@example.invalid", "commit", "-qm", "Fixture")
        self.commit = self.git("rev-parse", "HEAD").strip()

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True)

    def write_manifest(self):
        (self.root / "release-manifest.json").write_text(json.dumps(self.manifest))

    def test_packages_only_verified_files_with_reproducible_bytes(self):
        (self.root / "private-credential.json").write_text("must not ship")
        a, b = Path(self.temp.name) / "a", Path(self.temp.name) / "b"
        package(self.root, a, self.commit)
        package(self.root, b, self.commit)
        filename = "hermes-ando-0.2.14.tar.gz"
        self.assertEqual((a / filename).read_bytes(), (b / filename).read_bytes())
        with tarfile.open(a / filename) as archive:
            self.assertEqual(set(archive.getnames()),
                             {"hermes-ando/" + p for p in self.manifest["sha256"]} |
                             {"hermes-ando/release-manifest.json"})

    def test_wrong_commit_and_changed_file_fail(self):
        with self.assertRaisesRegex(ValueError, "Checkout"):
            verify(self.root, "b" * 40)
        (self.root / "__init__.py").write_text("changed")
        with self.assertRaisesRegex(ValueError, "Hash mismatch"):
            verify(self.root, self.commit)

    def test_private_path_and_unmanifested_tracked_file_fail(self):
        self.manifest["sha256"]["../private"] = "a" * 64
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "Unsafe"):
            verify(self.root, self.commit)
        del self.manifest["sha256"]["../private"]
        self.write_manifest()
        (self.root / "hidden.py").write_text("unexpected")
        self.git("add", "hidden.py")
        with self.assertRaisesRegex(ValueError, "Unmanifested"):
            verify(self.root, self.commit)

    def test_dirty_source_and_missing_license_fail(self):
        for key, value in (("source_dirty", True), ("license_supplied", False)):
            with self.subTest(key=key):
                old = self.manifest[key]
                self.manifest[key] = value
                self.write_manifest()
                with self.assertRaisesRegex(ValueError, "clean source"):
                    verify(self.root, self.commit)
                self.manifest[key] = old

    def test_modified_manifest_cannot_resign_a_changed_payload(self):
        (self.root / "__init__.py").write_text("changed")
        self.manifest["sha256"]["__init__.py"] = hashlib.sha256(b"changed").hexdigest()
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "tracked modifications"):
            verify(self.root, self.commit)


if __name__ == "__main__":
    unittest.main()
