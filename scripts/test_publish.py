"""Release tests use an in-memory stand-in. No GitHub credentials or network."""
import io
from pathlib import Path
import tarfile
import tempfile
import unittest

from platforms import PLATFORMS, select
from publish import collect, digest, replace


class Release:
    def __init__(self, draft=True):
        self.draft = draft
        self.entries = {}
        self.sequence = 0
        self.corrupt = False
        self.fail_target = None

    def release(self):
        return self.draft

    def publish(self):
        self.draft = False

    def assets(self):
        return {x["name"]: x.copy() for x in self.entries.values()}

    def upload(self, paths):
        for path in paths:
            self.sequence += 1
            self.entries[self.sequence] = dict(id=self.sequence, name=path.name, state="uploaded",
                                               digest="corrupt" if self.corrupt else digest(path))

    def rename(self, asset_id, name):
        if self.fail_target == name:
            self.fail_target = None
            raise RuntimeError("injected failure")
        if name in self.assets():
            raise RuntimeError("duplicate asset")
        self.entries[asset_id]["name"] = name

    def remove(self, asset_id):
        del self.entries[asset_id]


class ReleaseTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.remote = Release()
        self.version = "kernel-v0.1.0"
        self.subset = select({"ios-arm64": True, "windows-x64": True})
        for p in PLATFORMS:
            self.package(p, b"old")

    def package(self, p, data, member=None):
        output = self.root / ("kernel-" + p.name)
        output.mkdir(exist_ok=True)
        with tarfile.open(output / (p.library + ".tar.gz"), "w:gz") as tar:
            entry = tarfile.TarInfo(member or p.library)
            entry.size = len(data)
            tar.addfile(entry, io.BytesIO(data))

    def prepare(self):
        replace(self.remote, collect(self.root, PLATFORMS, self.version), "10-1")
        self.assertFalse(self.remote.draft)
        for p in self.subset:
            self.package(p, b"new")
        return collect(self.root, self.subset, self.version)

    def test_partial_replacement_preserves_other_seven_assets(self):
        files = self.prepare()
        before = self.remote.assets()
        replace(self.remote, files, "11-1")
        after = self.remote.assets()
        self.assertEqual(len(after), 9)
        self.assertEqual(before.keys(), after.keys())
        for name in before:
            if name in files:
                self.assertNotEqual(before[name]["id"], after[name]["id"])
                self.assertEqual(after[name]["digest"], digest(files[name]))
            else:
                self.assertEqual(before[name], after[name])

    def test_new_version_can_start_with_one_platform(self):
        files = collect(self.root, self.subset[:1], "kernel-v0.2.0")
        replace(self.remote, files, "12-1")
        self.assertFalse(self.remote.draft)
        self.assertEqual(list(self.remote.assets()), ["kernel-v0.2.0-ios-arm64.tar.gz"])

    def test_reject_bad_package_before_release(self):
        self.package(self.subset[0], b"")
        with self.assertRaises(ValueError):
            collect(self.root, self.subset, self.version)
        with self.assertRaises(ValueError):
            collect(self.root, PLATFORMS, "engine-v0.1.0")

    def test_reject_legacy_library_inside_renamed_package(self):
        p = self.subset[0]
        self.package(p, b"old engine", member=f"download-{p.name}.{p.extension}")
        with self.assertRaisesRegex(ValueError, "Incorrect archive contents"):
            collect(self.root, self.subset, self.version)

    def test_bad_upload_preserves_old_assets(self):
        files = self.prepare()
        before = self.remote.assets()
        self.remote.corrupt = True
        with self.assertRaisesRegex(RuntimeError, "Upload verification failed"):
            replace(self.remote, files, "13-1")
        self.assertEqual(self.remote.assets(), before)

    def test_rollback_after_second_asset_fails(self):
        files = self.prepare()
        before = self.remote.assets()
        self.remote.fail_target = list(files)[1]
        with self.assertRaisesRegex(RuntimeError, "injected failure"):
            replace(self.remote, files, "14-1")
        self.assertEqual(self.remote.assets(), before)


if __name__ == "__main__":
    unittest.main()
