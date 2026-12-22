"""使用真实压缩包和模拟的 gh 命令验证发布流程，不访问 GitHub。"""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from platforms import PLATFORMS
from publish import collect, publish


class ReleaseTest(unittest.TestCase):
    tag = "kernel-v0.1.1"
    commit = "a" * 40

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for p in PLATFORMS:
            self.package(p)

    def package(self, p, data=b"library", member=None):
        with tarfile.open(self.root / (p.library + ".tar.gz"), "w:gz") as tar:
            entry = tarfile.TarInfo(member or p.library)
            entry.size = len(data)
            tar.addfile(entry, io.BytesIO(data))

    def test_requires_all_libraries(self):
        (self.root / (PLATFORMS[-1].library + ".tar.gz")).unlink()
        with self.assertRaises(ValueError):
            collect(self.root, self.tag)

    def test_rejects_empty_or_legacy_library_and_bad_tag(self):
        with self.assertRaises(ValueError):
            collect(self.root, "engine-v0.1.1")
        for data, name in [(b"", None), (b"old", "old.dll")]:
            self.package(PLATFORMS[0], data, name)
            with self.assertRaises(ValueError):
                collect(self.root, self.tag)

    def draft(self):
        return {"tag_name": self.tag, "draft": True, "target_commitish": self.commit}

    @patch("publish.gh")
    def test_create_and_resume(self, gh):
        files = collect(self.root, self.tag)
        self.assertEqual([p.name for p in files], [f"{self.tag}-{p.name}.tar.gz" for p in PLATFORMS])
        assets = [{"name": p.name, "state": "uploaded",
                   "digest": "sha256:" + hashlib.sha256(p.read_bytes()).hexdigest()} for p in files]
        for existing in ([], [self.draft()]):
            gh.reset_mock()
            gh.side_effect = [json.dumps([existing])] + ([] if existing else ["created"]) + [
                "", "https://example.invalid", json.dumps(assets), ""]
            publish(self.tag, self.commit, files)
            gh.assert_any_call("release", "upload", self.tag, *map(str, files), "--clobber")
            gh.assert_called_with("release", "edit", self.tag, "--draft=false", "--latest=false")

    @patch("publish.gh")
    def test_never_replaces_published_or_unrelated_draft(self, gh):
        files = collect(self.root, self.tag)
        for item in [dict(self.draft(), draft=False), dict(self.draft(), target_commitish="other")]:
            gh.reset_mock()
            gh.return_value = json.dumps([[item]])
            with self.assertRaises(RuntimeError):
                publish(self.tag, self.commit, files)
            self.assertEqual(gh.call_count, 1)

    @patch("publish.gh")
    def test_failure_leaves_draft_unpublished(self, gh):
        files = collect(self.root, self.tag)
        for responses in [[subprocess.CalledProcessError(1, "gh")], ["", "url", "[]"]]:
            gh.reset_mock()
            gh.side_effect = [json.dumps([[self.draft()]])] + responses
            with self.assertRaises((subprocess.CalledProcessError, RuntimeError)):
                publish(self.tag, self.commit, files)
            self.assertFalse(any(c.args[:2] == ("release", "edit") for c in gh.call_args_list))
