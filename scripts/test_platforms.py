"""Tests for the platform selection used by workflow_dispatch."""
import itertools
from pathlib import Path
import unittest

from platforms import PLATFORMS, select


class SelectionTest(unittest.TestCase):
    def test_build_workflow_preserves_msvc_platform(self):
        # Windows merges PLATFORM with MSVC's Platform, but Bash looks up exact case.
        workflow = Path(__file__).resolve().parents[1] / ".github/workflows/build.yml"
        text = workflow.read_text(encoding="utf-8")
        self.assertNotRegex(text, r"(?im)^\s*platform\s*:|\$\{?platform\b")

    def test_complete_matrix(self):
        entries = select({"all": True})
        self.assertEqual(len(entries), 9)
        self.assertEqual(len({p.name for p in entries}), 9)
        self.assertEqual(len({t for p in entries for t in p.targets.split()}), 11)

    def test_libraries_do_not_overwrite_engine_packages(self):
        names = {p.library for p in PLATFORMS}
        self.assertEqual(len(names), len(PLATFORMS))
        self.assertTrue(names.isdisjoint(f"download-{p.name}.{p.extension}" for p in PLATFORMS))
        self.assertIn("download-kernel-macos-universal.dylib", names)

    def test_all_nonempty_subsets_preserve_exact_platforms(self):
        for flags in itertools.product([False, True], repeat=len(PLATFORMS)):
            if not any(flags):
                continue
            requested = dict(zip((p.name for p in PLATFORMS), flags))
            selected = select({"all": False, **requested})
            self.assertEqual([p.name for p in selected], [k for k, v in requested.items() if v])

    def test_invalid_input_fails_closed(self):
        for inputs in ({}, {"all": False}, {"all": True, "linux-x64": True},
                       {"other": True}, {"all": "false"}, {"linux-x64": 1}, None):
            with self.subTest(inputs=inputs), self.assertRaises(ValueError):
                select(inputs)


if __name__ == "__main__":
    unittest.main()
