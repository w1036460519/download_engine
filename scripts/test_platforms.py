"""Tests for the platform selection used by workflow_dispatch."""
import itertools
import os
from pathlib import Path
import unittest
from unittest.mock import patch

import build_native
from platforms import PLATFORMS, select


class SelectionTest(unittest.TestCase):
    def test_android_tools_match_host_and_leave_host_compiler_alone(self):
        for host in ("darwin", "linux"):
            with self.subTest(host=host), patch.object(build_native.sys, "platform", host), \
                    patch.object(Path, "is_file", return_value=True):
                env = {"ANDROID_NDK_HOME": "ndk", "CC": "host-clang"}
                build_native.android_env("aarch64-linux-android", env)
                tools = Path("ndk/toolchains/llvm/prebuilt") / (host + "-x86_64") / "bin"
                self.assertEqual(env["CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER"],
                                 str(tools / "aarch64-linux-android28-clang"))
                self.assertEqual(env["AR_aarch64_linux_android"], str(tools / "llvm-ar"))
                self.assertEqual(env["CC"], "host-clang")

    def test_build_workflow_preserves_msvc_platform(self):
        # Windows merges PLATFORM with the MSVC environment variable Platform.
        workflow = Path(__file__).resolve().parents[1] / ".github/workflows/build.yml"
        text = workflow.read_text(encoding="utf-8")
        self.assertNotRegex(text, r"(?im)^\s*platform\s*:|\$\{?platform\b")

    def test_windows_rejects_git_link_before_compiling(self):
        tools = Path("Visual Studio/VC/Tools/MSVC/14.52")
        env = {"GITHUB_ACTIONS": "true", "VCToolsInstallDir": str(tools)}
        with patch.dict(os.environ, env), patch.object(build_native, "build") as compile_target:
            for p in select({"windows-x64": True, "windows-arm64": True}):
                with self.subTest(platform=p.name), patch("shutil.which", return_value="Git/usr/bin/link.exe"):
                    with self.assertRaisesRegex(RuntimeError, "Expected MSVC link.exe"):
                        build_native.package(p)
            compile_target.assert_not_called()

    def test_windows_accepts_native_msvc_linkers(self):
        tools = Path("Visual Studio/VC/Tools/MSVC/14.52")
        with patch.dict(os.environ, {"VCToolsInstallDir": str(tools)}):
            for arch in ("x64", "arm64"):
                linker = tools / "bin" / ("Host" + arch) / arch / "link.exe"
                with self.subTest(arch=arch), patch("shutil.which", return_value=str(linker)):
                    build_native.check_msvc_linker()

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
