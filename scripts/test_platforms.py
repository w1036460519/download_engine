"""验证全平台构建矩阵和各平台编译环境。"""
import json
import subprocess
import sys
import tempfile
import os
from pathlib import Path
import unittest
from unittest.mock import patch

import build_native
from platforms import PLATFORMS, build_targets


class PlatformTest(unittest.TestCase):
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
            for p in (target for target in PLATFORMS if target.msvc):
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

    def test_desktop_smoke_and_package_are_independent(self):
        platform = next(p for p in PLATFORMS if p.name == "linux-x64")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            library = root / "lib.so"
            library.write_bytes(b"test")
            archive = root / (platform.library + ".tar.gz")
            with patch.object(build_native, "OUT", root), patch.object(
                build_native, "build", return_value=library
            ), patch.object(subprocess, "run") as run:
                build_native.package(platform, smoke_only=True)
                run.assert_called_once_with(
                    [sys.executable, build_native.ROOT / "scripts/smoke_native.py", root / platform.library],
                    check=True,
                )
                self.assertFalse(archive.exists())
                run.reset_mock()
                build_native.package(platform)
                run.assert_not_called()
                self.assertTrue(archive.is_file())

    def test_complete_matrix(self):
        entries = PLATFORMS
        self.assertEqual(len(entries), 9)
        self.assertEqual(len({p.name for p in entries}), 9)
        self.assertEqual(len({t for p in entries for t in p.targets.split()}), 11)

    def test_libraries_do_not_overwrite_engine_packages(self):
        names = {p.library for p in PLATFORMS}
        self.assertEqual(len(names), len(PLATFORMS))
        self.assertTrue(names.isdisjoint(f"download-{p.name}.{p.extension}" for p in PLATFORMS))
        self.assertIn("download-kernel-macos-universal.dylib", names)

    def test_debug_targets_and_release_guard(self):
        self.assertEqual(build_targets("all", True), PLATFORMS)
        for name, count in (("macos", 1), ("ios", 2), ("windows", 2), ("linux", 2), ("android", 2)):
            targets = build_targets(name, False)
            self.assertEqual(len(targets), count)
            self.assertTrue(all(t.name.startswith(name + "-") for t in targets))
            with self.assertRaises(ValueError):
                build_targets(name, True)
        with self.assertRaises(ValueError):
            build_targets("unknown", False)

    def test_workflow_generates_all_targets_without_inputs(self):
        script = Path(__file__).with_name("platforms.py")
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "outputs"
            subprocess.run([sys.executable, "-B", str(script)], check=True,
                           env={**os.environ, "GITHUB_OUTPUT": str(output), "PYTHONUTF8": "1"})
            values = dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())
        self.assertRegex(values["tag"], r"^kernel-v[0-9]+\.[0-9]+\.[0-9]+$")
        desktop = json.loads(values["desktop"])["include"]
        self.assertEqual({item["name"] for item in desktop}, {
            "macos-universal", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64",
        })
        matrix = json.loads(values["matrix"])["include"]
        self.assertEqual([item["library"] for item in matrix], [p.library for p in PLATFORMS])


if __name__ == "__main__":
    unittest.main()
