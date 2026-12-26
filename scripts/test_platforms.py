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
from platforms import PLATFORMS, build_targets, workflow_matrix


class PlatformTest(unittest.TestCase):
    def test_android_tools_match_host_and_leave_host_compiler_alone(self):
        for host in ("darwin", "linux"):
            with self.subTest(host=host), patch.object(build_native.sys, "platform", host), \
                    patch.object(Path, "is_file", return_value=True), \
                    patch.object(Path, "read_text", return_value='{"min": 23}'):
                env = {"ANDROID_NDK_HOME": "old", "ANDROID_NDK_LATEST_HOME": "ndk", "CC": "host-clang"}
                build_native.android_env("aarch64-linux-android", env)
                tools = Path("ndk/toolchains/llvm/prebuilt") / (host + "-x86_64") / "bin"
                self.assertEqual(env["CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER"],
                                 str(tools / "aarch64-linux-android23-clang"))
                self.assertEqual(env["AR_aarch64_linux_android"], str(tools / "llvm-ar"))
                self.assertEqual(env["ANDROID_PLATFORM"], "android-23")
                self.assertEqual(env["CC"], "host-clang")

    def test_apple_sdk_minimum_is_target_specific(self):
        self.addCleanup(build_native.apple_target.cache_clear)
        build_native.apple_target.cache_clear()
        settings = {"SupportedTargets": {
            "macosx": {"MinimumDeploymentTarget": "12.0"},
            "iphoneos": {"MinimumDeploymentTarget": "15.0"},
            "iphonesimulator": {"MinimumDeploymentTarget": "16.0"},
        }}
        with patch.object(subprocess, "check_output", return_value="/SDK"), \
                patch.object(Path, "read_text", return_value=json.dumps(settings)):
            for target, expected in [("aarch64-apple-darwin", "12.0"), ("aarch64-apple-ios", "15.0"),
                                     ("aarch64-apple-ios-sim", "16.0"), ("x86_64-apple-ios", "16.0")]:
                self.assertEqual(build_native.apple_target(target)[1], expected)

    def test_apple_build_uses_separate_cache_for_each_minimum(self):
        platform = next(p for p in PLATFORMS if p.name == "ios-arm64")
        with tempfile.TemporaryDirectory() as tmp:
            lib = Path(tmp) / "lib.a"
            lib.write_bytes(b"test")
            with patch.dict(os.environ, CARGO_TARGET_DIR=tmp, IPHONEOS_DEPLOYMENT_TARGET="16.3"), \
                    patch.object(build_native, "apple_target", return_value=("iphoneos", "15.0")), \
                    patch.object(subprocess, "run") as run:
                run.return_value.stdout = json.dumps({"reason": "compiler-artifact",
                    "target": {"name": build_native.LIBRARY}, "filenames": [str(lib)]})
                build_native.build(platform, platform.targets, lib)
                env = run.call_args.kwargs["env"]
                self.assertEqual(env["IPHONEOS_DEPLOYMENT_TARGET"], "15.0")
                self.assertEqual(Path(env["CARGO_TARGET_DIR"]), Path(tmp) / "iphoneos-15.0")

    def test_linux_glibc_check_rejects_new_private_and_missing_versions(self):
        for version in ("2.18", "2.38", "ABI_DT_RELR", "PRIVATE", ""):
            info = f"Name: GLIBC_{version}" if version else "no dependencies"
            with self.subTest(version=version), patch.object(subprocess, "check_output", return_value=info), \
                    self.assertRaises(RuntimeError):
                build_native.check_glibc(Path("lib.so"))

    def test_linux_uses_zig_and_verifies_both_libraries(self):
        with tempfile.TemporaryDirectory() as tmp:
            lib = Path(tmp) / "lib.so"
            lib.write_bytes(b"library")
            msg = json.dumps({"reason": "compiler-artifact", "target": {"name": build_native.LIBRARY},
                              "filenames": ["lib.a", str(lib)]})
            for p in PLATFORMS:
                if not p.name.startswith("linux-"):
                    continue
                with patch.object(subprocess, "run") as run, patch.object(
                    subprocess, "check_output", return_value="Name: GLIBC_2.2.5\nName: GLIBC_2.17"
                ) as readelf:
                    run.return_value.stdout = msg
                    self.assertEqual(build_native.build(p, p.targets, lib), lib)
                    args = run.call_args.args[0]
                    self.assertEqual(args[:2], ["cargo", "zigbuild"])
                    self.assertIn(p.targets + ".2.17", args)
                    self.assertEqual(readelf.call_args.args[0][-1], lib)

    def test_build_workflow_preserves_msvc_platform(self):
        # Windows merges PLATFORM with the MSVC environment variable Platform.
        workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
        for workflow in workflows.glob("*.yml"):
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
                self.assertEqual(run.call_count, 2)
                run.assert_any_call(
                    [sys.executable, build_native.ROOT / "scripts/smoke_native.py", root / platform.library],
                    check=True,
                )
                devices = run.call_args_list[1]
                self.assertEqual(devices.args[0], [sys.executable, build_native.ROOT / "scripts/test_native_devices.py"])
                self.assertTrue(devices.kwargs["check"])
                self.assertEqual(devices.kwargs["env"]["NATIVE_TEST_LIBRARY"], str(root / platform.library))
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
        matrix = json.loads(values["matrix"])["include"]
        self.assertEqual([item["library"] for item in matrix], [p.library for p in PLATFORMS])
        for row in matrix:
            if row["name"].startswith(("macos-", "ios-")):
                self.assertEqual(row["runner"], ["self-hosted", "macOS", "ARM64"])
            else:
                self.assertIsInstance(row["runner"], str)

    def test_smoke_uses_only_hosted_desktop_runners(self):
        desktop = workflow_matrix(PLATFORMS, smoke=True)["include"]
        self.assertTrue(all(isinstance(row["runner"], str) for row in desktop))
        self.assertIn("macos-latest", [row["runner"] for row in desktop])
        self.assertEqual({item["name"] for item in desktop}, {
            "macos-universal", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64",
        })


if __name__ == "__main__":
    unittest.main()
