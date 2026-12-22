"""构建指定平台的原生库，按需执行桌面冒烟测试或打包。"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile

from platforms import PLATFORMS

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "target" / "package"
LIBRARY = "download_kernel_native"


def check_msvc_linker():
    # Cargo's host build scripts also resolve link.exe through PATH.
    tools = os.environ.get("VCToolsInstallDir")
    linker = shutil.which("link.exe")
    if not tools or not linker or not Path(linker).resolve().is_relative_to(Path(tools).resolve()):
        raise RuntimeError(f"Expected MSVC link.exe under VCToolsInstallDir={tools!r}, found {linker!r}")
    print(f"MSVC linker: {linker}", flush=True)


def android_tools(env):
    root = env.get("ANDROID_NDK_LATEST_HOME") or env.get("ANDROID_NDK_HOME")
    if not root:
        raise RuntimeError("Set ANDROID_NDK_HOME to the installed Android NDK")
    # The macOS NDK uses the darwin-x86_64 directory on Apple Silicon too.
    host = {"darwin": "darwin-x86_64", "linux": "linux-x86_64"}.get(sys.platform)
    if not host:
        raise RuntimeError(f"Unsupported Android build host: {sys.platform}")
    ndk = Path(root)
    return ndk, ndk / "toolchains/llvm/prebuilt" / host / "bin"


def android_env(target, env):
    ndk, tools = android_tools(env)
    cc = tools / (target + "28-clang")
    if not cc.is_file():
        raise FileNotFoundError(cc)
    key = target.replace("-", "_")
    env[f"CARGO_TARGET_{key.upper()}_LINKER"] = str(cc)
    # Keep host build scripts on the host compiler.
    for k, tool in [("CC", cc), ("CXX", tools / (target + "28-clang++")), ("AR", tools / "llvm-ar")]:
        env[f"{k}_{key}"] = str(tool)
    env["ANDROID_NDK_HOME"] = str(ndk)
    env[f"CMAKE_TOOLCHAIN_FILE_{key}"] = str(ndk / "build/cmake/android.toolchain.cmake")
    env["ANDROID_PLATFORM"] = "android-28"


def build(platform, target, output):
    env = dict(os.environ)
    env.setdefault("MACOSX_DEPLOYMENT_TARGET", "14.0")
    env.setdefault("IPHONEOS_DEPLOYMENT_TARGET", "16.3")
    kind = "staticlib" if platform.extension == "a" else "cdylib"
    args = ["cargo", "rustc", "--release", "--locked", "-p", "download-kernel-native",
            "--target", target, "--lib", "--crate-type", kind, "--message-format=json-render-diagnostics"]
    if target.endswith("-linux-android"):
        android_env(target, env)
        args.extend(["--", "-C", f"link-arg=-Wl,-soname,{output.name}"])
    result = subprocess.run(args, cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE, check=True)
    # Pick only the library emitted by this invocation, even in a reused build directory.
    files = [Path(path) for msg in map(json.loads, result.stdout.splitlines())
             if msg["reason"] == "compiler-artifact" and msg["target"]["name"] == LIBRARY
             for path in msg["filenames"] if path.endswith("." + platform.extension)]
    if len(files) != 1 or not files[0].stat().st_size:
        raise RuntimeError(f"Expected one library for {target}, got {files}")
    return files[0]


def check_ios_link(library, targets):
    for target in targets:
        simulator = target.endswith("-sim") or target.startswith("x86_64")
        sdk = "iphonesimulator" if simulator else "iphoneos"
        cpu = "arm64" if target.startswith("aarch64") else "x86_64"
        minimum = os.environ.get("IPHONEOS_DEPLOYMENT_TARGET", "16.3")
        triple = f"{cpu}-apple-ios{minimum}" + ("-simulator" if simulator else "")
        subprocess.run([
            "xcrun", "--sdk", sdk, "clang", "-target", triple,
            "-I", ROOT / "include", ROOT / "scripts/check_ios_link.c",
            "-Wl,-dead_strip", "-Wl,-u,_engine_start", "-Wl,-u,_engine_stop",
            "-Xlinker", "-force_load", "-Xlinker", library,
            "-framework", "Security", "-framework", "CoreFoundation",
            "-framework", "SystemConfiguration", "-o", OUT / f"link-{target}",
        ], check=True)


def package(platform, *, smoke_only=False):
    if platform.msvc and os.environ.get("GITHUB_ACTIONS") == "true":
        check_msvc_linker()
    OUT.mkdir(parents=True, exist_ok=True)
    output = OUT / platform.library
    targets = platform.targets.split()
    files = [build(platform, target, output) for target in targets]
    if len(files) == 1:
        shutil.copyfile(files[0], output)
    else:
        subprocess.run(["xcrun", "lipo", "-create", *files, "-output", output], check=True)
        archs = subprocess.check_output(["xcrun", "lipo", "-archs", output], text=True)
        if set(archs.split()) != {"arm64", "x86_64"}:
            raise RuntimeError(f"Unexpected architectures for {output.name}: {archs}")
    if platform.extension == "dylib":
        subprocess.run(["install_name_tool", "-id", "@rpath/" + output.name, output], check=True)
        subprocess.run(["codesign", "--force", "--sign", "-", output], check=True)
        subprocess.run(["codesign", "--verify", output], check=True)
    if smoke_only:
        subprocess.run([sys.executable, ROOT / "scripts/smoke_native.py", output], check=True)
        return
    if platform.extension == "a":
        check_ios_link(output, targets)
    elif platform.name.startswith("android-"):
        _, tools = android_tools(os.environ)
        nm = tools / "llvm-nm"
        symbols = subprocess.check_output([nm, "-D", "--defined-only", output], text=True)
        exports = {line.split()[-1] for line in symbols.splitlines() if line.split()}
        if not {"engine_start", "engine_stop"} <= exports:
            raise RuntimeError("Missing Android native entry points")
    archive = OUT / (output.name + ".tar.gz")
    with tarfile.open(archive, "w:gz", compresslevel=1) as tar:
        tar.add(output, arcname=output.name)
    print(archive)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("platform", choices=[p.name for p in PLATFORMS])
    parser.add_argument("--smoke-only", action="store_true", help="仅运行桌面库冒烟测试，不打包")
    args = parser.parse_args()
    platform = next(p for p in PLATFORMS if p.name == args.platform)
    package(platform, smoke_only=args.smoke_only)
