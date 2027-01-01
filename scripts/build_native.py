"""构建指定平台的原生库，按需执行桌面冒烟测试或打包。"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
from functools import cache
from pathlib import Path

from platforms import PLATFORMS

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "target" / "package"
LIBRARY = "download_kernel_native"
GLIBC = "2.17"


def check_msvc_linker():
    # Git Bash 也带有 link.exe，避免 Cargo 误用同名程序。
    tools = os.environ.get("VCToolsInstallDir")
    linker = shutil.which("link.exe")
    if not tools or not linker or not Path(linker).resolve().is_relative_to(Path(tools).resolve()):
        raise RuntimeError(f"Expected MSVC link.exe under VCToolsInstallDir={tools!r}, found {linker!r}")
    print(f"MSVC linker: {linker}", flush=True)


def android_tools(env):
    root = env.get("ANDROID_NDK_LATEST_HOME") or env.get("ANDROID_NDK_HOME")
    if not root:
        raise RuntimeError("Set ANDROID_NDK_HOME to the installed Android NDK")
    # 即使在 Apple Silicon 上，NDK 的工具目录也叫 darwin-x86_64。
    host = {"darwin": "darwin-x86_64", "linux": "linux-x86_64"}.get(sys.platform)
    if not host:
        raise RuntimeError(f"Unsupported Android build host: {sys.platform}")
    ndk = Path(root)
    return ndk, ndk / "toolchains/llvm/prebuilt" / host / "bin"


@cache
def apple_target(target):
    # 模拟器和真机有独立 SDK。编译和最终链接检查必须用相同的最低版本。
    if target.endswith("-darwin"):
        sdk = "macosx"
    elif target.endswith("-sim") or target.startswith("x86_64"):
        sdk = "iphonesimulator"
    else:
        sdk = "iphoneos"
    root = subprocess.check_output(["xcrun", "--sdk", sdk, "--show-sdk-path"], text=True).strip()
    settings = json.loads((Path(root) / "SDKSettings.json").read_text(encoding="utf-8"))
    minimum = settings["SupportedTargets"][sdk]["MinimumDeploymentTarget"]
    print(f"{target}: {root}, minimum={minimum}", flush=True)
    return sdk, minimum


def android_env(target, env):
    ndk, tools = android_tools(env)
    api = int(json.loads((ndk / "meta/platforms.json").read_text(encoding="utf-8"))["min"])
    print(f"{target}: NDK={ndk}, minSdk={api}", flush=True)
    cc = tools / f"{target}{api}-clang"
    if not cc.is_file():
        raise FileNotFoundError(cc)
    key = target.replace("-", "_")
    env[f"CARGO_TARGET_{key.upper()}_LINKER"] = str(cc)
    # 只为目标架构设置编译器，宿主机的构建脚本继续使用本机工具。
    for k, tool in [("CC", cc), ("CXX", tools / f"{target}{api}-clang++"), ("AR", tools / "llvm-ar")]:
        env[f"{k}_{key}"] = str(tool)
    env["ANDROID_NDK_HOME"] = str(ndk)
    env[f"CMAKE_TOOLCHAIN_FILE_{key}"] = str(ndk / "build/cmake/android.toolchain.cmake")
    env["ANDROID_PLATFORM"] = f"android-{api}"


def check_glibc(library):
    # 系统头文件或原生依赖可能引入更高版本的符号，必须检查最终交付的动态库。
    info = subprocess.check_output(["readelf", "--version-info", "--wide", library],
                                   env={**os.environ, "LC_ALL": "C"}, text=True)
    versions = set(re.findall(r"Name: GLIBC_(\S+)", info))
    if not versions:
        raise RuntimeError(f"{library}: 未检测到 glibc 版本依赖")
    limit = tuple(map(int, GLIBC.split(".")))
    # 例如 GLIBC_ABI_DT_RELR 也会限制加载器版本，不能只检查带数字的条目。
    for version in versions:
        if not re.fullmatch(r"\d+(?:\.\d+)+", version):
            raise RuntimeError(f"{library}: 无法确认 GLIBC_{version} 兼容 glibc {GLIBC}")
    highest = max(tuple(map(int, version.split("."))) for version in versions)
    required = ".".join(map(str, highest))
    if highest > limit:
        raise RuntimeError(f"{library}: 需要 glibc {required}，超过兼容上限 {GLIBC}")
    print(f"{library.name}: glibc {required} <= {GLIBC} 校验通过", flush=True)


def build(platform, target, output):
    env = dict(os.environ)
    if "-apple-" in target:
        sdk, minimum = apple_target(target)
        key = "MACOSX_DEPLOYMENT_TARGET" if sdk == "macosx" else "IPHONEOS_DEPLOYMENT_TARGET"
        env[key] = minimum
        # Cargo 不会因为部署版本变化重编所有依赖，避免把旧目标文件混入新库。
        cache_root = Path(env.get("CARGO_TARGET_DIR") or ROOT / "target")
        env["CARGO_TARGET_DIR"] = str(cache_root / f"{sdk}-{minimum}")
    linux = target.endswith("-linux-gnu")
    # Linux 用 Zig 自带的目标 libc，避免绑定构建机的 glibc 版本。
    args = ["cargo", "zigbuild" if linux else "rustc", "--release", "--locked",
            "-p", "download-kernel-native", "--target", f"{target}.{GLIBC}" if linux else target,
            "--lib", "--message-format=json-render-diagnostics"]
    if env.get("LIBTORRENT_CHECK") == "true":
        args.extend(["--features", "libtorrent-check"])
    if not linux:
        args.extend(["--crate-type", "staticlib" if platform.extension == "a" else "cdylib"])
    if target.endswith("-linux-android"):
        android_env(target, env)
        args.extend(["--", "-C", f"link-arg=-Wl,-soname,{output.name}"])
    result = subprocess.run(args, cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE, check=True)
    # 从本次 Cargo 输出取库，避免误打包上次构建留下的文件。
    files = [Path(path) for msg in map(json.loads, result.stdout.splitlines())
             if msg["reason"] == "compiler-artifact" and msg["target"]["name"] == LIBRARY
             for path in msg["filenames"] if path.endswith("." + platform.extension)]
    if len(files) != 1 or not files[0].stat().st_size:
        raise RuntimeError(f"Expected one library for {target}, got {files}")
    if linux:
        check_glibc(files[0])
    return files[0]


def check_ios_link(library, targets):
    for target in targets:
        sdk, minimum = apple_target(target)
        cpu = "arm64" if target.startswith("aarch64") else "x86_64"
        triple = f"{cpu}-apple-ios{minimum}" + ("-simulator" if sdk == "iphonesimulator" else "")
        subprocess.run([
            "xcrun", "--sdk", sdk, "clang", "-target", triple,
            "-I", ROOT / "include", ROOT / "scripts/check_ios_link.c",
            "-Wl,-dead_strip", "-Wl,-u,_engine_start", "-Wl,-u,_engine_get_port", "-Wl,-u,_engine_stop",
            "-Xlinker", "-force_load", "-Xlinker", library,
            "-framework", "Security", "-framework", "CoreFoundation",
            "-framework", "SystemConfiguration", "-framework", "Network", "-lresolv", "-lc++", "-o", OUT / f"link-{target}",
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
        subprocess.run([sys.executable, ROOT / "scripts/test_native_devices.py"], check=True,
                       env={**os.environ, "NATIVE_TEST_LIBRARY": str(output)})
        return
    if platform.extension == "a":
        check_ios_link(output, targets)
    elif platform.name.startswith("android-"):
        _, tools = android_tools(os.environ)
        nm = tools / "llvm-nm"
        symbols = subprocess.check_output([nm, "-D", "--defined-only", output], text=True)
        exports = {line.split()[-1] for line in symbols.splitlines() if line.split()}
        if not {"engine_start", "engine_get_port", "engine_stop"} <= exports:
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
