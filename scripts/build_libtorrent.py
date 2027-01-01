"""为一个内核平台构建 libtorrent 静态依赖包，不依赖 Rust 或 Flutter。"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

from build_native import GLIBC, android_env, android_tools, apple_target, check_msvc_linker
from libtorrent_sdk import (BY_NAME, DIST, ROOT, VERSION, archive_name, digest,
                             libraries, manifest, validate, write_sums)

LT = VERSION.split("-")[0]
BOOST = "1.88.0"
SSL = "3.5.10"
SOURCES = {
    f"libtorrent-rasterbar-{LT}": (
        f"https://github.com/arvidn/libtorrent/releases/download/v{LT}/libtorrent-rasterbar-{LT}.tar.gz",
        "de05681acc564651211b4351af7d633a7a225587f0604611d657729dec299ae6"),
    f"boost_{BOOST.replace('.', '_')}": (
        f"https://archives.boost.io/release/{BOOST}/source/boost_{BOOST.replace('.', '_')}.tar.gz",
        "3621533e820dcab1e8012afd583c0c73cf0f77694952b81352bf38c1488f9cb4"),
    f"openssl-{SSL}": (
        f"https://github.com/openssl/openssl/releases/download/openssl-{SSL}/openssl-{SSL}.tar.gz",
        "809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03"),
}


def sources(work, cache):
    cache.mkdir(exist_ok=True, parents=True)
    for name, (url, expected) in SOURCES.items():
        archive = cache / f"{name}.tar.gz"
        if not archive.exists() or digest(archive) != expected:
            temp = work / archive.name
            subprocess.run(["curl", "-fsSL", "--retry", "3", url, "-o", temp], check=True)
            if digest(temp) != expected:
                raise ValueError(f"SHA256 mismatch for {url}")
            shutil.copyfile(temp, archive)
        with tarfile.open(archive) as tar:
            for member in tar:
                if name.startswith("boost_") and not member.name.startswith(
                        (name + "/boost/", name + "/LICENSE_1_0.txt")):
                    continue
                tar.extract(member, work, filter="data")
    return [work / name for name in SOURCES]


def toolchain(target, work, env):
    arm = target.startswith("aarch64")
    arch = "arm64" if arm else "x86_64"
    if "-apple-" in target:
        sdk, minimum = apple_target(target)
        options = [f"-DCMAKE_OSX_ARCHITECTURES={arch}", f"-DCMAKE_OSX_DEPLOYMENT_TARGET={minimum}"]
        if sdk == "macosx":
            env["MACOSX_DEPLOYMENT_TARGET"] = minimum
            return [f"darwin64-{arch}-cc"], options
        env["IPHONEOS_DEPLOYMENT_TARGET"] = minimum
        conf = "ios64-xcrun" if sdk == "iphoneos" else f"iossimulator-{arch}-xcrun"
        return [conf], [*options, "-DCMAKE_SYSTEM_NAME=iOS", f"-DCMAKE_OSX_SYSROOT={sdk}"]
    if target.endswith("-android"):
        android_env(target, env)
        ndk, tools = android_tools(env)
        env["ANDROID_NDK_ROOT"] = str(ndk)
        env["PATH"] = str(tools) + os.pathsep + env["PATH"]
        abi = "arm64-v8a" if arm else "x86_64"
        api = env["ANDROID_PLATFORM"].split("-")[1]
        return [f"android-{arch}", f"-D__ANDROID_API__={api}"], [
            f"-DCMAKE_TOOLCHAIN_FILE={ndk}/build/cmake/android.toolchain.cmake",
            f"-DANDROID_ABI={abi}", f"-DANDROID_PLATFORM=android-{api}",
            "-DANDROID_STL=c++_static", "-DCMAKE_FIND_ROOT_PATH_MODE_INCLUDE=BOTH",
            "-DCMAKE_FIND_ROOT_PATH_MODE_LIBRARY=BOTH"]
    if target.endswith("-msvc"):
        # OpenSSL 默认静态库使用 /MT，与 Rust MSVC 的动态 CRT 对齐。
        env["_CL_"] = "/MD"
        return ["VC-WIN64-ARM" if arm else "VC-WIN64A"], []
    if target.endswith("-linux-gnu"):
        cpu = target.split("-")[0]
        for key, tool in (("CC", "cc"), ("CXX", "c++")):
            wrapper = work / key
            wrapper.write_text(f'#!/bin/sh\nexec python3 -m ziglang {tool} -target {cpu}-linux-gnu.{GLIBC} "$@"\n')
            wrapper.chmod(0o755)
            env[key] = str(wrapper)
        return [f"linux-{cpu}", "-fPIC"], ["-DCMAKE_TRY_COMPILE_TARGET_TYPE=STATIC_LIBRARY"]
    raise ValueError(target)


def build_target(target, work, sdk, lt, boost, ssl, jobs):
    build = work / target
    build.mkdir()
    prefix = sdk / target
    env = dict(os.environ)
    conf, options = toolchain(target, build, env)

    def run(*args):
        subprocess.run(args, env=env, cwd=build, check=True)

    run("perl", ssl / "Configure", *conf, "no-shared", "no-tests", "no-module", "no-apps",
        "no-docs", "no-asm", f"--prefix={prefix}", "--libdir=lib")
    make = ["nmake"] if target.endswith("-msvc") else ["make", f"-j{jobs}"]
    run(*make, "build_libs")
    run(make[0], "install_dev")
    _, ssl_lib, crypto = libraries(target)
    if target.endswith("-msvc"):
        # FindOpenSSL 在 MSVC 下使用按配置分开的缓存项。
        options += [f"-DLIB_EAY_RELEASE={prefix}/lib/{crypto}", f"-DSSL_EAY_RELEASE={prefix}/lib/{ssl_lib}"]
    run("cmake", "-S", ROOT / "libtorrent-sys", "-B", "lt", "-G", "Ninja",
        "-DCMAKE_BUILD_TYPE=Release", f"-DLT_SOURCE={lt}", f"-DBoost_INCLUDE_DIR={boost}",
        f"-DOPENSSL_ROOT_DIR={prefix}",
        f"-DOPENSSL_INCLUDE_DIR={prefix}/include", f"-DOPENSSL_SSL_LIBRARY={prefix}/lib/{ssl_lib}",
        f"-DOPENSSL_CRYPTO_LIBRARY={prefix}/lib/{crypto}", f"-DCMAKE_INSTALL_PREFIX={prefix}",
        "-DCMAKE_INSTALL_LIBDIR=lib", *options)
    run("cmake", "--build", "lt", "--parallel", str(jobs))
    run("cmake", "--install", "lt")
    shutil.copyfile(build / "lt/defines.txt", prefix / "defines.txt")


def pack(platform, sdk, lt, boost, ssl):
    (sdk / "include").mkdir(exist_ok=True)
    shutil.copytree(boost / "boost", sdk / "include/boost")
    for source, name in [(lt / "COPYING", "libtorrent"), (boost / "LICENSE_1_0.txt", "boost"),
                         (ssl / "LICENSE.txt", "openssl")]:
        shutil.copyfile(source, sdk / f"LICENSE-{name}.txt")
    (sdk / "manifest.json").write_text(json.dumps(manifest(platform)), encoding="utf-8")
    validate(sdk, platform)
    DIST.mkdir(exist_ok=True, parents=True)
    output = DIST / archive_name(platform)
    with tarfile.open(output, "w:gz", compresslevel=2, dereference=True) as tar:
        headers = [sdk / "include"]
        files = [sdk / "manifest.json", *sorted(sdk.glob("LICENSE-*.txt"))]
        for target in platform.targets.split():
            base = sdk / target
            headers.append(base / "include")
            files.append(base / "defines.txt")
            files.extend(base / "lib" / name for name in libraries(target))
        for directory in headers:
            files.extend(path for path in sorted(directory.rglob("*")) if path.is_file())
        for path in files:
            tar.add(path, arcname=path.relative_to(sdk))
    write_sums(DIST, sorted(DIST.glob("*.tar.gz")))
    print(f"{digest(output)}  {output}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("platform", choices=BY_NAME)
    parser.add_argument("--jobs", type=int, default=min(os.cpu_count() or 2, 10))
    parser.add_argument("--cache", type=Path, default=ROOT / "target/libtorrent-src")
    args = parser.parse_args()
    platform = BY_NAME[args.platform]
    if platform.msvc:
        check_msvc_linker()
    with tempfile.TemporaryDirectory(prefix="lt-") as temp:
        work = Path(temp).resolve()
        deps = sources(work, args.cache)
        for target in platform.targets.split():
            build_target(target, work, work / "sdk", *deps, args.jobs)
        pack(platform, work / "sdk", *deps)
