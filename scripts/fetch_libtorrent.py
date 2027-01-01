"""下载固定版本的 libtorrent 依赖，校验后安装。也支持离线构建产物。"""
import argparse
import json
import os
from pathlib import Path
import platform as host
import re
import shutil
import tarfile
import tempfile
import urllib.request

from libtorrent_sdk import BY_NAME, SDK, TAG, archive_name, digest, manifest, validate
from platforms import build_targets


def request(url, content_type):
    req = urllib.request.Request(url, headers={"Accept": content_type})
    token = os.getenv("GH_TOKEN") or os.getenv("GITHUB_TOKEN")
    if token:
        # GitHub 可能重定向到对象存储，令牌仅发送给 API。
        req.add_unredirected_header("Authorization", f"Bearer {token}")
    return urllib.request.urlopen(req, timeout=120)


def download(directory, targets):
    repo = os.getenv("GITHUB_REPOSITORY", "w1036460519/download_engine")
    if not re.fullmatch(r"[\w.-]+/[\w.-]+", repo):
        raise ValueError("Invalid GITHUB_REPOSITORY")
    url = f"https://api.github.com/repos/{repo}/releases"
    with request(f"{url}/tags/{TAG}", "application/vnd.github+json") as response:
        release = json.load(response)
    assets = {asset["name"]: int(asset["id"]) for asset in release["assets"]}
    for name in ["SHA256SUMS", *(archive_name(p) for p in targets)]:
        with request(f"{url}/assets/{assets[name]}", "application/octet-stream") as response:
            with (directory / name).open("wb") as output:
                shutil.copyfileobj(response, output)


def install(directory, platform, root=SDK):
    archive = directory / archive_name(platform)
    checksums = (directory / "SHA256SUMS").read_text(encoding="utf-8").splitlines()
    if f"{digest(archive)}  {archive.name}" not in checksums:
        raise ValueError(f"SHA256 mismatch: {archive.name}")
    root.mkdir(parents=True, exist_ok=True)
    dest = root / platform.name
    with tempfile.TemporaryDirectory(dir=root) as temp:
        staging = Path(temp) / "sdk"
        with tarfile.open(archive, "r:gz") as tar:
            for member in tar:
                if (not member.isfile() or not member.name or "\\" in member.name
                        or member.name.startswith("/") or ":" in member.name
                        or ".." in member.name.split("/")):
                    raise ValueError(f"Invalid SDK member: {member.name}")
                tar.extract(member, staging, filter="data")
        if json.loads((staging / "manifest.json").read_text(encoding="utf-8")) != manifest(platform):
            raise ValueError(f"Invalid manifest: {archive.name}")
        validate(staging, platform)
        previous = Path(temp) / "previous"
        if dest.exists():
            dest.rename(previous)
        try:
            staging.rename(dest)
        except OSError:
            if previous.exists():
                previous.rename(dest)
            raise
    print(f"Installed {dest}")


def select(name):
    if name == "auto":
        name = {"Darwin": "macos", "Windows": "windows", "Linux": "linux"}[host.system()]
        if name != "macos":
            cpu = {"arm64": "arm64", "aarch64": "arm64", "amd64": "x64", "x86_64": "x64"}
            name += "-" + cpu[host.machine().lower()]
    return [BY_NAME[name]] if name in BY_NAME else build_targets(name, False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--platform", default="auto", help="平台族、矩阵目标、all 或 auto")
    parser.add_argument("--from-dir", type=Path, help="本地依赖包和 SHA256SUMS 所在目录")
    args = parser.parse_args()
    targets = select(args.platform)
    with tempfile.TemporaryDirectory() as temp:
        directory = args.from_dir or Path(temp)
        if not args.from_dir:
            download(directory, targets)
        for platform in targets:
            install(directory, platform)
