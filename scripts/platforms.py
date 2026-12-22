"""定义构建目标，供本地编译、Actions 全平台构建和发布校验共用。"""
import json
import os
from pathlib import Path
import re
import tomllib
from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class Platform:
    name: str
    os: str
    targets: str
    extension: str
    msvc: str = ""

    @property
    def library(self) -> str:
        return f"download-kernel-{self.name}.{self.extension}"


PLATFORMS = (
    Platform("macos-universal", "macos-latest", "aarch64-apple-darwin x86_64-apple-darwin", "dylib"),
    Platform("ios-arm64", "macos-latest", "aarch64-apple-ios", "a"),
    Platform("ios-simulator-universal", "macos-latest", "aarch64-apple-ios-sim x86_64-apple-ios", "a"),
    Platform("android-arm64", "ubuntu-latest", "aarch64-linux-android", "so"),
    Platform("android-x64", "ubuntu-latest", "x86_64-linux-android", "so"),
    Platform("linux-x64", "ubuntu-latest", "x86_64-unknown-linux-gnu", "so"),
    Platform("linux-arm64", "ubuntu-24.04-arm", "aarch64-unknown-linux-gnu", "so"),
    Platform("windows-x64", "windows-latest", "x86_64-pc-windows-msvc", "dll", "amd64"),
    Platform("windows-arm64", "windows-11-arm", "aarch64-pc-windows-msvc", "dll", "arm64"),
)


if __name__ == "__main__":
    manifest = Path(__file__).resolve().parents[1] / "Cargo.toml"
    version = tomllib.loads(manifest.read_text(encoding="utf-8"))["workspace"]["package"]["version"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError("版本号应为三个用点分隔的数字")
    matrix = {"include": [dict(asdict(p), library=p.library) for p in PLATFORMS]}
    desktop = {"include": [row for row in matrix["include"]
                           if not row["name"].startswith(("ios-", "android-"))]}
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print("tag=kernel-v" + version, file=output)
        print("desktop=" + json.dumps(desktop, separators=(",", ":")), file=output)
        print("matrix=" + json.dumps(matrix, separators=(",", ":")), file=output)
    print("构建平台　" + "、".join(p.name for p in PLATFORMS))
