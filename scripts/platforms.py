"""定义构建目标，供本地编译、Actions 全平台构建和发布校验共用。"""
import json
import os
from pathlib import Path
import re
import tomllib
from dataclasses import dataclass


@dataclass(frozen=True)
class Platform:
    name: str
    runner: str | tuple[str, ...]
    targets: str
    extension: str
    msvc: str = ""

    @property
    def library(self) -> str:
        return f"download-kernel-{self.name}.{self.extension}"


APPLE = ("self-hosted", "macOS", "ARM64")
PLATFORMS = (
    Platform("macos-universal", APPLE, "aarch64-apple-darwin x86_64-apple-darwin", "dylib"),
    Platform("ios-arm64", APPLE, "aarch64-apple-ios", "a"),
    Platform("ios-simulator-universal", APPLE, "aarch64-apple-ios-sim x86_64-apple-ios", "a"),
    Platform("android-arm64", "ubuntu-latest", "aarch64-linux-android", "so"),
    Platform("android-x64", "ubuntu-latest", "x86_64-linux-android", "so"),
    Platform("linux-x64", "ubuntu-latest", "x86_64-unknown-linux-gnu", "so"),
    Platform("linux-arm64", "ubuntu-24.04-arm", "aarch64-unknown-linux-gnu", "so"),
    Platform("windows-x64", "windows-latest", "x86_64-pc-windows-msvc", "dll", "amd64"),
    Platform("windows-arm64", "windows-11-arm", "aarch64-pc-windows-msvc", "dll", "arm64"),
)


def build_targets(platform, publish):
    if publish and platform != "all":
        raise ValueError("正式发布需要全部九个目标，请将构建平台选为 all")
    if platform == "all":
        return PLATFORMS
    selected = tuple(p for p in PLATFORMS if p.name.split("-", 1)[0] == platform)
    if not selected:
        raise ValueError(f"不支持的构建平台 {platform}")
    return selected


def workflow_matrix(targets, smoke=False):
    # 打包使用本机 Mac。桌面冒烟测试保持托管环境，不占用本机 Runner。
    rows = []
    for p in targets:
        if smoke and p.name.startswith(("ios-", "android-")):
            continue
        runner = "macos-latest" if smoke and p.runner == APPLE else p.runner
        rows.append(dict(name=p.name, runner=runner, targets=p.targets, library=p.library, msvc=p.msvc))
    return {"include": rows}


if __name__ == "__main__":
    manifest = Path(__file__).resolve().parents[1] / "Cargo.toml"
    version = tomllib.loads(manifest.read_text(encoding="utf-8"))["workspace"]["package"]["version"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError("版本号应为三个用点分隔的数字")
    target = os.getenv("BUILD_PLATFORM", "all")
    publish = os.getenv("PUBLISH") == "true"
    if target == "smoke" and not publish:
        matrix = workflow_matrix(PLATFORMS, smoke=True)
    else:
        matrix = workflow_matrix(build_targets(target, publish))
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print("tag=kernel-v" + version, file=output)
        print("matrix=" + json.dumps(matrix, separators=(",", ":")), file=output)
    print("构建平台　" + "、".join(row["name"] for row in matrix["include"]))
