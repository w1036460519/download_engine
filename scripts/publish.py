"""只发布同一次工作流收齐的九个原生库。失败后可重跑同一提交的草稿。"""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile

from platforms import PLATFORMS


def collect(directory, tag):
    """核对包内文件，并将 Actions 产物改成 Flutter 约定的附件名。"""
    if not re.fullmatch(r"kernel-v[0-9]+\.[0-9]+\.[0-9]+", tag):
        raise ValueError("无效的引擎版本")
    files = {}
    for target in PLATFORMS:
        path = directory / f"{target.library}.tar.gz"
        if not path.is_file() or path.is_symlink():
            raise ValueError(f"缺少构建产物 {target.name}")
        with tarfile.open(path, "r:gz") as archive:
            members = archive.getmembers()
            if (len(members) != 1 or not members[0].isfile()
                    or members[0].name != target.library or members[0].size == 0):
                raise ValueError(f"压缩包内容错误 {target.name}")
        files[path] = directory / f"{tag}-{target.name}.tar.gz"
    return [src.rename(dest) for src, dest in files.items()]


def gh(*args):
    return subprocess.check_output(["gh", *args], text=True)


def publish(tag, commit, files):
    # 草稿可能没有 Git tag，按 Release 列表查找。查询失败直接终止。
    pages = json.loads(gh("api", "--paginate", "--slurp", "repos/{owner}/{repo}/releases?per_page=100"))
    matches = [r for page in pages for r in page if r["tag_name"] == tag]
    if not matches:
        gh("release", "create", tag, "--draft", "--target", commit, "--title", tag)
    elif len(matches) != 1 or not matches[0]["draft"]:
        raise RuntimeError(f"{tag} 已发布或存在多个同名版本，请检查并更新 Cargo.toml 版本")
    elif matches[0]["target_commitish"] != commit:
        raise RuntimeError(f"{tag} 草稿来自其他提交，请先处理旧草稿")

    # 仅覆盖未发布的草稿，上传失败保留草稿，无需重命名或回滚。
    gh("release", "upload", tag, *map(str, files), "--clobber")
    url = gh("release", "view", tag, "--json", "apiUrl", "--jq", ".apiUrl").strip()
    assets = json.loads(gh("api", url + "/assets?per_page=100"))
    uploaded = {a["name"]: a.get("digest") for a in assets if a["state"] == "uploaded"}
    for path in files:
        with path.open("rb") as stream:
            digest = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
        if uploaded.get(path.name) != digest:
            raise RuntimeError(f"附件校验失败 {path.name}")
    gh("release", "edit", tag, "--draft=false", "--latest=false")


if __name__ == "__main__":
    version = os.environ["RELEASE_TAG"]
    publish(version, os.environ["GITHUB_SHA"], collect(Path("artifacts"), version))
