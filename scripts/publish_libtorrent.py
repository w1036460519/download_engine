"""仅允许发布完整的九份 libtorrent 依赖包。"""
import json
import os
from pathlib import Path
import tarfile

from libtorrent_sdk import TAG, archive_name, manifest, write_sums
from platforms import PLATFORMS
from publish import publish


def collect(directory):
    files = []
    for platform in PLATFORMS:
        path = directory / archive_name(platform)
        with tarfile.open(path, "r:gz") as tar:
            if json.load(tar.extractfile("manifest.json")) != manifest(platform):
                raise ValueError(f"Invalid manifest: {path}")
        files.append(path)
    sums = write_sums(directory, files)
    return [*files, sums]


if __name__ == "__main__":
    publish(TAG, os.environ["GITHUB_SHA"], collect(Path("artifacts")))
