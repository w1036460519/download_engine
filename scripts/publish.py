"""Publish the selected archives together, preserving other platforms on this Release."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile

from platforms import select


def collect(artifacts, platforms, tag):
    if not re.fullmatch(r"kernel-v[0-9]+\.[0-9]+\.[0-9]+", tag):
        raise ValueError("Invalid kernel release version")
    assets = {}
    for platform in platforms:
        name = platform.library
        path = artifacts / f"kernel-{platform.name}" / (name + ".tar.gz")
        if not path.is_file() or path.is_symlink():
            raise ValueError(f"Missing artifact for {platform.name}")
        with tarfile.open(path, "r:gz") as archive:
            members = archive.getmembers()
            if (len(members) != 1 or not members[0].isfile()
                    or members[0].name != name or members[0].size == 0):
                raise ValueError(f"Incorrect archive contents for {platform.name}")
        assets[f"{tag}-{platform.name}.tar.gz"] = path
    if not assets:
        raise ValueError("No assets to publish")
    return assets


def digest(path):
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


class GitHub:
    def __init__(self, tag):
        self.tag = tag
        self.repo = os.environ["GITHUB_REPOSITORY"]

    def gh(self, *args):
        return subprocess.check_output(["gh", *args], text=True)

    def api(self, *args):
        return self.gh("api", *args)

    def release(self):
        releases = json.loads(self.api("--paginate", "--slurp",
                                      f"repos/{self.repo}/releases?per_page=100"))
        found = [r for page in releases for r in page if r["tag_name"] == self.tag]
        if not found:
            self.gh("release", "create", self.tag, "--repo", self.repo, "--draft",
                    "--title", self.tag, "--target", os.environ["GITHUB_SHA"])
            return True
        if len(found) != 1 or found[0].get("immutable"):
            raise RuntimeError("Release is ambiguous or immutable")
        return found[0]["draft"]

    def assets(self):
        info = json.loads(self.gh("release", "view", self.tag, "--repo", self.repo,
                                  "--json", "apiUrl"))
        data = json.loads(self.api("--paginate", "--slurp", info["apiUrl"] + "/assets?per_page=100"))
        return {a["name"]: a for page in data for a in page}

    def upload(self, paths):
        self.gh("release", "upload", self.tag, "--repo", self.repo, *map(str, paths))

    def rename(self, asset_id, name):
        self.api("-X", "PATCH", f"repos/{self.repo}/releases/assets/{asset_id}",
                 "-f", "name=" + name)

    def remove(self, asset_id):
        self.api("-X", "DELETE", f"repos/{self.repo}/releases/assets/{asset_id}")

    def publish(self):
        self.gh("release", "edit", self.tag, "--repo", self.repo,
                "--draft=false", "--latest=false")


def replace(remote, files, run):
    # A failed upload must leave all previous, working downloads intact.
    hashes = {name: digest(path) for name, path in files.items()}
    draft = remote.release()
    previous = remote.assets()
    upload = {name: f"{name}.{run}.upload" for name in files}
    backup = {name: f"{name}.{run}.previous" for name in files}
    if (set(upload.values()) | set(backup.values())) & previous.keys():
        raise RuntimeError("Staging name already exists")
    undo = []
    try:
        with tempfile.TemporaryDirectory() as folder:
            paths = [shutil.copyfile(path, Path(folder) / upload[name]) for name, path in files.items()]
            remote.upload(paths)
        staged = remote.assets()
        for name, temp in upload.items():
            if staged[temp]["state"] != "uploaded" or staged[temp].get("digest") != hashes[name]:
                raise RuntimeError(f"Upload verification failed for {name}")
        for name, temp in upload.items():
            if name in previous:
                old = previous[name]["id"]
                remote.rename(old, backup[name])
                undo.append((old, name))
            new = staged[temp]["id"]
            remote.rename(new, name)
            undo.append((new, temp))
        current = remote.assets()
        for name in files:
            if current[name]["id"] != staged[upload[name]]["id"] or current[name].get("digest") != hashes[name]:
                raise RuntimeError(f"Release verification failed for {name}")
        if draft:
            remote.publish()
    except Exception:
        for asset_id, old_name in reversed(undo):
            remote.rename(asset_id, old_name)
        # On rollback only our own temporary uploads can be discarded.
        failed = remote.assets()
        for temp in upload.values():
            if temp in failed:
                remote.remove(failed[temp]["id"])
        raise
    for name in files:
        if name in previous:
            remote.remove(previous[name]["id"])
        print(name, hashes[name])


if __name__ == "__main__":
    tag = os.environ["RELEASE_TAG"]
    files = collect(Path("artifacts"), select(json.loads(os.environ["SELECTION"])), tag)
    run = os.environ["GITHUB_RUN_ID"] + "-" + os.environ["GITHUB_RUN_ATTEMPT"]
    replace(GitHub(tag), files, run)
