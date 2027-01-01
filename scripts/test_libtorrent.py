"""离线验证依赖构建、发布和安装约定。"""
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

import build_native
from fetch_libtorrent import install, select
from libtorrent_sdk import BY_NAME, archive_name, digest, libraries, manifest, write_sums
from platforms import PLATFORMS
from publish_libtorrent import collect


class SdkTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.root = self.dir / "install"
        self.mac = BY_NAME["macos-universal"]

    def archive(self, platform, *, extra=None, missing=None, metadata=None):
        path = self.dir / archive_name(platform)
        contents = {"manifest.json": json.dumps(metadata or manifest(platform)).encode(),
                    "include/boost/version.hpp": b"header"}
        for target in platform.targets.split():
            contents[target + "/defines.txt"] = b"TORRENT_ABI_VERSION=2"
            for header in ("libtorrent/session.hpp", "openssl/ssl.h"):
                contents[f"{target}/include/{header}"] = b"header"
            for name in libraries(target):
                contents[f"{target}/lib/{name}"] = b"lib"
        with tarfile.open(path, "w:gz") as tar:
            for name, data in contents.items():
                if name == missing:
                    continue
                entry = tarfile.TarInfo(name)
                entry.size = len(data)
                tar.addfile(entry, io.BytesIO(data))
            if extra:
                tar.addfile(extra)
        write_sums(self.dir, [path])
        return path

    def test_all_targets_install_and_publish(self):
        self.assertEqual(sum(len(p.targets.split()) for p in select("all")), 11)
        self.assertEqual(len(select("ios")), 2)
        self.assertEqual(select("macos-universal"), [self.mac])
        for p in PLATFORMS:
            self.archive(p)
        files = collect(self.dir)
        self.assertEqual(len(files), 10)
        for p in PLATFORMS:
            install(self.dir, p, self.root)
        self.assertEqual(len(list(self.root.iterdir())), 9)
        files[0].unlink()
        with self.assertRaises(FileNotFoundError):
            collect(self.dir)

    def test_corruption_does_not_replace_installed_sdk(self):
        path = self.archive(self.mac)
        install(self.dir, self.mac, self.root)
        original = self.root / self.mac.name / "manifest.json"
        expected = digest(original)
        with path.open("ab") as archive:
            archive.write(b"corrupt")
        with self.assertRaisesRegex(ValueError, "SHA256"):
            install(self.dir, self.mac, self.root)
        self.archive(self.mac, missing="x86_64-apple-darwin/lib/libcrypto.a")
        with self.assertRaisesRegex(ValueError, "libcrypto"):
            install(self.dir, self.mac, self.root)
        self.archive(self.mac, metadata=manifest(BY_NAME["ios-arm64"]))
        with self.assertRaisesRegex(ValueError, "manifest"):
            install(self.dir, self.mac, self.root)
        self.assertEqual(digest(original), expected)

    def test_reject_paths_and_links(self):
        link = tarfile.TarInfo("link")
        link.type = tarfile.SYMTYPE
        link.linkname = "manifest.json"
        for member in (link, tarfile.TarInfo("../outside"), tarfile.TarInfo(r"C:\outside")):
            with self.subTest(name=member.name):
                self.archive(self.mac, extra=member)
                with self.assertRaisesRegex(ValueError, "Invalid SDK member"):
                    install(self.dir, self.mac, self.root)

    def test_native_link_is_opt_in(self):
        library = self.dir / "test.so"
        library.write_bytes(b"lib")
        result = json.dumps({"reason": "compiler-artifact", "target": {"name": build_native.LIBRARY},
                             "filenames": [str(library)]})
        for flag in ("true", "false"):
            with patch.dict(os.environ, LIBTORRENT_CHECK=flag), patch.object(subprocess, "run") as run, \
                    patch.object(build_native, "android_env"):
                run.return_value.stdout = result
                android = BY_NAME["android-arm64"]
                build_native.build(android, android.targets, library)
                args = run.call_args.args[0]
                self.assertEqual("libtorrent-check" in args, flag == "true")
                if flag == "true":
                    self.assertLess(args.index("--features"), args.index("--"))
