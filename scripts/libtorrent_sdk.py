"""libtorrent 依赖包的命名、版本和目录约定。"""
import hashlib
import re
from pathlib import Path

from platforms import PLATFORMS

ROOT = Path(__file__).resolve().parents[1]
VERSION = (ROOT / ".libtorrent-version").read_text(encoding="utf-8").strip()
if not re.fullmatch(r"\d+\.\d+\.\d+-r\d+", VERSION):
    raise ValueError("Invalid .libtorrent-version")
TAG = f"libtorrent-v{VERSION}"
SDK = ROOT / "target" / "libtorrent" / VERSION
DIST = ROOT / "target" / "libtorrent-dist"
BY_NAME = {p.name: p for p in PLATFORMS}


def archive_name(platform):
    return f"{TAG}-{platform.name}.tar.gz"


def libraries(target):
    if target.endswith("-msvc"):
        return ("torrent-rasterbar.lib", "libssl.lib", "libcrypto.lib")
    return ("libtorrent-rasterbar.a", "libssl.a", "libcrypto.a")


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def write_sums(directory, files):
    sums = directory / "SHA256SUMS"
    sums.write_text("".join(f"{digest(p)}  {p.name}\n" for p in files), encoding="utf-8")
    return sums


def manifest(platform):
    return dict(version=VERSION, platform=platform.name, targets=platform.targets.split())


def validate(root, platform):
    required = [root / "include/boost/version.hpp"]
    for target in platform.targets.split():
        base = root / target
        required.extend([base / "include/libtorrent/session.hpp", base / "include/openssl/ssl.h",
                         base / "defines.txt"])
        required.extend(base / "lib" / name for name in libraries(target))
    for path in required:
        if not path.is_file() or not path.stat().st_size:
            raise ValueError(f"Missing or empty SDK file: {path}")
