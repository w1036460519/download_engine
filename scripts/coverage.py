#!/usr/bin/env python3
"""Generate LLVM source coverage for this Cargo package using rustup's LLVM tools."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "target" / "coverage"


def llvm_tools():
    sysroot = subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()
    version = subprocess.check_output(["rustc", "-vV"], text=True)
    host = next(s.split()[1] for s in version.splitlines() if s.startswith("host:"))
    tools = Path(sysroot) / "lib" / "rustlib" / host / "bin"
    if not all((tools / name).is_file() for name in ("llvm-cov", "llvm-profdata")):
        raise SystemExit("请先执行 rustup component add llvm-tools-preview")
    return tools


def collect(temp, include_ignored):
    # Cargo reports the exact test artifacts, including platform-specific target layouts.
    env = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_PROFILE_TEST_DEBUG="0",
               CARGO_TARGET_DIR=str(OUT / "build"), RUSTFLAGS="-C instrument-coverage",
               LLVM_PROFILE_FILE=str(temp / "build-%p-%m.profraw"))
    env.pop("CARGO_ENCODED_RUSTFLAGS", None)
    test = ["cargo", "test", "--locked", "--offline", "-p", "download-kernel", "--lib", "--tests"]
    output = subprocess.check_output(
        test + ["--no-run", "--message-format=json-render-diagnostics"], env=env, text=True
    )
    executables = [
        item["executable"] for item in map(json.loads, output.splitlines())
        if item.get("executable") and item["profile"]["test"]
    ]
    if not executables:
        raise SystemExit("Cargo 未返回测试程序")
    env["LLVM_PROFILE_FILE"] = str(temp / "tests-%p-%m.profraw")
    args = ["--", "--include-ignored"] if include_ignored else []
    subprocess.run(test + ["--quiet", "--no-fail-fast"] + args, env=env, check=True)
    return executables


def generate(tools, temp, executables, report):
    profiles = list(temp.glob("tests-*.profraw"))
    if len(profiles) < len(executables):
        raise SystemExit("测试进程覆盖率数据不完整")
    profile = temp / "merged.profdata"
    subprocess.run([tools / "llvm-profdata", "merge", "-sparse", *profiles,
                    "-o", profile], check=True)
    objects = [executables[0]] + ["-object=" + e for e in executables[1:]]
    options = [*objects, f"-instr-profile={profile}", "--sources", ROOT / "src"]
    cov = tools / "llvm-cov"
    report.mkdir(parents=True, exist_ok=True)
    data = subprocess.check_output([cov, "export", "--summary-only", *options])
    summary = json.loads(data)["data"][0]
    if not summary["files"] or not summary["totals"]["lines"]["count"]:
        raise SystemExit("src 目录没有可统计的代码")
    subprocess.run([cov, "show", "--show-line-counts-or-regions", "--format=html",
                    f"--output-dir={report}", *options], check=True)
    (report / "summary.json").write_bytes(data)
    rows = [f"### Rust 内核覆盖率 ({report.name})", "",
            "| src | 覆盖数 | 总数 | 覆盖率 |", "|---|---:|---:|---:|"]
    for key in ("lines", "functions", "regions"):
        row = summary["totals"][key]
        rows.append(f"| {key} | {row['covered']} | {row['count']} | {row['percent']:.2f}% |")
    markdown = "\n".join(rows) + "\n"
    (report / "summary.md").write_text(markdown, encoding="utf-8")
    print(markdown)
    print("\n", report / "index.html")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--include-ignored", action="store_true",
                        help="同时运行本机独立 libtorrent 参考客户端测试")
    args = parser.parse_args()
    os.chdir(ROOT)
    tools = llvm_tools()
    OUT.mkdir(parents=True, exist_ok=True)
    report = OUT / ("full" if args.include_ignored else "default")
    # Keep each run isolated, so removed or renamed tests cannot contribute old counts.
    with tempfile.TemporaryDirectory(dir=OUT) as folder:
        temp = Path(folder)
        executables = collect(temp, args.include_ignored)
        generate(tools, temp, executables, report)


if __name__ == "__main__":
    main()
