#[cfg(not(feature = "link"))]
fn main() {}

#[cfg(feature = "link")]
fn main() {
    use std::{env, fs, path::PathBuf};

    let target = env::var("TARGET").unwrap();
    let version = include_str!("../.libtorrent-version").trim();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../target/libtorrent")
        .join(version);
    let sdk = fs::read_dir(&root)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.join(&target).join("defines.txt").is_file())
        .unwrap_or_else(|| {
            panic!(
                "Missing libtorrent {version} for {target}. Run scripts/fetch_libtorrent.py first."
            )
        });
    let prefix = sdk.join(&target);
    let lib = prefix.join("lib");
    println!("cargo:rerun-if-changed=../.libtorrent-version");
    println!("cargo:rerun-if-changed=cpp/bridge.cpp");
    println!("cargo:rerun-if-changed={}", prefix.display());
    println!(
        "cargo:rerun-if-changed={}",
        sdk.join("include/boost/version.hpp").display()
    );

    let mut build = cc::Build::new();
    build
        .cpp(true)
        .cpp_link_stdlib(None)
        .std("c++17")
        .define("NDEBUG", None)
        .include(prefix.join("include"))
        .include(sdk.join("include"))
        .file("cpp/bridge.cpp");
    let definitions = fs::read_to_string(prefix.join("defines.txt")).unwrap();
    for line in definitions.lines().filter(|line| !line.is_empty()) {
        match line.split_once('=') {
            Some((key, value)) => build.define(key, value),
            None => build.define(line, None),
        };
    }
    let windows = target.ends_with("-msvc");
    if windows {
        build
            .define("_WIN32_WINNT", "0x0A00")
            .flag("/EHsc")
            .flag("/bigobj");
    }
    build.compile("download_lt_bridge");
    println!("cargo:rustc-link-search=native={}", lib.display());
    println!("cargo:rustc-link-lib=static=torrent-rasterbar");
    for name in ["ssl", "crypto"] {
        let prefix = if windows { "lib" } else { "" };
        println!("cargo:rustc-link-lib=static={prefix}{name}");
    }
    if windows {
        for name in [
            "bcrypt", "mswsock", "ws2_32", "iphlpapi", "crypt32", "advapi32", "user32",
        ] {
            println!("cargo:rustc-link-lib={name}");
        }
    } else if target.ends_with("-android") {
        let compiler = build.get_compiler();
        for name in ["c++_static", "c++abi", "unwind"] {
            let output = compiler
                .to_command()
                .arg(format!("--print-file-name=lib{name}.a"))
                .output()
                .unwrap();
            let file = PathBuf::from(String::from_utf8(output.stdout).unwrap().trim());
            assert!(
                output.status.success() && file.is_file(),
                "Missing NDK library {name}"
            );
            println!(
                "cargo:rustc-link-search=native={}",
                file.parent().unwrap().display()
            );
            println!("cargo:rustc-link-lib=static={name}");
        }
        println!("cargo:rustc-link-lib=log");
    } else {
        // Apple SDK and Zig both use libc++.
        println!("cargo:rustc-link-lib=c++");
        if target.contains("-apple-") {
            for name in ["CoreFoundation", "SystemConfiguration", "Security"] {
                println!("cargo:rustc-link-lib=framework={name}");
            }
        }
    }
}
