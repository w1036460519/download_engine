fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=engine.proto");
    prost_build::Config::new()
        .protoc_executable(protoc_bin_vendored::protoc_bin_path().unwrap())
        .compile_protos(&["engine.proto"], &["."])
}
