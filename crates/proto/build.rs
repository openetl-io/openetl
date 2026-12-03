use std::path::Path;

const PROTOS: &[&str] = &[
    "openetl/connector/v1/check.proto",
    "openetl/connector/v1/connector.proto",
    "openetl/connector/v1/destination.proto",
    "openetl/connector/v1/errors.proto",
    "openetl/connector/v1/host.proto",
    "openetl/connector/v1/source.proto",
    "openetl/engine/v1/engine.proto",
    "openetl/engine/v1/frames.proto",
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../proto");
    println!("cargo:rerun-if-changed={}", root.display());
    let fds = protox::compile(PROTOS, [&root])?;
    let out = std::env::var_os("OUT_DIR").ok_or("OUT_DIR isn't set")?;
    std::fs::write(
        Path::new(&out).join("descriptors.bin"),
        prost::Message::encode_to_vec(&fds),
    )?;
    tonic_prost_build::configure().compile_fds(fds)?;
    Ok(())
}
