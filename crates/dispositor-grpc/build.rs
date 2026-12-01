fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut prost = prost_build::Config::new();
    prost.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?);
    tonic_build::configure()
        .file_descriptor_set_path(out.join("admission-descriptor.bin"))
        .compile_protos_with_config(prost, &["proto/admission.proto"], &["proto"])?;
    Ok(())
}
