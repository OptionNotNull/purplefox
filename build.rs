fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/purplefox.proto");
    // protox = pure-Rust protobuf compiler, so no system `protoc` is needed.
    let fds = protox::compile(["proto/purplefox.proto"], ["proto"])?;
    tonic_prost_build::configure()
        .type_attribute(".", "#[derive(serde::Serialize)]")
        .compile_fds(fds)?;
    Ok(())
}
