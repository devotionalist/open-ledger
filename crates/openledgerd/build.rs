//! Build script: compile `bookie.proto` into the server stubs used by openledgerd.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto = "../../proto/bookie/v1/bookie.proto";
    println!("cargo:rerun-if-changed={proto}");
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(false)
        .compile_protos(&[proto], &["../../proto"])?;
    Ok(())
}
