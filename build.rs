fn main() {
    println!("cargo:rerun-if-changed=proto/gtfs-realtime.proto");
    protobuf_codegen::Codegen::new()
        .pure()
        .cargo_out_dir("protos")
        .include("proto")
        .input("proto/gtfs-realtime.proto")
        .run_from_script();
}
