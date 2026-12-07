// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use protobuf_build::Builder;

fn main() {
    let base = std::env::var("CARGO_MANIFEST_DIR").unwrap_or_else(|_| ".".to_string());
    let mut builder = Builder::new();
    builder
        .search_dir_for_protos(&format!("{base}/proto"))
        .includes(&[format!("{base}/include"), format!("{base}/proto")])
        .include_google_protos();
    #[cfg(feature = "prost-codec")]
    builder
        .wrapper_options(protobuf_build::GenOpt::all() - protobuf_build::GenOpt::MESSAGE)
        // Cargo merges features, so another crate in the build may enable
        // `protobuf-build/grpcio-prost-codec`. Opt out of its Prost 0.11
        // generator so that this crate always gets code for Prost 0.14.
        .grpcio_prost_generator(false);
    builder.generate()
}
