// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use std::path::PathBuf;
use std::process::Command;

#[test]
fn proto_generated_code_is_in_sync() {
    let has_protoc = Command::new("protoc").arg("--version").output().is_ok();
    if !has_protoc {
        if std::env::var_os("CI").is_some() {
            panic!("protoc must be installed in CI to check pre-generated prost code");
        }
        eprintln!("skipping proto_generated_code_is_in_sync: protoc not on PATH");
        return;
    }

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let out_dir =
        std::env::temp_dir().join(format!("cairnflow-wire-proto-drift-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&out_dir);
    std::fs::create_dir_all(&out_dir).expect("create temp out_dir");

    let mut cfg = prost_build::Config::new();
    cfg.out_dir(&out_dir);
    cfg.bytes([".dev.cairnflow.service.protocol"]);
    cfg.compile_protos(
        &[manifest_dir.join("proto/protocol.proto")],
        &[manifest_dir.join("proto")],
    )
    .expect("prost_build compile_protos");

    let fresh = std::fs::read_to_string(out_dir.join("dev.cairnflow.service.protocol.rs"))
        .expect("read freshly generated file");
    let committed =
        std::fs::read_to_string(manifest_dir.join("src/gen/dev.cairnflow.service.protocol.rs"))
            .expect("read committed src/gen/dev.cairnflow.service.protocol.rs");
    let _ = std::fs::remove_dir_all(&out_dir);

    assert_eq!(
        committed, fresh,
        "src/gen/dev.cairnflow.service.protocol.rs drifted from proto/protocol.proto; regenerate it"
    );
}
