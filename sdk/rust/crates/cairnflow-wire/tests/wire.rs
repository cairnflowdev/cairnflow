// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::path::PathBuf;

use bytes::Bytes;
use cairnflow_wire::{
    command_diff, decode_frames, decode_message, encode_frame, encode_message, entry_name_of, pb,
    Frame, FrameError, FrameSplitter, Message, MessageType, SuspensionTree, FLAG_REQUESTED_ACK,
    MAX_FRAME_LEN,
};
use proptest::prelude::*;
use prost::Message as ProstMessage;
use serde::Deserialize;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../..")
        .canonicalize()
        .expect("repo root")
}

#[test]
fn protocol_proto_matches_engine_copy() {
    let sdk_proto = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("proto/protocol.proto");
    let engine_proto = repo_root().join("crates/cairn-protocol/proto/protocol.proto");
    let a = std::fs::read(&sdk_proto).expect("read sdk protocol.proto");
    let b = std::fs::read(&engine_proto).expect("read engine protocol.proto");
    assert_eq!(
        a, b,
        "sdk/rust protocol.proto drifted from crates/cairn-protocol/proto/protocol.proto"
    );
}

#[derive(Deserialize)]
struct VectorFile {
    vectors: Vec<Vector>,
}

#[derive(Deserialize)]
struct Vector {
    name: String,
    tree: JsonTree,
    hex: String,
    states: Vec<VectorState>,
}

#[derive(Deserialize)]
struct JsonTree {
    combinator: String,
    #[serde(default)]
    completions: Vec<u32>,
    #[serde(default)]
    signals: Vec<u32>,
    #[serde(default)]
    names: Vec<String>,
    #[serde(default)]
    nested: Vec<JsonTree>,
}

impl From<&JsonTree> for SuspensionTree {
    fn from(j: &JsonTree) -> Self {
        Self {
            all: j.combinator == "all",
            completions: j.completions.clone(),
            signals: j.signals.clone(),
            names: j.names.clone(),
            nested: j.nested.iter().map(SuspensionTree::from).collect(),
        }
    }
}

#[derive(Deserialize)]
struct VectorState {
    #[serde(default)]
    completions: Vec<u32>,
    #[serde(default)]
    signals: Vec<u32>,
    #[serde(default)]
    names: Vec<String>,
    satisfied: bool,
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

#[test]
fn suspension_vectors_match_conformance() {
    let path = repo_root().join("conformance/suspension-vectors.json");
    let raw = std::fs::read_to_string(&path).expect("read suspension-vectors.json");
    let vf: VectorFile = serde_json::from_str(&raw).expect("parse suspension-vectors.json");
    assert!(!vf.vectors.is_empty());

    for v in &vf.vectors {
        let tree = SuspensionTree::from(&v.tree);
        let msg = tree.to_message();
        let encoded = msg.encode_to_vec();
        assert_eq!(
            hex_encode(&encoded),
            v.hex,
            "encoded hex mismatch for vector '{}'",
            v.name
        );

        for (i, st) in v.states.iter().enumerate() {
            let comps: HashSet<u32> = st.completions.iter().copied().collect();
            let sigs: HashSet<u32> = st.signals.iter().copied().collect();
            let names: HashSet<&str> = st.names.iter().map(String::as_str).collect();
            let got = tree.is_satisfied(
                |c| comps.contains(&c),
                |s| sigs.contains(&s),
                |n| names.contains(n),
            );
            assert_eq!(
                got, st.satisfied,
                "satisfaction mismatch for vector '{}' state #{i}",
                v.name
            );
        }
    }
}

#[test]
fn frame_roundtrip_and_splitter_arbitrary_chunks() {
    let sleep = pb::SleepCommandMessage {
        wake_up_time: 1_700_000_001_000,
        result_completion_id: 1,
        name: "sleep".into(),
    };
    let get = pb::GetStateCommandMessage {
        key: Bytes::from_static(b"count"),
        result_completion_id: 2,
        name: "count".into(),
    };
    let mut stream = Vec::new();
    stream.extend_from_slice(&encode_message(
        MessageType::SLEEP,
        FLAG_REQUESTED_ACK,
        &sleep,
    ));
    stream.extend_from_slice(&encode_message(MessageType::GET_STATE, 0, &get));

    let decoded = decode_frames(Bytes::from(stream.clone())).expect("decode_frames");
    assert_eq!(decoded.len(), 2);
    assert!(decoded[0].requested_ack());
    assert_eq!(
        decode_message(&decoded[0]).unwrap(),
        Message::Sleep(sleep.clone())
    );
    assert_eq!(
        decode_message(&decoded[1]).unwrap(),
        Message::GetState(get.clone())
    );

    // Feed 1 byte at a time into FrameSplitter.
    let mut splitter = FrameSplitter::new();
    let mut got = Vec::new();
    for b in &stream {
        got.extend(splitter.push(std::slice::from_ref(b)).unwrap());
    }
    splitter.close().unwrap();
    assert_eq!(got, decoded);
}

#[test]
fn frame_errors_checked_immediately() {
    // Reserved flag bit set
    let bad_flags = encode_frame(MessageType::END, 0x0001, &[]);
    assert!(matches!(
        decode_frames(bad_flags),
        Err(FrameError::ReservedFlags(0x0001))
    ));

    // Payload length above 16 MiB rejected on header alone
    let mut hdr = Vec::new();
    hdr.extend_from_slice(&MessageType::OUTPUT.raw().to_be_bytes());
    hdr.extend_from_slice(&0u16.to_be_bytes());
    hdr.extend_from_slice(&((MAX_FRAME_LEN as u32) + 1).to_be_bytes());
    let mut splitter = FrameSplitter::new();
    assert!(matches!(
        splitter.push(&hdr),
        Err(FrameError::TooLarge { .. })
    ));
    // Splitter stays poisoned after error
    assert!(splitter.push(&[]).is_err());
}

#[test]
fn command_diff_ignores_replay_exempt_fields() {
    let a = pb::SleepCommandMessage {
        wake_up_time: 1000,
        result_completion_id: 1,
        name: "sleep".into(),
    }
    .encode_to_vec();
    let b = pb::SleepCommandMessage {
        wake_up_time: 9999,
        result_completion_id: 1,
        name: "sleep".into(),
    }
    .encode_to_vec();
    assert_eq!(command_diff(MessageType::SLEEP, &a, &b), None);

    let c = pb::SleepCommandMessage {
        wake_up_time: 1000,
        result_completion_id: 2,
        name: "sleep".into(),
    }
    .encode_to_vec();
    assert_eq!(command_diff(MessageType::SLEEP, &a, &c), Some(11));
    assert_eq!(entry_name_of(&a), "sleep");
}

#[test]
fn suspension_merge_sorts_utf16() {
    let t1 = SuspensionTree::first_named_signal("\u{1F600}"); // surrogate pair: 0xD83D ...
    let t2 = SuspensionTree::first_named_signal("\u{E000}"); // BMP private use: 0xE000
                                                             // In UTF-8, U+E000 < U+1F600, but in UTF-16, 0xD83D < 0xE000!
    let merged = SuspensionTree::merge(vec![t2, t1]);
    assert_eq!(merged.names, vec!["\u{1F600}", "\u{E000}"]);
}

proptest! {
    #[test]
    fn splitter_never_panics_on_arbitrary_bytes(data in proptest::collection::vec(any::<u8>(), 0..512), split in 0usize..512) {
        let _ = decode_frames(Bytes::from(data.clone()));
        let mut s = FrameSplitter::new();
        let mid = split.min(data.len());
        let _ = s.push(&data[..mid]);
        let _ = s.push(&data[mid..]);
        let _ = s.close();
    }

    #[test]
    fn valid_frames_roundtrip(
        frames in proptest::collection::vec(
            (any::<u16>(), any::<bool>(), proptest::collection::vec(any::<u8>(), 0..64)),
            0..8
        )
    ) {
        let mut raw = Vec::new();
        let mut expected = Vec::new();
        for (ty, ack, payload) in frames {
            let flags = if ack { FLAG_REQUESTED_ACK } else { 0 };
            let f = Frame::new(MessageType(ty), flags, payload);
            raw.extend_from_slice(&f.encode());
            expected.push(f);
        }
        let got = decode_frames(Bytes::from(raw)).unwrap();
        prop_assert_eq!(got, expected);
    }
}
