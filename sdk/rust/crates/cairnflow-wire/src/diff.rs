// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use crate::types::MessageType;

const WIRE_VARINT: u32 = 0;
const WIRE_FIXED64: u32 = 1;
const WIRE_BYTES: u32 = 2;
const WIRE_FIXED32: u32 = 5;

/// Per command type, field numbers ignored during replay comparison
/// (docs/protocol-v1.md §6): wake-up times and values rewritten by the runtime.
fn replay_ignored(ty: MessageType) -> &'static [u32] {
    match ty {
        MessageType::SLEEP => &[1],
        MessageType::ONE_WAY_CALL => &[4],
        MessageType::SET_STATE => &[3],
        MessageType::GET_EAGER_STATE => &[13, 14],
        MessageType::GET_EAGER_STATE_KEYS => &[14],
        _ => &[],
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RawField {
    wt: i32,
    bytes: Vec<u8>,
}

fn read_varint(buf: &[u8], pos: &mut usize) -> Result<u64, &'static str> {
    let mut val: u64 = 0;
    let mut shift = 0u32;
    for _ in 0..10 {
        if *pos >= buf.len() {
            return Err("truncated varint");
        }
        let b = buf[*pos];
        *pos += 1;
        val |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(val);
        }
        shift += 7;
    }
    Err("varint overflow")
}

fn encode_varint(mut v: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(10);
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
    out
}

fn fields_of(payload: &[u8], ignored: &[u32]) -> BTreeMap<u32, Vec<RawField>> {
    let mut out: BTreeMap<u32, Vec<RawField>> = BTreeMap::new();
    let mut pos = 0usize;
    while pos < payload.len() {
        let tag = match read_varint(payload, &mut pos) {
            Ok(t) => t,
            Err(e) => {
                out.entry(0).or_default().push(RawField {
                    wt: -1,
                    bytes: e.as_bytes().to_vec(),
                });
                break;
            }
        };
        let field = (tag >> 3) as u32;
        let wt = (tag & 0x07) as u32;
        if field == 0 {
            out.entry(0).or_default().push(RawField {
                wt: -1,
                bytes: b"zero field number".to_vec(),
            });
            break;
        }
        let skip = ignored.contains(&field);
        match wt {
            WIRE_VARINT => match read_varint(payload, &mut pos) {
                Ok(v) => {
                    if !skip {
                        out.entry(field).or_default().push(RawField {
                            wt: WIRE_VARINT as i32,
                            bytes: encode_varint(v),
                        });
                    }
                }
                Err(e) => {
                    out.entry(0).or_default().push(RawField {
                        wt: -1,
                        bytes: e.as_bytes().to_vec(),
                    });
                    break;
                }
            },
            WIRE_FIXED64 => {
                if pos + 8 > payload.len() {
                    out.entry(0).or_default().push(RawField {
                        wt: -1,
                        bytes: b"truncated fixed64".to_vec(),
                    });
                    break;
                }
                if !skip {
                    out.entry(field).or_default().push(RawField {
                        wt: WIRE_FIXED64 as i32,
                        bytes: payload[pos..pos + 8].to_vec(),
                    });
                }
                pos += 8;
            }
            WIRE_BYTES => {
                let len = match read_varint(payload, &mut pos) {
                    Ok(l) => match usize::try_from(l) {
                        Ok(n) => n,
                        Err(_) => {
                            out.entry(0).or_default().push(RawField {
                                wt: -1,
                                bytes: b"length overflows usize".to_vec(),
                            });
                            break;
                        }
                    },
                    Err(e) => {
                        out.entry(0).or_default().push(RawField {
                            wt: -1,
                            bytes: e.as_bytes().to_vec(),
                        });
                        break;
                    }
                };
                if pos.saturating_add(len) > payload.len() {
                    out.entry(0).or_default().push(RawField {
                        wt: -1,
                        bytes: b"truncated bytes".to_vec(),
                    });
                    break;
                }
                let slice = &payload[pos..pos + len];
                pos += len;
                if !skip {
                    out.entry(field).or_default().push(RawField {
                        wt: WIRE_BYTES as i32,
                        bytes: slice.to_vec(),
                    });
                }
            }
            WIRE_FIXED32 => {
                if pos + 4 > payload.len() {
                    out.entry(0).or_default().push(RawField {
                        wt: -1,
                        bytes: b"truncated fixed32".to_vec(),
                    });
                    break;
                }
                if !skip {
                    out.entry(field).or_default().push(RawField {
                        wt: WIRE_FIXED32 as i32,
                        bytes: payload[pos..pos + 4].to_vec(),
                    });
                }
                pos += 4;
            }
            _ => {
                out.entry(0).or_default().push(RawField {
                    wt: -1,
                    bytes: b"unknown wire type".to_vec(),
                });
                break;
            }
        }
    }
    out
}

/// Compares a journaled command payload with the command built by the current code.
///
/// Returns `Some(field_number)` for the lowest field that differs, or `None` when the
/// two commands match (ignoring replay-exempt fields like sleep wake-up time or
/// `SetState.value`).
pub fn command_diff(ty: MessageType, journaled: &[u8], current: &[u8]) -> Option<u32> {
    let ignored = replay_ignored(ty);
    let a = fields_of(journaled, ignored);
    let b = fields_of(current, ignored);
    let mut lowest: Option<u32> = None;
    for (&f, xa) in &a {
        let same = b.get(&f).is_some_and(|xb| xb == xa);
        if !same {
            lowest = Some(lowest.map_or(f, |cur| cur.min(f)));
        }
    }
    for (&f, xb) in &b {
        if !a.contains_key(&f) && !xb.is_empty() {
            lowest = Some(lowest.map_or(f, |cur| cur.min(f)));
        }
    }
    lowest
}

/// Extracts the `name` field (tag 12, string) from a command payload.
pub fn entry_name_of(payload: &[u8]) -> String {
    let mut pos = 0usize;
    let mut name = String::new();
    while pos < payload.len() {
        let Ok(tag) = read_varint(payload, &mut pos) else {
            break;
        };
        let field = (tag >> 3) as u32;
        let wt = (tag & 0x07) as u32;
        match wt {
            WIRE_VARINT => {
                if read_varint(payload, &mut pos).is_err() {
                    break;
                }
            }
            WIRE_FIXED64 => {
                if pos + 8 > payload.len() {
                    break;
                }
                pos += 8;
            }
            WIRE_BYTES => {
                let Ok(len) = read_varint(payload, &mut pos) else {
                    break;
                };
                let Ok(len) = usize::try_from(len) else {
                    break;
                };
                if pos.saturating_add(len) > payload.len() {
                    break;
                }
                if field == 12 {
                    name = String::from_utf8_lossy(&payload[pos..pos + len]).into_owned();
                }
                pos += len;
            }
            WIRE_FIXED32 => {
                if pos + 4 > payload.len() {
                    break;
                }
                pos += 4;
            }
            _ => break,
        }
    }
    name
}
