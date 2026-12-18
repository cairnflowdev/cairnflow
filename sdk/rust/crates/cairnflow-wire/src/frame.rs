// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use bytes::{BufMut, Bytes, BytesMut};
use prost::Message as ProstMessage;
use thiserror::Error;

use crate::types::MessageType;

/// Fixed 8-byte frame header length.
pub const HEADER_LEN: usize = 8;

/// Maximum payload length (16 MiB, docs/protocol-v1.md §4).
pub const MAX_FRAME_LEN: usize = 16 << 20;

/// Bit 15 of the 16-bit flags field: request a durable acknowledgement.
pub const FLAG_REQUESTED_ACK: u16 = 0x8000;

/// Errors raised while framing or decoding protocol messages.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FrameError {
    #[error("reserved flag bits must be 0, got 0x{0:04x}")]
    ReservedFlags(u16),

    #[error("frame payload of {size} bytes exceeds limit of {MAX_FRAME_LEN}")]
    TooLarge { size: u32 },

    #[error("truncated byte stream: {0}")]
    Truncated(String),

    #[error("failed to decode {ty}: {reason}")]
    Decode { ty: MessageType, reason: String },
}

/// Decoded 8-byte frame header.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct FrameHeader {
    pub ty: MessageType,
    pub flags: u16,
    pub length: u32,
}

impl FrameHeader {
    #[inline]
    pub const fn requested_ack(self) -> bool {
        (self.flags & FLAG_REQUESTED_ACK) != 0
    }

    pub fn parse(buf: &[u8]) -> Result<Self, FrameError> {
        if buf.len() < HEADER_LEN {
            return Err(FrameError::Truncated(format!(
                "{} bytes do not form a frame header",
                buf.len()
            )));
        }
        let ty = MessageType(u16::from_be_bytes([buf[0], buf[1]]));
        let flags = u16::from_be_bytes([buf[2], buf[3]]);
        let length = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
        if (flags & !FLAG_REQUESTED_ACK) != 0 {
            return Err(FrameError::ReservedFlags(flags));
        }
        if length as usize > MAX_FRAME_LEN {
            return Err(FrameError::TooLarge { size: length });
        }
        Ok(Self { ty, flags, length })
    }

    pub fn write_into(self, dst: &mut BytesMut) {
        dst.put_u16(self.ty.raw());
        dst.put_u16(self.flags);
        dst.put_u32(self.length);
    }
}

/// One framed message on the wire.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frame {
    pub ty: MessageType,
    pub flags: u16,
    pub payload: Bytes,
}

impl Frame {
    pub fn new(ty: MessageType, flags: u16, payload: impl Into<Bytes>) -> Self {
        Self {
            ty,
            flags,
            payload: payload.into(),
        }
    }

    pub fn from_message<M: ProstMessage>(ty: MessageType, flags: u16, msg: &M) -> Self {
        let mut buf = BytesMut::with_capacity(msg.encoded_len());
        msg.encode(&mut buf)
            .expect("prost encode into BytesMut cannot fail");
        Self {
            ty,
            flags,
            payload: buf.freeze(),
        }
    }

    #[inline]
    pub const fn requested_ack(&self) -> bool {
        (self.flags & FLAG_REQUESTED_ACK) != 0
    }

    #[inline]
    pub fn wire_len(&self) -> usize {
        HEADER_LEN + self.payload.len()
    }

    pub fn encode_into(&self, dst: &mut BytesMut) {
        let len = u32::try_from(self.payload.len())
            .expect("frame payload length exceeds u32::MAX");
        let hdr = FrameHeader {
            ty: self.ty,
            flags: self.flags,
            length: len,
        };
        hdr.write_into(dst);
        dst.extend_from_slice(&self.payload);
    }

    pub fn encode(&self) -> Bytes {
        let mut dst = BytesMut::with_capacity(self.wire_len());
        self.encode_into(&mut dst);
        dst.freeze()
    }

    pub fn decode_payload<M: ProstMessage + Default>(&self) -> Result<M, FrameError> {
        M::decode(self.payload.clone()).map_err(|e| FrameError::Decode {
            ty: self.ty,
            reason: e.to_string(),
        })
    }
}

/// Encode a single frame (header + payload).
pub fn encode_frame(ty: MessageType, flags: u16, payload: &[u8]) -> Bytes {
    let len = u32::try_from(payload.len()).expect("frame payload length exceeds u32::MAX");
    let mut dst = BytesMut::with_capacity(HEADER_LEN + payload.len());
    FrameHeader {
        ty,
        flags,
        length: len,
    }
    .write_into(&mut dst);
    dst.extend_from_slice(payload);
    dst.freeze()
}

/// Encode a protobuf message into a framed byte buffer.
pub fn encode_message<M: ProstMessage>(ty: MessageType, flags: u16, msg: &M) -> Bytes {
    let len = msg.encoded_len();
    let len32 = u32::try_from(len).expect("frame payload length exceeds u32::MAX");
    let mut dst = BytesMut::with_capacity(HEADER_LEN + len);
    FrameHeader {
        ty,
        flags,
        length: len32,
    }
    .write_into(&mut dst);
    msg.encode(&mut dst)
        .expect("prost encode into BytesMut cannot fail");
    dst.freeze()
}

/// Encode a slice of frames concatenated into one byte buffer.
pub fn encode_frames(frames: &[Frame]) -> Bytes {
    let total: usize = frames.iter().map(Frame::wire_len).sum();
    let mut dst = BytesMut::with_capacity(total);
    for f in frames {
        f.encode_into(&mut dst);
    }
    dst.freeze()
}

/// Decode a complete request/response body into frames.
/// Trailing bytes that do not form a complete frame produce [`FrameError::Truncated`].
pub fn decode_frames(mut buf: Bytes) -> Result<Vec<Frame>, FrameError> {
    let mut out = Vec::new();
    while buf.len() >= HEADER_LEN {
        let hdr = FrameHeader::parse(&buf[..HEADER_LEN])?;
        let total = HEADER_LEN + hdr.length as usize;
        if buf.len() < total {
            break;
        }
        let mut chunk = buf.split_to(total);
        let _ = chunk.split_to(HEADER_LEN);
        out.push(Frame {
            ty: hdr.ty,
            flags: hdr.flags,
            payload: chunk,
        });
    }
    if !buf.is_empty() {
        return Err(FrameError::Truncated(format!(
            "{} trailing bytes do not form a frame",
            buf.len()
        )));
    }
    Ok(out)
}

/// Incremental frame splitter for streaming transports (`BIDI_STREAM` over h2c).
///
/// Validates headers as soon as 8 bytes arrive so oversized or invalid frames are
/// rejected without buffering their payloads. Once broken by an error, all subsequent
/// calls return that error.
#[derive(Debug, Default)]
pub struct FrameSplitter {
    buf: BytesMut,
    err: Option<FrameError>,
}

impl FrameSplitter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Frame>, FrameError> {
        if let Some(ref e) = self.err {
            return Err(e.clone());
        }
        if !chunk.is_empty() {
            self.buf.extend_from_slice(chunk);
        }
        let mut out = Vec::new();
        while self.buf.len() >= HEADER_LEN {
            let hdr = match FrameHeader::parse(&self.buf[..HEADER_LEN]) {
                Ok(h) => h,
                Err(e) => {
                    self.err = Some(e.clone());
                    self.buf.clear();
                    return Err(e);
                }
            };
            let total = HEADER_LEN + hdr.length as usize;
            if self.buf.len() < total {
                break;
            }
            let mut raw = self.buf.split_to(total);
            let _ = raw.split_to(HEADER_LEN);
            out.push(Frame {
                ty: hdr.ty,
                flags: hdr.flags,
                payload: raw.freeze(),
            });
        }
        Ok(out)
    }

    #[inline]
    pub fn pending(&self) -> usize {
        self.buf.len()
    }

    pub fn close(&self) -> Result<(), FrameError> {
        if let Some(ref e) = self.err {
            return Err(e.clone());
        }
        if !self.buf.is_empty() {
            return Err(FrameError::Truncated(format!(
                "stream ended {} bytes into a frame",
                self.buf.len()
            )));
        }
        Ok(())
    }
}
