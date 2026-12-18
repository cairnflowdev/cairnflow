// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use rand_core::{Error as RandError, RngCore};

/// Replacement for a zero seed (xorshift64* has a fixed point at 0).
const ZERO_SEED: u64 = 0x9E37_79B9_7F4A_7C15;
const MULTIPLIER: u64 = 0x2545_F491_4F6C_DD1D;

/// Deterministic invocation PRNG (`xorshift64*`) seeded from `StartMessage.random_seed`.
///
/// Produces the exact same sequence as the TypeScript, Python, and Go SDKs for the same
/// seed, so an invocation journaled in one SDK replays identically in another.
#[derive(Clone, Debug)]
pub struct CairnRng {
    state: u64,
}

impl CairnRng {
    pub const fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 { ZERO_SEED } else { seed },
        }
    }

    /// Returns the next 64-bit pseudorandom output.
    #[inline]
    pub fn next_u64_raw(&mut self) -> u64 {
        let mut s = self.state;
        s ^= s >> 12;
        s ^= s << 25;
        s ^= s >> 27;
        self.state = s;
        s.wrapping_mul(MULTIPLIER)
    }

    /// Returns a uniform float in `[0.0, 1.0)` using the top 53 bits, matching
    /// `ctx.random()` in the TypeScript, Python, and Go SDKs.
    #[inline]
    pub fn next_f64(&mut self) -> f64 {
        ((self.next_u64_raw() >> 11) as f64) / ((1u64 << 53) as f64)
    }

    /// Generates a deterministic RFC 4122 version 4 UUID string from this RNG.
    pub fn uuid_v4(&mut self) -> String {
        let mut bytes = [0u8; 16];
        let hi = self.next_u64_raw();
        let lo = self.next_u64_raw();
        bytes[0..8].copy_from_slice(&hi.to_be_bytes());
        bytes[8..16].copy_from_slice(&lo.to_be_bytes());
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        format!(
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            bytes[0], bytes[1], bytes[2], bytes[3],
            bytes[4], bytes[5],
            bytes[6], bytes[7],
            bytes[8], bytes[9],
            bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        )
    }
}

impl RngCore for CairnRng {
    fn next_u32(&mut self) -> u32 {
        (self.next_u64_raw() >> 32) as u32
    }

    fn next_u64(&mut self) -> u64 {
        self.next_u64_raw()
    }

    fn fill_bytes(&mut self, dest: &mut [u8]) {
        let mut chunks = dest.chunks_exact_mut(8);
        for chunk in &mut chunks {
            chunk.copy_from_slice(&self.next_u64_raw().to_le_bytes());
        }
        let rem = chunks.into_remainder();
        if !rem.is_empty() {
            let tail = self.next_u64_raw().to_le_bytes();
            rem.copy_from_slice(&tail[..rem.len()]);
        }
    }

    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), RandError> {
        self.fill_bytes(dest);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_seed_produces_non_zero_sequence() {
        let mut r = CairnRng::new(0);
        let a = r.next_u64();
        let b = r.next_u64();
        assert_ne!(a, 0);
        assert_ne!(a, b);
    }

    #[test]
    fn matches_xorshift64star_reference_vector() {
        let mut r = CairnRng::new(42);
        let v1 = r.next_u64();
        let mut s: u64 = 42;
        s ^= s >> 12;
        s ^= s << 25;
        s ^= s >> 27;
        assert_eq!(v1, s.wrapping_mul(MULTIPLIER));
        let f = r.next_f64();
        assert!((0.0..1.0).contains(&f));
    }

    #[test]
    fn uuid_v4_has_valid_version_and_variant() {
        let mut r = CairnRng::new(12345);
        let u = r.uuid_v4();
        assert_eq!(u.len(), 36);
        assert_eq!(&u[14..15], "4");
        assert!(matches!(&u[19..20], "8" | "9" | "a" | "b"));
    }
}
