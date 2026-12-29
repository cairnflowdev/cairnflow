# cairnflow-core

Deterministic turn execution engine, `xorshift64*` PRNG, Ed25519 request identity
verification, wire v5 replay cache, wire v6 segmented values, and `BIDI_STREAM` session
driver for the [Cairnflow](https://cairnflow.dev) Rust SDK.

Users normally depend on the top-level [`cairnflow`](https://crates.io/crates/cairnflow)
crate rather than using `cairnflow-core` directly.
