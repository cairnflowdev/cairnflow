# cairnflow-macros

Procedural macros (`#[cairnflow::service]`, `#[cairnflow::object]`,
`#[cairnflow::workflow]`, `#[handler]`, `#[shared]`, `#[main]`) for the
[Cairnflow](https://cairnflow.dev) Rust SDK.

Users normally depend on the top-level [`cairnflow`](https://crates.io/crates/cairnflow)
crate (which re-exports these macros under the default `macros` feature).
