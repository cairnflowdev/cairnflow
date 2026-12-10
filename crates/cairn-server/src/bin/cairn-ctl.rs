// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! The `cairn-ctl` binary entrypoint. The CLI lives in [`cairn_server::ctl::cli`].

#[tokio::main]
async fn main() {
    cairn_server::ctl::cli::main().await;
}
