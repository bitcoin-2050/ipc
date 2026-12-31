// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Cap'n Proto's two-party RPC (`capnproto/capnproto@373e61ec c++/src/capnp/rpc.capnp`,
//! `rpc-twoparty.capnp`), at the level a node uses: capabilities passed in parameters and
//! results, calls addressed to promised answers (pipelining), and libmultiprocess's conventions
//! for the server threads.
//!
//! - [`server`]: a connection served to a client, by threads;
//! - [`client`]: a blocking client of a server.

mod busy_door;
pub mod client;
#[cfg(feature = "test-support")]
pub mod protocol;
#[cfg(not(feature = "test-support"))]
#[allow(
    unreachable_pub,
    dead_code,
    reason = "public for this crate's own tests only"
)]
pub(crate) mod protocol;
pub mod server;
mod socket;

pub use protocol::{ExceptionInfo, ExceptionKind};
