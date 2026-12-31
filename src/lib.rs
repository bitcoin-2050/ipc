// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Talks to a Bitcoin node through its Unix socket: get a block to mine, be told when a better
//! one exists, send back the one found, call any RPC command.
//!
//! For a pool, a solo miner, a Stratum V2 template provider, or any tool that must know at
//! once that the chain moved. Start with [`node_client`]. To play the node's side, implement
//! [`rpc::server::Capability`] and hand it to [`rpc::server::serve_connection`].
//!
//! Everything is written from the specifications, without the C++ library:
//!
//! - [`wire`]: Cap'n Proto's encoding (`capnproto/capnproto@373e61ec doc/encoding.md`);
//! - [`rpc`]: Cap'n Proto's two-party RPC at level 1, promise pipelining included
//!   (`c++/src/capnp/rpc.capnp`, `rpc-twoparty.capnp`), with libmultiprocess's thread
//!   conventions;
//! - [`schema`]: the interfaces of a node: their identifiers, method ordinals and field
//!   positions.
//!
//! The crate opens Unix sockets, and starts the threads that serve them.

#![warn(missing_debug_implementations)]

pub mod node_client;
pub mod rpc;
pub mod schema;
pub mod wire;

/// Compiles the examples of the README with the doctests, so that they never go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;
