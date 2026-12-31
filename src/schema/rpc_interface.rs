// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! `interface Rpc` (`rpc.capnp`, file `@0x9c3505dc45e146ac`): a JSON-RPC request executed as
//! the HTTP server of the node would.

use super::{CONTEXT_FIRST, InterfaceId, Method};

/// The file's identifier.
pub const FILE_ID: u64 = 0x9c35_05dc_45e1_46ac;
/// `interface Rpc`.
pub const RPC: InterfaceId = InterfaceId(0xacb1_d37f_0a71_3129);

/// `executeRpc @0 (context :Proxy.Context, request :Text, uri :Text, user :Text) ->
/// (result :Text)`.
pub const EXECUTE_RPC: Method = Method {
    interface: RPC,
    ordinal: 0,
    name: "executeRpc",
    execution: CONTEXT_FIRST,
};

/// The methods of `Rpc`.
pub const METHODS: [Method; 1] = [EXECUTE_RPC];

/// `executeRpc`'s parameters.
pub mod execute_rpc_params {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 4);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `request @1 :Text`: the JSON-RPC request.
    pub const REQUEST: PointerField = PointerField::new(1);
    /// `uri @2 :Text`: the HTTP path (`/` or `/wallet/<name>`).
    pub const URI: PointerField = PointerField::new(2);
    /// `user @3 :Text`: the user the request runs as.
    pub const USER: PointerField = PointerField::new(3);
}
