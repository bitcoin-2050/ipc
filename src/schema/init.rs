// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! `interface Init` (`init.capnp`, file `@0xf2c5cfa319406aa6`): what a client meets first on
//! the socket of a node.

use super::{CONTEXT_FIRST, Execution, InterfaceId, Method};

/// The file's identifier.
pub const FILE_ID: u64 = 0xf2c5_cfa3_1940_6aa6;
/// `interface Init`.
pub const INIT: InterfaceId = InterfaceId(0x8838_c700_ba5c_ba65);

/// `construct @0 (threadMap: Proxy.ThreadMap) -> (threadMap :Proxy.ThreadMap)`.
pub const CONSTRUCT: Method = Method {
    interface: INIT,
    ordinal: 0,
    name: "construct",
    execution: Execution::OnEventLoop,
};
/// `makeEcho @1 (context :Proxy.Context) -> (result :Echo.Echo)`.
pub const MAKE_ECHO: Method = Method {
    interface: INIT,
    ordinal: 1,
    name: "makeEcho",
    execution: CONTEXT_FIRST,
};
/// `makeMiningOld2 @2 () -> ()`: deprecated, answered by an error.
pub const MAKE_MINING_OLD_2: Method = Method {
    interface: INIT,
    ordinal: 2,
    name: "makeMiningOld2",
    execution: Execution::OnEventLoop,
};
/// `makeMining @3 (context :Proxy.Context) -> (result :Mining.Mining)`.
pub const MAKE_MINING: Method = Method {
    interface: INIT,
    ordinal: 3,
    name: "makeMining",
    execution: CONTEXT_FIRST,
};
/// `makeRpc @4 (context :Proxy.Context) -> (result :Rpc.Rpc)`.
pub const MAKE_RPC: Method = Method {
    interface: INIT,
    ordinal: 4,
    name: "makeRpc",
    execution: CONTEXT_FIRST,
};

/// The methods of `Init`.
pub const METHODS: [Method; 5] = [
    CONSTRUCT,
    MAKE_ECHO,
    MAKE_MINING_OLD_2,
    MAKE_MINING,
    MAKE_RPC,
];

/// `construct`'s parameters and results: one `ThreadMap`.
pub mod construct_struct {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 1);
    /// `threadMap @0`.
    pub const THREAD_MAP: PointerField = PointerField::new(0);
}

/// The error a node answers to `makeMiningOld2`.
pub const MAKE_MINING_OLD_2_ERROR: &str =
    "Old mining interface (@2) not supported. Please update your client!";
