// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The interfaces a Bitcoin node serves on its socket, as their schemas lay them out: each
//! interface's identifier, each method's ordinal, and the place of each field of each parameter
//! and result struct.
//!
//! Without an explicit `@id`, Cap'n Proto names a declaration by the MD5 of its parent's
//! identifier (eight little-endian bytes) followed by its name, the first eight bytes read
//! big-endian, top bit set (the compiler's `generateChildId`); the identifiers below are
//! recomputed by a test. The field places follow the compiler's layout (fields in ordinal
//! order, each in the smallest hole that fits) and were checked against the headers
//! `capnpc` generates from the same `mining.capnp`.

pub mod common;
pub mod echo;
pub mod init;
pub mod mining;
pub mod proxy;
pub mod rpc_interface;

use crate::wire::{PointerField, StructSize};

/// The identifier of a Cap'n Proto interface, as a call names it (`Call.interfaceId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InterfaceId(pub u64);

/// A method of an interface: the interface, the method's ordinal, its name in the
/// schema (for messages), and whether its first parameter is libmultiprocess's
/// `Context`, which names the server thread that runs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Method {
    /// The interface.
    pub interface: InterfaceId,
    /// The method's ordinal (`Call.methodId`).
    pub ordinal: u16,
    /// Its name in the schema.
    pub name: &'static str,
    /// How it runs on the server.
    pub execution: Execution,
}

/// Where a method runs on the server. A node's methods run where libmultiprocess runs them
/// (`mp/type-context.h`): on the thread the call's `Context` names, or at once on the event loop for a
/// method without one (`interrupt`, `interruptWait`, `makeThread`…).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Execution {
    /// On the event loop, before the next message is read: for a method that answers at once. While it
    /// runs, nothing else is heard on its connection, not even that the client left.
    OnEventLoop,
    /// On a thread of its own, for a method of your interface that waits or takes long. The connection goes
    /// on: other calls are served meanwhile, and end in any order, and the call is told when its client gives
    /// up or leaves (`IncomingCall::cancellation`).
    OnItsOwnThread,
    /// On the thread named by the `Context` in this pointer of the parameters.
    OnContextThread {
        /// The pointer holding the `Context`.
        context: PointerField,
    },
}

/// The `Context` of every method that has one: the first parameter, pointer 0.
pub const CONTEXT_FIRST: Execution = Execution::OnContextThread {
    context: PointerField::new(0),
};

/// A struct with no field: the parameters or results of a method without any.
pub const EMPTY_STRUCT: StructSize = StructSize::new(0, 0);

/// Parameters made of the `Context` alone.
pub mod context_only_params {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 1);
    /// `context @0 :Proxy.Context`.
    pub const CONTEXT: PointerField = PointerField::new(0);
}

/// Results made of one pointer, `result @0`.
pub mod pointer_result {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 1);
    /// `result @0`.
    pub const RESULT: PointerField = PointerField::new(0);
}

/// Results made of one `Bool`, `result @0`.
pub mod bool_result {
    use crate::wire::{DataField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(1, 0);
    /// `result @0 :Bool`.
    pub const RESULT: DataField<bool> = DataField::new(0, false);
}

/// Results of a check or submission: `reason @0 :Text`, `debug @1 :Text`,
/// `result @2 :Bool` (`checkBlock`, `submitBlock`, `submitSolution`).
pub mod verdict_results {
    use crate::wire::{DataField, PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(1, 2);
    /// `reason`.
    pub const REASON: PointerField = PointerField::new(0);
    /// `debug`.
    pub const DEBUG: PointerField = PointerField::new(1);
    /// `result`.
    pub const RESULT: DataField<bool> = DataField::new(0, false);
}

/// The name Cap'n Proto's C++ implementation gives an interface in its errors: the schema file
/// as a node names it, then the interface (`capnp/init.capnp:Init`).
#[must_use]
pub fn interface_name(interface: InterfaceId) -> Option<&'static str> {
    let names = [
        (init::INIT, "capnp/init.capnp:Init"),
        (mining::MINING, "capnp/mining.capnp:Mining"),
        (mining::BLOCK_TEMPLATE, "capnp/mining.capnp:BlockTemplate"),
        (echo::ECHO, "capnp/echo.capnp:Echo"),
        (rpc_interface::RPC, "capnp/rpc.capnp:Rpc"),
        (proxy::THREAD_MAP, "mp/proxy.capnp:ThreadMap"),
        (proxy::THREAD, "mp/proxy.capnp:Thread"),
    ];
    names
        .into_iter()
        .find(|(known, _)| *known == interface)
        .map(|(_, name)| name)
}

/// Every method of every interface, for dispatch and for the tests.
#[must_use]
pub fn all_methods() -> Vec<Method> {
    let mut methods = Vec::new();
    methods.extend_from_slice(&proxy::THREAD_MAP_METHODS);
    methods.extend_from_slice(&proxy::THREAD_METHODS);
    methods.extend_from_slice(&init::METHODS);
    methods.extend_from_slice(&echo::METHODS);
    methods.extend_from_slice(&mining::MINING_METHODS);
    methods.extend_from_slice(&mining::BLOCK_TEMPLATE_METHODS);
    methods.extend_from_slice(&rpc_interface::METHODS);
    methods
}

/// The method `ordinal` of `interface`, if the schema has it.
#[must_use]
pub fn find_method(interface: InterfaceId, ordinal: u16) -> Option<Method> {
    all_methods()
        .into_iter()
        .find(|method| method.interface == interface && method.ordinal == ordinal)
}

#[cfg(test)]
mod tests;
