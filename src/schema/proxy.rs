// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! libmultiprocess's own interfaces (`proxy.capnp`, file `@0xcc316e3f71a040fb`): the
//! `ThreadMap` a client asks for server threads, the `Thread` it names in each call's
//! `Context`, and the `Context` struct itself.

use super::{EMPTY_STRUCT, Execution, InterfaceId, Method};
use crate::wire::StructSize;

/// The file's identifier, the parent of its declarations' identifiers.
pub const FILE_ID: u64 = 0xcc31_6e3f_71a0_40fb;
/// `interface ThreadMap`.
pub const THREAD_MAP: InterfaceId = InterfaceId(0xee5e_3717_9ad9_dc9d);
/// `interface Thread`.
pub const THREAD: InterfaceId = InterfaceId(0x81c1_e260_0d0b_56c5);

/// `ThreadMap.makeThread @0 (name :Text) -> (result :Thread)`.
pub const MAKE_THREAD: Method = Method {
    interface: THREAD_MAP,
    ordinal: 0,
    name: "makeThread",
    execution: Execution::OnEventLoop,
};
/// `ThreadMap.makePool @1 (count :UInt32) -> ()`.
pub const MAKE_POOL: Method = Method {
    interface: THREAD_MAP,
    ordinal: 1,
    name: "makePool",
    execution: Execution::OnEventLoop,
};
/// `Thread.getName @0 () -> (result :Text)`.
pub const GET_NAME: Method = Method {
    interface: THREAD,
    ordinal: 0,
    name: "getName",
    execution: Execution::OnEventLoop,
};

/// The methods of `ThreadMap`.
pub const THREAD_MAP_METHODS: [Method; 2] = [MAKE_THREAD, MAKE_POOL];
/// The methods of `Thread`.
pub const THREAD_METHODS: [Method; 1] = [GET_NAME];

/// `makeThread`'s parameters.
pub mod make_thread_params {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 1);
    /// `name @0 :Text`.
    pub const NAME: PointerField = PointerField::new(0);
}

/// `makePool`'s parameters.
pub mod make_pool_params {
    use crate::wire::{DataField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(1, 0);
    /// `count @0 :UInt32`.
    pub const COUNT: DataField<u32> = DataField::new(0, 0);
}

/// `getName`'s parameters: none.
pub const GET_NAME_PARAMS: StructSize = EMPTY_STRUCT;

/// `struct Context`.
pub mod context {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 2);
    /// `thread @0 :Thread`: the server thread to run the call on.
    pub const THREAD: PointerField = PointerField::new(0);
    /// `callbackThread @1 :Thread`: the client thread for callbacks.
    pub const CALLBACK_THREAD: PointerField = PointerField::new(1);
}
