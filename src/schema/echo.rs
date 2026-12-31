// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! `interface Echo` (`echo.capnp`, file `@0x888b4f7f51e691f7`): a test interface that returns
//! its text.

use super::{CONTEXT_FIRST, InterfaceId, Method};

/// The file's identifier.
pub const FILE_ID: u64 = 0x888b_4f7f_51e6_91f7;
/// `interface Echo`.
pub const ECHO: InterfaceId = InterfaceId(0xd36b_8964_0dc9_4399);

/// `destroy @0 (context :Proxy.Context) -> ()`.
pub const DESTROY: Method = Method {
    interface: ECHO,
    ordinal: 0,
    name: "destroy",
    execution: CONTEXT_FIRST,
};
/// `echo @1 (context :Proxy.Context, echo: Text) -> (result :Text)`.
pub const ECHO_METHOD: Method = Method {
    interface: ECHO,
    ordinal: 1,
    name: "echo",
    execution: CONTEXT_FIRST,
};

/// The methods of `Echo`.
pub const METHODS: [Method; 2] = [DESTROY, ECHO_METHOD];

/// `echo`'s parameters.
pub mod echo_params {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 2);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `echo @1 :Text`.
    pub const ECHO: PointerField = PointerField::new(1);
}
