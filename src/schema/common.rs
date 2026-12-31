// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! What the interfaces share (`common.capnp`, file `@0xcd2c6232cb484a28`).

/// The file's identifier.
pub const FILE_ID: u64 = 0xcd2c_6232_cb48_4a28;

/// `struct BlockRef { hash @0 :Data; height @1 :Int32; }`: a block's hash (32 bytes,
/// internal order) and height.
pub mod block_ref {
    use crate::wire::{DataField, PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(1, 1);
    /// `hash @0 :Data`.
    pub const HASH: PointerField = PointerField::new(0);
    /// `height @1 :Int32`.
    pub const HEIGHT: DataField<i32> = DataField::new(0, 0);
}
