// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Cap'n Proto's encoding, written from its specification (`capnproto/capnproto@373e61ec
//! doc/encoding.md`, Cap'n Proto 1.5.0):
//!
//! - [`reader`]: a received message read under the reference's limits;
//! - [`builder`]: a message written in one segment.
//!
//! The calls write and read their messages by themselves. To keep one in a file, write
//! [`into_frame`](builder::MessageBuilder::into_frame), and read it back with [`read_message`], then a
//! [`MessageReader`](reader::MessageReader).
//!
//! A field lives at a fixed place in its struct, given here by [`DataField`] and
//! [`PointerField`]; a field outside the struct's sections reads as its default, and a
//! default is stored by exclusive or, so that an all-zero struct holds every default.

pub mod builder;
#[cfg(feature = "test-support")]
pub mod frame;
#[cfg(not(feature = "test-support"))]
#[allow(
    unreachable_pub,
    dead_code,
    reason = "public for this crate's own tests only"
)]
pub(crate) mod frame;
#[cfg(feature = "test-support")]
pub mod pointer;
#[cfg(not(feature = "test-support"))]
#[allow(
    unreachable_pub,
    dead_code,
    reason = "public for this crate's own tests only"
)]
pub(crate) mod pointer;
pub mod reader;

use std::fmt;

pub use frame::{FrameError, OwnedMessage, read_message};

/// Bytes in a Cap'n Proto word.
pub const WORD_BYTES: usize = 8;
/// Bits in a Cap'n Proto word.
pub const WORD_BITS: u32 = 64;

/// The size of a struct: its data section in words, then its pointer section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StructSize {
    /// Words of the data section.
    pub data_words: u16,
    /// Pointers of the pointer section.
    pub pointer_count: u16,
}

impl StructSize {
    /// A struct of `data_words` words of data and `pointer_count` pointers.
    #[must_use]
    pub const fn new(data_words: u16, pointer_count: u16) -> StructSize {
        StructSize {
            data_words,
            pointer_count,
        }
    }

    /// The struct's words, both sections.
    #[must_use]
    pub const fn total_words(self) -> usize {
        self.data_words as usize + self.pointer_count as usize
    }
}

/// A value of a data section: its width, and its bits as stored.
pub trait WireValue: Copy + PartialEq + fmt::Debug {
    /// Its width in bits (1 for a `Bool`).
    const BITS: u32;
    /// Its bits, in the low `BITS` bits.
    fn to_bits(self) -> u64;
    /// The value of the low `BITS` bits of `bits`.
    fn from_bits(bits: u64) -> Self;
}

impl WireValue for bool {
    const BITS: u32 = 1;
    fn to_bits(self) -> u64 {
        u64::from(self)
    }
    fn from_bits(bits: u64) -> bool {
        bits & 1 == 1
    }
}

/// [`WireValue`] for the unsigned integers, whose bits are the value.
macro_rules! unsigned_wire_value {
    ($type:ty) => {
        impl WireValue for $type {
            const BITS: u32 = <$type>::BITS;
            fn to_bits(self) -> u64 {
                u64::from(self)
            }
            fn from_bits(bits: u64) -> $type {
                let mask = u64::MAX >> (u64::BITS - <$type>::BITS);
                <$type>::try_from(bits & mask).unwrap_or(<$type>::MAX)
            }
        }
    };
}

unsigned_wire_value!(u8);
unsigned_wire_value!(u16);
unsigned_wire_value!(u32);

impl WireValue for u64 {
    const BITS: u32 = 64;
    fn to_bits(self) -> u64 {
        self
    }
    fn from_bits(bits: u64) -> u64 {
        bits
    }
}

impl WireValue for i32 {
    const BITS: u32 = 32;
    fn to_bits(self) -> u64 {
        u64::from(u32::from_ne_bytes(self.to_ne_bytes()))
    }
    fn from_bits(bits: u64) -> i32 {
        let low = <u32 as WireValue>::from_bits(bits);
        i32::from_ne_bytes(low.to_ne_bytes())
    }
}

impl WireValue for i64 {
    const BITS: u32 = 64;
    fn to_bits(self) -> u64 {
        u64::from_ne_bytes(self.to_ne_bytes())
    }
    fn from_bits(bits: u64) -> i64 {
        i64::from_ne_bytes(bits.to_ne_bytes())
    }
}

impl WireValue for f64 {
    const BITS: u32 = 64;
    fn to_bits(self) -> u64 {
        f64::to_bits(self)
    }
    fn from_bits(bits: u64) -> f64 {
        f64::from_bits(bits)
    }
}

/// A field of a data section: its offset, counted in units of its own width (bits for a
/// `Bool`), and its default.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DataField<Value: WireValue> {
    offset_in_units: u32,
    default: Value,
}

impl<Value: WireValue> DataField<Value> {
    /// The field at `offset_in_units` (in units of its width) whose default is `default`.
    #[must_use]
    pub const fn new(offset_in_units: u32, default: Value) -> DataField<Value> {
        DataField {
            offset_in_units,
            default,
        }
    }

    /// Its first bit in the data section.
    #[must_use]
    pub fn bit_offset(self) -> u64 {
        u64::from(self.offset_in_units) * u64::from(Value::BITS)
    }

    /// Its default.
    #[must_use]
    pub fn default_value(self) -> Value {
        self.default
    }
}

/// A field of a pointer section: its index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointerField {
    index: u16,
}

impl PointerField {
    /// The pointer at `index`.
    #[must_use]
    pub const fn new(index: u16) -> PointerField {
        PointerField { index }
    }

    /// Its index in the pointer section.
    #[must_use]
    pub const fn index(self) -> u16 {
        self.index
    }
}

/// What a pointer points to, as its two low bits say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PointerKind {
    /// A struct.
    Struct,
    /// A list.
    List,
    /// A far pointer, to a landing pad in another segment.
    Far,
    /// A capability (the "other" kind, its reserved bits zero).
    Capability,
}

/// How the elements of a list are stored, as the list pointer's three size bits say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElementSize {
    /// No data (`Void`).
    Empty,
    /// One bit (`Bool`).
    Bit,
    /// One byte.
    Byte,
    /// Two bytes.
    TwoBytes,
    /// Four bytes.
    FourBytes,
    /// Eight bytes, not a pointer.
    EightBytes,
    /// One pointer.
    Pointer,
    /// Structs, after a tag word.
    InlineComposite,
}

/// Why a message could not be read or written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireError {
    /// The bytes end before the message: `needed_bytes` were announced.
    Truncated {
        /// Bytes the message announced.
        needed_bytes: u64,
        /// Bytes there were.
        available_bytes: u64,
    },
    /// More segments than the reference reads ("Message has too many segments.").
    TooManySegments {
        /// The count announced.
        segment_count: u64,
    },
    /// More words than the traversal limit ("Message is too large.").
    MessageTooLarge {
        /// The words announced.
        words: u64,
        /// The limit.
        limit_words: u64,
    },
    /// A pointer names a segment the message does not have.
    UnknownSegment {
        /// The segment named.
        segment: u32,
    },
    /// A pointer's target lies outside its segment.
    OutOfBounds {
        /// The segment.
        segment: u32,
    },
    /// More words were read than the traversal limit allows: a message whose pointers
    /// share their targets cannot amplify the reader's work beyond the limit.
    TraversalLimitExceeded,
    /// Structs and lists nest deeper than the limit.
    NestingLimitExceeded,
    /// A pointer of another kind than the field's.
    UnexpectedPointer {
        /// The kind the field needs.
        expected: PointerKind,
        /// The kind found.
        found: PointerKind,
    },
    /// The "other" kind with reserved bits set: not a capability.
    UnknownOtherPointer,
    /// A list whose elements are not of the size the field needs.
    UnexpectedElementSize {
        /// The size the field needs.
        expected: ElementSize,
        /// The size found.
        found: ElementSize,
    },
    /// A far pointer to another far pointer, or a double landing pad that is not a far
    /// pointer then a tag.
    InvalidFarPointer,
    /// A struct list whose tag is not a struct tag, or whose elements overflow its words; or,
    /// in an RPC message, elements that take no byte: a few words would announce millions.
    InvalidCompositeList,
    /// A `Text` without its terminating zero byte.
    TextNotTerminated,
    /// A `Text` that is not UTF-8.
    TextNotUtf8,
    /// A field written outside the struct built: a schema mistake of the writer.
    FieldOutsideStruct {
        /// The pointer or data offset written.
        offset: u64,
    },
    /// A message that no reader would take, above 64 MiB ([`DEFAULT_TRAVERSAL_LIMIT_WORDS`]): it is not
    /// sent, and the connection goes on. Send large contents piece by piece.
    MessageTooLargeToWrite,
    /// A capability given in a call on another connection than its own, where its number would name another object.
    CapabilityOfAnotherConnection,
    /// A capability promised in an answer, first asked for once that answer had been taken: the server has forgotten it.
    CapabilityOfForgottenAnswer,
}

impl fmt::Display for WireError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WireError::Truncated {
                needed_bytes,
                available_bytes,
            } => write!(
                formatter,
                "message truncated: {needed_bytes} bytes announced, {available_bytes} available"
            ),
            WireError::TooManySegments { segment_count } => {
                write!(
                    formatter,
                    "Message has too many segments ({segment_count})."
                )
            }
            WireError::MessageTooLarge { words, limit_words } => write!(
                formatter,
                "Message is too large ({words} words, limit {limit_words})."
            ),
            WireError::UnknownSegment { segment } => {
                write!(formatter, "pointer to unknown segment {segment}")
            }
            WireError::OutOfBounds { segment } => {
                write!(formatter, "pointer out of bounds of segment {segment}")
            }
            WireError::TraversalLimitExceeded => {
                formatter.write_str("Exceeded message traversal limit.  See capnp::ReaderOptions.")
            }
            WireError::NestingLimitExceeded => formatter.write_str(
                "Message is too deeply-nested or contains cycles.  See capnp::ReaderOptions.",
            ),
            WireError::UnexpectedPointer { expected, found } => write!(
                formatter,
                "expected a {expected:?} pointer, found a {found:?} pointer"
            ),
            WireError::UnknownOtherPointer => formatter.write_str("unknown pointer type"),
            WireError::UnexpectedElementSize { expected, found } => write!(
                formatter,
                "expected a list of {expected:?} elements, found {found:?} elements"
            ),
            WireError::InvalidFarPointer => formatter.write_str("invalid far pointer"),
            WireError::InvalidCompositeList => formatter.write_str("invalid struct list"),
            WireError::TextNotTerminated => formatter.write_str("Text without its NUL"),
            WireError::TextNotUtf8 => formatter.write_str("Text that is not UTF-8"),
            WireError::FieldOutsideStruct { offset } => {
                write!(formatter, "field {offset} written outside its struct")
            }
            WireError::MessageTooLargeToWrite => {
                formatter.write_str("message too large: a reader takes 64 MiB at most")
            }
            WireError::CapabilityOfForgottenAnswer => formatter.write_str(
                "the answer that promised this object was taken before: ask the object that it gave",
            ),
            WireError::CapabilityOfAnotherConnection => formatter
                .write_str("this object came on another connection: ask for it again on this one"),
        }
    }
}

impl std::error::Error for WireError {}

/// The limits a received message is read under: those of Cap'n Proto's own implementation, so
/// that nothing it accepts is refused (`capnproto/capnproto@373e61ec
/// c++/src/capnp/message.h:53` `traversalLimitInWords`, `:74` `nestingLimit`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadLimits {
    /// Words read at most, every struct and list counted each time it is read.
    pub traversal_limit_words: u64,
    /// Structs and lists nested at most.
    pub nesting_limit: u32,
}

/// `traversalLimitInWords` of `capnp::ReaderOptions`: 8 Mi words, 64 MiB.
pub const DEFAULT_TRAVERSAL_LIMIT_WORDS: u64 = 8 * 1024 * 1024;
/// `nestingLimit` of `capnp::ReaderOptions`.
pub const DEFAULT_NESTING_LIMIT: u32 = 64;

impl ReadLimits {
    /// The defaults of Cap'n Proto, which nodes keep.
    pub const REFERENCE: ReadLimits = ReadLimits {
        traversal_limit_words: DEFAULT_TRAVERSAL_LIMIT_WORDS,
        nesting_limit: DEFAULT_NESTING_LIMIT,
    };
}

#[cfg(test)]
mod tests;
