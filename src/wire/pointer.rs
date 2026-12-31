// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The one-word pointers of Cap'n Proto (`capnproto/capnproto@373e61ec doc/encoding.md`,
//! "Structs", "Lists", "Inter-Segment Pointers", "Capabilities"): the two low bits
//! give the kind, the rest is laid out per kind. All words are little-endian.

use super::{ElementSize, PointerKind, StructSize, WireError};

/// The two low bits of a pointer.
const KIND_MASK: u64 = 0b11;
/// Struct pointers' kind bits.
const STRUCT_KIND: u64 = 0;
/// List pointers' kind bits.
const LIST_KIND: u64 = 1;
/// Far pointers' kind bits.
const FAR_KIND: u64 = 2;
/// The "other" kind, a capability when its 30 reserved bits are zero.
const OTHER_KIND: u64 = 3;
/// Bits of the signed word offset of struct and list pointers (bits 2 to 31).
const OFFSET_BITS: u32 = 30;
/// Bits of a list's element count (bits 35 to 63).
const ELEMENT_COUNT_BITS: u32 = 29;
/// A list's element size code, three bits at bit 32.
const ELEMENT_SIZE_SHIFT: u32 = 32;
/// A list's element count, at bit 35.
const ELEMENT_COUNT_SHIFT: u32 = 35;
/// Three bits: the element size of a list.
const ELEMENT_SIZE_MASK: u64 = 0b111;
/// A struct's data words, 16 bits at bit 32.
const DATA_WORDS_SHIFT: u32 = 32;
/// A struct's pointer count, 16 bits at bit 48.
const POINTER_COUNT_SHIFT: u32 = 48;
/// A far pointer's "double landing pad" bit.
const DOUBLE_FAR_BIT: u64 = 1 << 2;
/// A far pointer's landing pad offset, 29 bits at bit 3.
const LANDING_PAD_SHIFT: u32 = 3;
/// A far pointer's segment, or a capability's index: the high 32 bits.
const HIGH_HALF_SHIFT: u32 = 32;
/// The reserved bits of an "other" pointer, which a capability keeps zero.
const OTHER_RESERVED_MASK: u64 = 0xFFFF_FFFC;

/// A decoded pointer word.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pointer {
    /// The null pointer: an absent value.
    Null,
    /// A struct `offset_words` after the pointer's end.
    Struct {
        /// Signed offset from the word after the pointer.
        offset_words: i32,
        /// The struct's sections.
        size: StructSize,
    },
    /// A list `offset_words` after the pointer's end.
    List {
        /// Signed offset from the word after the pointer.
        offset_words: i32,
        /// How its elements are stored.
        element_size: ElementSize,
        /// Its elements, or its words after the tag for an inline-composite list.
        element_count: u32,
    },
    /// A pointer to a landing pad in another segment.
    Far {
        /// Whether the landing pad is two words: a far pointer, then a tag.
        is_double: bool,
        /// The landing pad's word in its segment.
        landing_pad_word: u32,
        /// The landing pad's segment.
        segment: u32,
    },
    /// A capability: an index into the message's capability table.
    Capability {
        /// The index.
        index: u32,
    },
}

impl Pointer {
    /// The kind of a non-null pointer; `None` for the null pointer.
    #[must_use]
    pub fn kind(self) -> Option<PointerKind> {
        match self {
            Pointer::Null => None,
            Pointer::Struct { .. } => Some(PointerKind::Struct),
            Pointer::List { .. } => Some(PointerKind::List),
            Pointer::Far { .. } => Some(PointerKind::Far),
            Pointer::Capability { .. } => Some(PointerKind::Capability),
        }
    }
}

/// The low 32 bits of `word`.
#[inline]
fn low_half(word: u64) -> u32 {
    u32::try_from(word & u64::from(u32::MAX)).unwrap_or(u32::MAX)
}

/// The high 32 bits of `word`.
#[inline]
fn high_half(word: u64) -> u32 {
    u32::try_from(word >> HIGH_HALF_SHIFT).unwrap_or(u32::MAX)
}

/// The signed 30-bit offset of a struct or list pointer, sign kept by an arithmetic
/// shift of the low half.
#[inline]
fn signed_offset(word: u64) -> i32 {
    let low = i32::from_ne_bytes(low_half(word).to_ne_bytes());
    low >> (u32::BITS - OFFSET_BITS)
}

/// The element size of code `code` (three bits).
#[inline]
fn element_size_of(code: u64) -> ElementSize {
    match code & ELEMENT_SIZE_MASK {
        0 => ElementSize::Empty,
        1 => ElementSize::Bit,
        2 => ElementSize::Byte,
        3 => ElementSize::TwoBytes,
        4 => ElementSize::FourBytes,
        5 => ElementSize::EightBytes,
        6 => ElementSize::Pointer,
        _ => ElementSize::InlineComposite,
    }
}

/// The three-bit code of `element_size`.
#[inline]
fn element_size_code(element_size: ElementSize) -> u64 {
    match element_size {
        ElementSize::Empty => 0,
        ElementSize::Bit => 1,
        ElementSize::Byte => 2,
        ElementSize::TwoBytes => 3,
        ElementSize::FourBytes => 4,
        ElementSize::EightBytes => 5,
        ElementSize::Pointer => 6,
        ElementSize::InlineComposite => 7,
    }
}

/// The offset in words and the size of a list of bytes, read straight from its pointer; `None` for any other pointer.
///
/// [`decode_pointer`] says the same, through a value of several parts that the processor writes to memory and must wait
/// for: a third of the time of a walk over the transactions of a block, on x86-64.
#[inline]
pub(super) fn decode_byte_list(word: u64) -> Option<(i32, u32)> {
    let is_list = word & KIND_MASK == LIST_KIND;
    let size_code = (word >> ELEMENT_SIZE_SHIFT) & ELEMENT_SIZE_MASK;
    if !is_list || size_code != element_size_code(ElementSize::Byte) {
        return None;
    }
    let element_count = u32::try_from(word >> ELEMENT_COUNT_SHIFT).ok()?;
    Some((signed_offset(word), element_count))
}

/// The 16-bit field of `word` at `shift`.
#[inline]
fn sixteen_bits_at(word: u64, shift: u32) -> u16 {
    u16::try_from((word >> shift) & u64::from(u16::MAX)).unwrap_or(u16::MAX)
}

/// Reads one pointer word.
///
/// # Errors
///
/// [`WireError::UnknownOtherPointer`] for the "other" kind with its reserved bits set.
#[inline]
pub fn decode_pointer(word: u64) -> Result<Pointer, WireError> {
    if word == 0 {
        return Ok(Pointer::Null);
    }
    match word & KIND_MASK {
        STRUCT_KIND => Ok(Pointer::Struct {
            offset_words: signed_offset(word),
            size: StructSize::new(
                sixteen_bits_at(word, DATA_WORDS_SHIFT),
                sixteen_bits_at(word, POINTER_COUNT_SHIFT),
            ),
        }),
        LIST_KIND => {
            let count_mask = (1_u64 << ELEMENT_COUNT_BITS) - 1;
            let element_count = (word >> ELEMENT_COUNT_SHIFT) & count_mask;
            Ok(Pointer::List {
                offset_words: signed_offset(word),
                element_size: element_size_of(word >> ELEMENT_SIZE_SHIFT),
                element_count: u32::try_from(element_count).unwrap_or(u32::MAX),
            })
        }
        FAR_KIND => Ok(Pointer::Far {
            is_double: word & DOUBLE_FAR_BIT != 0,
            landing_pad_word: low_half(word) >> LANDING_PAD_SHIFT,
            segment: high_half(word),
        }),
        OTHER_KIND => {
            if word & OTHER_RESERVED_MASK != 0 {
                return Err(WireError::UnknownOtherPointer);
            }
            Ok(Pointer::Capability {
                index: high_half(word),
            })
        }
        _ => Err(WireError::UnknownOtherPointer),
    }
}

/// The low half of a struct or list pointer: its offset shifted above the kind bits.
fn offset_half(offset_words: i32, kind: u64) -> u64 {
    let shifted = offset_words.wrapping_shl(2);
    let bits = u32::from_ne_bytes(shifted.to_ne_bytes());
    u64::from(bits) | kind
}

/// The word of a struct pointer to a struct `offset_words` after the pointer's end.
#[must_use]
pub fn encode_struct_pointer(offset_words: i32, size: StructSize) -> u64 {
    let data_words = u64::from(size.data_words) << DATA_WORDS_SHIFT;
    let pointer_count = u64::from(size.pointer_count) << POINTER_COUNT_SHIFT;
    offset_half(offset_words, STRUCT_KIND) | data_words | pointer_count
}

/// The word of a list pointer to a list `offset_words` after the pointer's end.
#[must_use]
pub fn encode_list_pointer(
    offset_words: i32,
    element_size: ElementSize,
    element_count: u32,
) -> u64 {
    let size_bits = element_size_code(element_size) << ELEMENT_SIZE_SHIFT;
    let count_bits = u64::from(element_count) << ELEMENT_COUNT_SHIFT;
    offset_half(offset_words, LIST_KIND) | size_bits | count_bits
}

/// The word of a capability pointer to entry `index` of the capability table.
#[must_use]
pub fn encode_capability_pointer(index: u32) -> u64 {
    (u64::from(index) << HIGH_HALF_SHIFT) | OTHER_KIND
}

/// The tag word of an inline-composite list: `element_count` structs of `size`.
#[must_use]
pub fn encode_composite_tag(element_count: u32, size: StructSize) -> u64 {
    let count_as_offset = i32::try_from(element_count).unwrap_or(i32::MAX);
    encode_struct_pointer(count_as_offset, size)
}

/// The words a list of `element_count` elements of `element_size` takes, its tag
/// excluded; `None` for an inline-composite list, whose count is already in words.
#[inline]
#[must_use]
pub fn list_words(element_size: ElementSize, element_count: u32) -> Option<u64> {
    let count = u64::from(element_count);
    let bits_per_element: u64 = match element_size {
        ElementSize::Empty => 0,
        ElementSize::Bit => 1,
        ElementSize::Byte => 8,
        ElementSize::TwoBytes => 16,
        ElementSize::FourBytes => 32,
        ElementSize::EightBytes | ElementSize::Pointer => 64,
        ElementSize::InlineComposite => return None,
    };
    let total_bits = count * bits_per_element;
    Some(total_bits.div_ceil(u64::from(super::WORD_BITS)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passing_a_struct_pointer_reads_back_its_offset_and_sizes() {
        let word = encode_struct_pointer(-3, StructSize::new(2, 5));
        assert_eq!(
            decode_pointer(word),
            Ok(Pointer::Struct {
                offset_words: -3,
                size: StructSize::new(2, 5)
            })
        );
    }

    #[test]
    fn breaking_an_other_pointer_with_reserved_bits_is_not_a_capability() {
        assert_eq!(decode_pointer(0b111), Err(WireError::UnknownOtherPointer));
    }

    #[test]
    fn neutral_the_zero_word_is_the_null_pointer_whatever_the_kind_bits_would_say() {
        assert_eq!(decode_pointer(0), Ok(Pointer::Null));
        assert_eq!(Pointer::Null.kind(), None);
    }

    #[test]
    fn inverse_every_list_size_and_a_capability_round_trip() {
        let sizes = [
            ElementSize::Empty,
            ElementSize::Bit,
            ElementSize::Byte,
            ElementSize::TwoBytes,
            ElementSize::FourBytes,
            ElementSize::EightBytes,
            ElementSize::Pointer,
            ElementSize::InlineComposite,
        ];
        for element_size in sizes {
            let word = encode_list_pointer(7, element_size, (1 << 29) - 1);
            assert_eq!(
                decode_pointer(word),
                Ok(Pointer::List {
                    offset_words: 7,
                    element_size,
                    element_count: (1 << 29) - 1
                })
            );
        }
        assert_eq!(
            decode_pointer(encode_capability_pointer(41)),
            Ok(Pointer::Capability { index: 41 })
        );
    }

    /// Every kind of pointer, every element size, and the bits around them: the short way says what the long one says of a
    /// list of bytes, and nothing of the rest.
    #[test]
    fn neutral_a_list_of_bytes_is_read_the_same_both_ways() {
        let offsets = [0_i32, 1, -1, 5_000, (1 << 29) - 1, -(1 << 29)];
        let counts = [0_u32, 1, 8, 250, (1 << 29) - 1];
        for low_bits in 0..32_u64 {
            for offset in offsets {
                for count in counts {
                    let list = encode_list_pointer(offset, ElementSize::Empty, count);
                    let kind = low_bits & 0b11;
                    let size_code = low_bits >> 2;
                    let word = (list & !KIND_MASK) | kind | (size_code << ELEMENT_SIZE_SHIFT);
                    let expected = match decode_pointer(word) {
                        Ok(Pointer::List {
                            offset_words,
                            element_size: ElementSize::Byte,
                            element_count,
                        }) => Some((offset_words, element_count)),
                        _ => None,
                    };
                    assert_eq!(decode_byte_list(word), expected, "{word:#x}");
                }
            }
        }
    }

    #[test]
    fn derived_the_specification_s_example_far_pointer_and_word_counts() {
        // A double far pointer to word 5 of segment 2: kind 2, bit 2, offset at bit 3.
        let word = (2_u64 << 32) | (5 << 3) | (1 << 2) | 2;
        assert_eq!(
            decode_pointer(word),
            Ok(Pointer::Far {
                is_double: true,
                landing_pad_word: 5,
                segment: 2
            })
        );
        assert_eq!(list_words(ElementSize::Bit, 65), Some(2));
        assert_eq!(list_words(ElementSize::Byte, 9), Some(2));
        assert_eq!(list_words(ElementSize::InlineComposite, 9), None);
    }
}
