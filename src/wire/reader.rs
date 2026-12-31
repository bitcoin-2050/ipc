// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Reading a received message: every pointer is bounds-checked inside its segment, far
//! pointers are followed through their landing pads, every struct and list read is
//! charged to the message's traversal budget, and nesting is bounded
//! (`capnproto/capnproto@373e61ec doc/encoding.md`, "Security Considerations").
//!
//! A field beyond the sections of the struct read takes its default, which is what lets
//! a newer writer and an older reader understand each other.
//!
//! A program reads the items of a list by the thousands, from another crate: the functions on the
//! way to one are `#[inline]`, without which each takes several calls.

use std::cell::Cell;

use super::frame::{OwnedMessage, Segment};
use super::pointer::{Pointer, decode_byte_list, decode_pointer, list_words};
use super::{
    DataField, ElementSize, PointerField, PointerKind, ReadLimits, StructSize, WORD_BITS,
    WORD_BYTES, WireError, WireValue,
};

/// A received message, read under its limits.
#[derive(Debug)]
pub struct MessageReader<'message> {
    message: &'message OwnedMessage,
    remaining_words: Cell<u64>,
    nesting_limit: u32,
}

/// Where a pointer's target lies once far pointers are followed: its segment, the word its
/// content starts at, and the pointer (or landing pad tag) that describes it.
#[derive(Debug, Clone, Copy)]
struct Target {
    segment: u32,
    content_word: usize,
    pointer: Pointer,
}

impl<'message> MessageReader<'message> {
    /// Reads `message` under `limits`.
    #[must_use]
    pub fn new(message: &'message OwnedMessage, limits: &ReadLimits) -> MessageReader<'message> {
        MessageReader {
            message,
            remaining_words: Cell::new(limits.traversal_limit_words),
            nesting_limit: limits.nesting_limit,
        }
    }

    /// The root pointer: the first word of the first segment.
    ///
    /// # Errors
    ///
    /// [`WireError::OutOfBounds`] for an empty first segment.
    pub fn root(&self) -> Result<PointerReader<'_>, WireError> {
        let first = self
            .message
            .segment(0)
            .ok_or(WireError::UnknownSegment { segment: 0 })?;
        if first.word_count == 0 {
            return Err(WireError::OutOfBounds { segment: 0 });
        }
        Ok(PointerReader {
            reader: self,
            location: Some((0, first.first_word)),
            nesting_left: self.nesting_limit,
        })
    }

    /// The root struct.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the root is not a readable struct.
    pub fn root_struct(&self) -> Result<StructReader<'_>, WireError> {
        self.root()?.struct_value()
    }

    /// What may still be read.
    #[cfg(test)]
    pub(super) fn remaining_words(&self) -> u64 {
        self.remaining_words.get()
    }

    #[inline]
    fn segment(&self, segment: u32) -> Result<Segment, WireError> {
        self.message
            .segment(segment)
            .ok_or(WireError::UnknownSegment { segment })
    }

    /// Charges `words` read to the budget.
    #[inline]
    fn charge(&self, words: u64) -> Result<(), WireError> {
        let remaining = self.remaining_words.get();
        let left = remaining
            .checked_sub(words)
            .ok_or(WireError::TraversalLimitExceeded)?;
        self.remaining_words.set(left);
        Ok(())
    }

    #[inline]
    fn word(&self, word: usize) -> Result<u64, WireError> {
        self.message
            .word(word)
            .ok_or(WireError::OutOfBounds { segment: 0 })
    }

    /// Checks that `words` words from `first_word` lie in `segment`.
    #[inline]
    fn check_in_segment(
        &self,
        segment: u32,
        first_word: usize,
        words: u64,
    ) -> Result<(), WireError> {
        let bounds = self.segment(segment)?;
        let out_of_bounds = WireError::OutOfBounds { segment };
        let segment_end = bounds
            .first_word
            .checked_add(bounds.word_count)
            .ok_or(out_of_bounds)?;
        let words = usize::try_from(words).map_err(|_overflow| out_of_bounds)?;
        let end = first_word.checked_add(words).ok_or(out_of_bounds)?;
        if first_word < bounds.first_word || end > segment_end {
            return Err(out_of_bounds);
        }
        Ok(())
    }

    /// The word `offset_words` after `pointer_word + 1`, checked inside `segment`.
    #[inline]
    fn offset_target(
        &self,
        segment: u32,
        pointer_word: usize,
        offset_words: i32,
    ) -> Result<usize, WireError> {
        let out_of_bounds = WireError::OutOfBounds { segment };
        let after_pointer = pointer_word.checked_add(1).ok_or(out_of_bounds)?;
        let offset = isize::try_from(offset_words).map_err(|_overflow| out_of_bounds)?;
        let target = after_pointer
            .checked_add_signed(offset)
            .ok_or(out_of_bounds)?;
        self.check_in_segment(segment, target, 0)?;
        Ok(target)
    }

    /// The landing pad's first word, as an index over all segments.
    fn landing_pad(
        &self,
        segment: u32,
        landing_pad_word: u32,
        pad_words: u64,
    ) -> Result<usize, WireError> {
        let bounds = self.segment(segment)?;
        let offset = usize::try_from(landing_pad_word)
            .map_err(|_overflow| WireError::OutOfBounds { segment })?;
        let pad = bounds
            .first_word
            .checked_add(offset)
            .ok_or(WireError::OutOfBounds { segment })?;
        self.check_in_segment(segment, pad, pad_words)?;
        Ok(pad)
    }

    /// Follows the pointer at `pointer_word` of `segment` to its target; `None` for null.
    #[inline]
    fn resolve(&self, segment: u32, pointer_word: usize) -> Result<Option<Target>, WireError> {
        let pointer = decode_pointer(self.word(pointer_word)?)?;
        match pointer {
            Pointer::Null => Ok(None),
            Pointer::Struct { offset_words, .. } | Pointer::List { offset_words, .. } => {
                let content_word = self.offset_target(segment, pointer_word, offset_words)?;
                Ok(Some(Target {
                    segment,
                    content_word,
                    pointer,
                }))
            }
            Pointer::Capability { .. } => Ok(Some(Target {
                segment,
                content_word: pointer_word,
                pointer,
            })),
            Pointer::Far {
                is_double: false,
                landing_pad_word,
                segment: pad_segment,
            } => self.resolve_single_far(pad_segment, landing_pad_word),
            Pointer::Far {
                is_double: true,
                landing_pad_word,
                segment: pad_segment,
            } => self.resolve_double_far(pad_segment, landing_pad_word),
        }
    }

    /// A one-word landing pad: a pointer whose offset counts from the pad.
    fn resolve_single_far(
        &self,
        segment: u32,
        landing_pad_word: u32,
    ) -> Result<Option<Target>, WireError> {
        let pad = self.landing_pad(segment, landing_pad_word, 1)?;
        let pointer = decode_pointer(self.word(pad)?)?;
        match pointer {
            Pointer::Struct { offset_words, .. } | Pointer::List { offset_words, .. } => {
                let content_word = self.offset_target(segment, pad, offset_words)?;
                Ok(Some(Target {
                    segment,
                    content_word,
                    pointer,
                }))
            }
            Pointer::Capability { .. } => Ok(Some(Target {
                segment,
                content_word: pad,
                pointer,
            })),
            Pointer::Null | Pointer::Far { .. } => Err(WireError::InvalidFarPointer),
        }
    }

    /// A two-word landing pad: a far pointer to the content's start, then the tag that
    /// describes the content.
    fn resolve_double_far(
        &self,
        segment: u32,
        landing_pad_word: u32,
    ) -> Result<Option<Target>, WireError> {
        let pad = self.landing_pad(segment, landing_pad_word, 2)?;
        let Pointer::Far {
            is_double: false,
            landing_pad_word: content_offset,
            segment: content_segment,
        } = decode_pointer(self.word(pad)?)?
        else {
            return Err(WireError::InvalidFarPointer);
        };
        let tag_word = pad.checked_add(1).ok_or(WireError::InvalidFarPointer)?;
        let tag = decode_pointer(self.word(tag_word)?)?;
        match tag {
            Pointer::Struct { .. } | Pointer::List { .. } => {
                let content_word = self.landing_pad(content_segment, content_offset, 0)?;
                Ok(Some(Target {
                    segment: content_segment,
                    content_word,
                    pointer: tag,
                }))
            }
            Pointer::Null | Pointer::Far { .. } | Pointer::Capability { .. } => {
                Err(WireError::InvalidFarPointer)
            }
        }
    }
}

/// A struct of a message.
#[derive(Debug, Clone, Copy)]
pub struct StructReader<'reader> {
    reader: &'reader MessageReader<'reader>,
    segment: u32,
    data_word: usize,
    size: StructSize,
    nesting_left: u32,
}

impl<'reader> StructReader<'reader> {
    /// Its sections' sizes.
    #[must_use]
    pub fn size(&self) -> StructSize {
        self.size
    }

    /// The value of `field`: its bits exclusive-ored with its default, or the default
    /// when the field lies beyond the data section.
    #[must_use]
    pub fn get<Value: WireValue>(&self, field: DataField<Value>) -> Value {
        let default = field.default_value();
        let bit_offset = field.bit_offset();
        let data_bits = u64::from(self.size.data_words) * u64::from(WORD_BITS);
        let field_end = bit_offset.saturating_add(u64::from(Value::BITS));
        if field_end > data_bits {
            return default;
        }
        let Some(stored) = self.read_bits(bit_offset, Value::BITS) else {
            return default;
        };
        Value::from_bits(stored ^ default.to_bits())
    }

    /// The `width` bits at `bit_offset` of the data section, `width` dividing 64 and the
    /// field aligned on its width.
    fn read_bits(&self, bit_offset: u64, width: u32) -> Option<u64> {
        let word_index = usize::try_from(bit_offset / u64::from(WORD_BITS)).ok()?;
        let shift = u32::try_from(bit_offset % u64::from(WORD_BITS)).ok()?;
        let word = self
            .reader
            .word(self.data_word.checked_add(word_index)?)
            .ok()?;
        let mask = if width >= WORD_BITS {
            u64::MAX
        } else {
            (1_u64 << width) - 1
        };
        Some((word >> shift) & mask)
    }

    /// The pointer of `field`; a null pointer when the field lies beyond the pointer
    /// section.
    #[must_use]
    pub fn pointer(&self, field: PointerField) -> PointerReader<'reader> {
        let index = field.index();
        if index >= self.size.pointer_count {
            return PointerReader {
                reader: self.reader,
                location: None,
                nesting_left: self.nesting_left,
            };
        }
        let pointer_word = self
            .data_word
            .checked_add(usize::from(self.size.data_words))
            .and_then(|section| section.checked_add(usize::from(index)));
        PointerReader {
            reader: self.reader,
            location: pointer_word.map(|word| (self.segment, word)),
            nesting_left: self.nesting_left,
        }
    }
}

/// A pointer of a message, not yet followed.
#[derive(Debug, Clone, Copy)]
pub struct PointerReader<'reader> {
    reader: &'reader MessageReader<'reader>,
    /// Its segment and word; `None` for a field beyond its struct, which reads as null.
    location: Option<(u32, usize)>,
    nesting_left: u32,
}

/// The bits of a list once checked: where its elements start and how they are stored.
#[derive(Debug, Clone, Copy)]
struct CheckedList {
    segment: u32,
    first_word: usize,
    element_size: ElementSize,
    element_count: u32,
    /// For an inline-composite list, each element's size.
    element_struct: StructSize,
}

impl<'reader> PointerReader<'reader> {
    #[inline]
    fn target(&self) -> Result<Option<Target>, WireError> {
        let Some((segment, word)) = self.location else {
            return Ok(None);
        };
        self.reader.resolve(segment, word)
    }

    #[inline]
    fn nested(&self) -> Result<u32, WireError> {
        self.nesting_left
            .checked_sub(1)
            .ok_or(WireError::NestingLimitExceeded)
    }

    /// Whether the pointer is null (or beyond its struct).
    ///
    /// # Errors
    ///
    /// [`WireError`] when the pointer cannot be followed.
    pub fn is_null(&self) -> Result<bool, WireError> {
        Ok(self.target()?.is_none())
    }

    /// The kind of what the pointer designates, `None` for null.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the pointer cannot be followed.
    pub fn kind(&self) -> Result<Option<PointerKind>, WireError> {
        Ok(self.target()?.and_then(|target| target.pointer.kind()))
    }

    /// The struct pointed to; a null pointer reads as a struct of no section, whose every
    /// field takes its default.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the pointer is not a struct or lies outside its segment.
    pub fn struct_value(&self) -> Result<StructReader<'reader>, WireError> {
        let nesting_left = self.nested()?;
        let Some(target) = self.target()? else {
            return Ok(StructReader {
                reader: self.reader,
                segment: 0,
                data_word: 0,
                size: StructSize::new(0, 0),
                nesting_left,
            });
        };
        let Pointer::Struct { size, .. } = target.pointer else {
            return Err(unexpected(PointerKind::Struct, target.pointer));
        };
        let words = u64::try_from(size.total_words()).unwrap_or(u64::MAX);
        self.reader
            .check_in_segment(target.segment, target.content_word, words)?;
        self.reader.charge(words)?;
        Ok(StructReader {
            reader: self.reader,
            segment: target.segment,
            data_word: target.content_word,
            size,
            nesting_left,
        })
    }

    /// The struct pointed to, or `None` for a null pointer.
    ///
    /// # Errors
    ///
    /// As [`PointerReader::struct_value`].
    pub fn optional_struct(&self) -> Result<Option<StructReader<'reader>>, WireError> {
        if self.is_null()? {
            return Ok(None);
        }
        self.struct_value().map(Some)
    }

    /// The capability table index of a capability pointer, `None` for null.
    ///
    /// # Errors
    ///
    /// [`WireError::UnexpectedPointer`] for another kind.
    pub fn capability_index(&self) -> Result<Option<u32>, WireError> {
        let Some(target) = self.target()? else {
            return Ok(None);
        };
        match target.pointer {
            Pointer::Capability { index } => Ok(Some(index)),
            Pointer::Null | Pointer::Struct { .. } | Pointer::List { .. } | Pointer::Far { .. } => {
                Err(unexpected(PointerKind::Capability, target.pointer))
            }
        }
    }

    /// The list pointed to, its bounds checked and its words charged.
    #[inline]
    fn checked_list(&self) -> Result<Option<CheckedList>, WireError> {
        let Some(target) = self.target()? else {
            return Ok(None);
        };
        let Pointer::List {
            element_size,
            element_count,
            ..
        } = target.pointer
        else {
            return Err(unexpected(PointerKind::List, target.pointer));
        };
        if element_size == ElementSize::InlineComposite {
            return self.checked_composite(target, element_count).map(Some);
        }
        let words = list_words(element_size, element_count).unwrap_or(0);
        self.reader
            .check_in_segment(target.segment, target.content_word, words)?;
        let charged = if element_size == ElementSize::Empty {
            u64::from(element_count)
        } else {
            words
        };
        self.reader.charge(charged)?;
        Ok(Some(CheckedList {
            segment: target.segment,
            first_word: target.content_word,
            element_size,
            element_count,
            element_struct: StructSize::new(0, 0),
        }))
    }

    /// An inline-composite list: its tag word, then `word_count` words of elements.
    fn checked_composite(&self, target: Target, word_count: u32) -> Result<CheckedList, WireError> {
        let words_with_tag = u64::from(word_count) + 1;
        self.reader
            .check_in_segment(target.segment, target.content_word, words_with_tag)?;
        let tag = decode_pointer(self.reader.word(target.content_word)?)?;
        let (element_count, size) = match tag {
            Pointer::Struct { offset_words, size } => (offset_words, size),
            // No element, of no section: that tag is the zero word.
            Pointer::Null => (0, StructSize::new(0, 0)),
            Pointer::List { .. } | Pointer::Far { .. } | Pointer::Capability { .. } => {
                return Err(WireError::InvalidCompositeList);
            }
        };
        let element_count =
            u32::try_from(element_count).map_err(|_negative| WireError::InvalidCompositeList)?;
        let element_words = u64::try_from(size.total_words()).unwrap_or(u64::MAX);
        let needed_words = u64::from(element_count).saturating_mul(element_words);
        if needed_words > u64::from(word_count) {
            return Err(WireError::InvalidCompositeList);
        }
        let charged = if element_words == 0 {
            u64::from(element_count)
        } else {
            words_with_tag
        };
        self.reader.charge(charged)?;
        Ok(CheckedList {
            segment: target.segment,
            first_word: target.content_word + 1,
            element_size: ElementSize::InlineComposite,
            element_count,
            element_struct: size,
        })
    }

    #[inline]
    fn list_of(&self, expected: ElementSize) -> Result<Option<CheckedList>, WireError> {
        self.nested()?;
        let Some(list) = self.checked_list()? else {
            return Ok(None);
        };
        if list.element_size != expected {
            return Err(WireError::UnexpectedElementSize {
                expected,
                found: list.element_size,
            });
        }
        Ok(Some(list))
    }

    /// The bytes of a list of bytes that lies in the segment of its pointer, as nearly all do. `None` for all the rest,
    /// what is refused included: [`PointerReader::any_bytes`] then says what it is. Nothing is charged for a `None`.
    #[inline]
    pub(super) fn near_bytes(&self) -> Option<&'reader [u8]> {
        self.nested().ok()?;
        let (segment, pointer_word) = self.location?;
        let reader = self.reader;
        let pointer = reader.message.word(pointer_word)?;
        let (offset_words, byte_count) = decode_byte_list(pointer)?;
        let first_word = reader
            .offset_target(segment, pointer_word, offset_words)
            .ok()?;
        let length = usize::try_from(byte_count).ok()?;
        let words = u64::try_from(length.div_ceil(WORD_BYTES)).ok()?;
        reader.check_in_segment(segment, first_word, words).ok()?;
        let bytes = reader.message.bytes_from(first_word, length)?;
        reader.charge(words).ok()?;
        Some(bytes)
    }

    /// The bytes of a `Data` field, `None` for null.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the pointer is not a list of bytes.
    #[inline]
    pub fn data(&self) -> Result<Option<&'reader [u8]>, WireError> {
        match self.near_bytes() {
            Some(bytes) => Ok(Some(bytes)),
            None => self.any_bytes(),
        }
    }

    /// The bytes of a list of bytes, wherever it lies.
    pub(super) fn any_bytes(&self) -> Result<Option<&'reader [u8]>, WireError> {
        let Some(list) = self.list_of(ElementSize::Byte)? else {
            return Ok(None);
        };
        let length =
            usize::try_from(list.element_count).map_err(|_overflow| WireError::OutOfBounds {
                segment: list.segment,
            })?;
        let bytes = self
            .reader
            .message
            .bytes_from(list.first_word, length)
            .ok_or(WireError::OutOfBounds {
                segment: list.segment,
            })?;
        Ok(Some(bytes))
    }

    /// The bytes of a `Data` field, empty for null, as nodes read an absent `Data`.
    ///
    /// # Errors
    ///
    /// As [`PointerReader::data`].
    #[inline]
    pub fn data_or_empty(&self) -> Result<&'reader [u8], WireError> {
        Ok(self.data()?.unwrap_or_default())
    }

    /// The bytes of a `Text` field without its terminating zero, `None` for null.
    ///
    /// # Errors
    ///
    /// [`WireError::TextNotTerminated`] without the zero byte, or as
    /// [`PointerReader::data`].
    pub fn text_bytes(&self) -> Result<Option<&'reader [u8]>, WireError> {
        let Some(bytes) = self.data()? else {
            return Ok(None);
        };
        let Some((last, text)) = bytes.split_last() else {
            return Err(WireError::TextNotTerminated);
        };
        if *last != 0 {
            return Err(WireError::TextNotTerminated);
        }
        Ok(Some(text))
    }

    /// A `Text` field as a string, empty for null.
    ///
    /// # Errors
    ///
    /// [`WireError::TextNotUtf8`], or as [`PointerReader::text_bytes`].
    pub fn text(&self) -> Result<&'reader str, WireError> {
        let bytes = self.text_bytes()?.unwrap_or_default();
        std::str::from_utf8(bytes).map_err(|_not_utf8| WireError::TextNotUtf8)
    }

    /// A list of 64-bit values (`List(Int64)`, `List(UInt64)`), empty for null.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the pointer is not a list of eight-byte elements.
    pub fn eight_byte_list<Value: WireValue>(&self) -> Result<Vec<Value>, WireError> {
        let Some(list) = self.list_of(ElementSize::EightBytes)? else {
            return Ok(Vec::new());
        };
        let mut values = Vec::with_capacity(usize::try_from(list.element_count).unwrap_or(0));
        for index in 0..list.element_count {
            let word_index = list
                .first_word
                .checked_add(usize::try_from(index).unwrap_or(usize::MAX))
                .ok_or(WireError::OutOfBounds {
                    segment: list.segment,
                })?;
            values.push(Value::from_bits(self.reader.word(word_index)?));
        }
        Ok(values)
    }

    /// A list of pointers (`List(Data)`, `List(Text)`), `None` for null.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the pointer is not a list of pointers.
    pub fn pointer_list(&self) -> Result<Option<PointerListReader<'reader>>, WireError> {
        let nesting_left = self.nested()?;
        let Some(list) = self.list_of(ElementSize::Pointer)? else {
            return Ok(None);
        };
        Ok(Some(PointerListReader {
            reader: self.reader,
            segment: list.segment,
            first_word: list.first_word,
            element_count: list.element_count,
            nesting_left,
        }))
    }

    /// A list of structs, `None` for null.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the pointer is not an inline-composite list.
    pub fn struct_list(&self) -> Result<Option<StructListReader<'reader>>, WireError> {
        let nesting_left = self.nested()?;
        let Some(list) = self.list_of(ElementSize::InlineComposite)? else {
            return Ok(None);
        };
        Ok(Some(StructListReader {
            reader: self.reader,
            segment: list.segment,
            first_word: list.first_word,
            element_count: list.element_count,
            element_size: list.element_struct,
            nesting_left,
        }))
    }

    /// What the pointer designates, for a copy: the target, its bounds checked and its
    /// words charged.
    pub(super) fn copy_source(&self) -> Result<CopySource<'reader>, WireError> {
        let Some(target) = self.target()? else {
            return Ok(CopySource::Null);
        };
        match target.pointer {
            Pointer::Null | Pointer::Far { .. } => Ok(CopySource::Null),
            Pointer::Struct { .. } => Ok(CopySource::Struct(self.struct_value()?)),
            Pointer::Capability { index } => Ok(CopySource::Capability(index)),
            Pointer::List { .. } => {
                let nesting_left = self.nested()?;
                let list = self
                    .checked_list()?
                    .ok_or(WireError::InvalidCompositeList)?;
                Ok(CopySource::List(RawList {
                    reader: self.reader,
                    list,
                    nesting_left,
                }))
            }
        }
    }
}

/// What a pointer designates, as a copy reads it.
#[derive(Debug, Clone, Copy)]
pub(super) enum CopySource<'reader> {
    Null,
    Struct(StructReader<'reader>),
    Capability(u32),
    List(RawList<'reader>),
}

/// A list of any element size, for a copy.
#[derive(Debug, Clone, Copy)]
pub(super) struct RawList<'reader> {
    reader: &'reader MessageReader<'reader>,
    list: CheckedList,
    nesting_left: u32,
}

impl<'reader> RawList<'reader> {
    /// How its elements are stored.
    pub(super) fn element_size(&self) -> ElementSize {
        self.list.element_size
    }

    /// Its elements.
    pub(super) fn element_count(&self) -> u32 {
        self.list.element_count
    }

    /// Each element's size, for a struct list.
    pub(super) fn element_struct(&self) -> StructSize {
        self.list.element_struct
    }

    /// The words of a list of data elements, copied as they are.
    pub(super) fn data_words(&self) -> Result<Vec<u64>, WireError> {
        let words = list_words(self.list.element_size, self.list.element_count).unwrap_or(0);
        let words = usize::try_from(words).unwrap_or(usize::MAX);
        let mut copied = Vec::with_capacity(words);
        for index in 0..words {
            let word_index = self.list.first_word.saturating_add(index);
            copied.push(self.reader.word(word_index)?);
        }
        Ok(copied)
    }

    /// Element `index` of a pointer list.
    pub(super) fn pointer_element(&self, index: u32) -> PointerReader<'reader> {
        let word = self
            .list
            .first_word
            .checked_add(usize::try_from(index).unwrap_or(usize::MAX));
        PointerReader {
            reader: self.reader,
            location: word.map(|word| (self.list.segment, word)),
            nesting_left: self.nesting_left,
        }
    }

    /// Element `index` of a struct list, if within it.
    pub(super) fn struct_element(&self, index: u32) -> Option<StructReader<'reader>> {
        let elements = StructListReader {
            reader: self.reader,
            segment: self.list.segment,
            first_word: self.list.first_word,
            element_count: self.list.element_count,
            element_size: self.list.element_struct,
            nesting_left: self.nesting_left,
        };
        elements.get(index)
    }
}

/// A list of pointers.
#[derive(Debug, Clone, Copy)]
pub struct PointerListReader<'reader> {
    reader: &'reader MessageReader<'reader>,
    segment: u32,
    first_word: usize,
    element_count: u32,
    nesting_left: u32,
}

impl<'reader> PointerListReader<'reader> {
    /// How many pointers it holds.
    #[inline]
    #[must_use]
    pub fn len(&self) -> u32 {
        self.element_count
    }

    /// Whether it holds none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.element_count == 0
    }

    /// Pointer `index`, if within the list.
    #[inline]
    #[must_use]
    pub fn get(&self, index: u32) -> Option<PointerReader<'reader>> {
        if index >= self.element_count {
            return None;
        }
        let word = self.first_word.checked_add(usize::try_from(index).ok()?)?;
        Some(PointerReader {
            reader: self.reader,
            location: Some((self.segment, word)),
            nesting_left: self.nesting_left,
        })
    }
}

/// A list of structs.
#[derive(Debug, Clone, Copy)]
pub struct StructListReader<'reader> {
    reader: &'reader MessageReader<'reader>,
    segment: u32,
    first_word: usize,
    element_count: u32,
    element_size: StructSize,
    nesting_left: u32,
}

impl<'reader> StructListReader<'reader> {
    /// How many structs it holds.
    #[inline]
    #[must_use]
    pub fn len(&self) -> u32 {
        self.element_count
    }

    /// Whether it holds none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.element_count == 0
    }

    /// The size of each struct, as the list's tag says it.
    pub(crate) fn element_size(&self) -> StructSize {
        self.element_size
    }

    /// Its structs, in order.
    pub(crate) fn iter(self) -> impl Iterator<Item = StructReader<'reader>> {
        (0..self.element_count).map_while(move |index| self.get(index))
    }

    /// Struct `index`, if within the list.
    #[must_use]
    pub fn get(&self, index: u32) -> Option<StructReader<'reader>> {
        if index >= self.element_count {
            return None;
        }
        let offset = usize::try_from(index)
            .ok()?
            .checked_mul(self.element_size.total_words())?;
        Some(StructReader {
            reader: self.reader,
            segment: self.segment,
            data_word: self.first_word.checked_add(offset)?,
            size: self.element_size,
            nesting_left: self.nesting_left,
        })
    }
}

/// The error for a pointer of another kind than `expected`.
fn unexpected(expected: PointerKind, found: Pointer) -> WireError {
    let found = found.kind().unwrap_or(expected);
    WireError::UnexpectedPointer { expected, found }
}
