// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Writing a message in one segment: words are added at the end only, so every pointer
//! points forward and no far pointer is ever needed (`capnproto/capnproto@373e61ec
//! doc/encoding.md`). The reference reads a one-segment message like any other.
//!
//! A value is written exclusive-ored with its field's default, as the reader expects.

use std::ops::Range;

use super::pointer::{
    encode_capability_pointer, encode_composite_tag, encode_list_pointer, encode_struct_pointer,
};
use super::reader::{CopySource, PointerReader, RawList, StructReader};
use super::{
    DEFAULT_TRAVERSAL_LIMIT_WORDS, DataField, ElementSize, PointerField, StructSize, WORD_BITS,
    WORD_BYTES, WireError, WireValue,
};

/// The offset of a struct of no section: -1, so that its pointer is not the null word.
const EMPTY_STRUCT_OFFSET: i32 = -1;

/// A struct being written: where its data section starts, and its sizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StructSlot {
    data_word: usize,
    size: StructSize,
}

impl StructSlot {
    /// Its sections' sizes.
    #[must_use]
    pub fn size(&self) -> StructSize {
        self.size
    }
}

/// A list of structs being written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StructListSlot {
    first_word: usize,
    element_count: u32,
    element_size: StructSize,
}

impl StructListSlot {
    /// Element `index`, if within the list.
    #[must_use]
    pub fn element(&self, index: u32) -> Option<StructSlot> {
        if index >= self.element_count {
            return None;
        }
        let offset = usize::try_from(index)
            .ok()?
            .checked_mul(self.element_size.total_words())?;
        Some(StructSlot {
            data_word: self.first_word.checked_add(offset)?,
            size: self.element_size,
        })
    }
}

/// The segment table of a one-segment message: the segment count minus one, then the size of
/// the segment, four bytes each.
const TABLE_BYTES: usize = WORD_BYTES;
/// Room kept after a list of bytes: its padding, the other fields, the table of the capabilities.
const ROOM_AFTER_A_LIST_BYTES: usize = 512;
/// Where the size of the segment stands in the table.
const SEGMENT_SIZE_RANGE: Range<usize> = 4..TABLE_BYTES;

/// What a list of bytes holds after the bytes given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndOfBytes {
    /// Nothing: a `Data`.
    Bare,
    /// The zero byte that ends a `Text`.
    ZeroByte,
}

impl EndOfBytes {
    const fn zero_bytes(self) -> usize {
        match self {
            EndOfBytes::Bare => 0,
            EndOfBytes::ZeroByte => 1,
        }
    }
}

/// A message being written, in one segment whose first word is the root pointer.
///
/// The bytes are those of the stream from the start: the table first, its size written last,
/// then the words. Data is copied once, and the whole message never again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageBuilder {
    frame: Vec<u8>,
}

impl Default for MessageBuilder {
    fn default() -> MessageBuilder {
        MessageBuilder::new()
    }
}

/// The word offset from the end of the pointer at `pointer_word` to `target_word`.
fn forward_offset(pointer_word: usize, target_word: usize) -> Result<i32, WireError> {
    let after_pointer = pointer_word.saturating_add(1);
    let distance = target_word
        .checked_sub(after_pointer)
        .ok_or(WireError::MessageTooLargeToWrite)?;
    i32::try_from(distance).map_err(|_too_far| WireError::MessageTooLargeToWrite)
}

impl MessageBuilder {
    /// An empty message: its root pointer only, null.
    #[must_use]
    pub fn new() -> MessageBuilder {
        MessageBuilder {
            frame: vec![0; TABLE_BYTES + WORD_BYTES],
        }
    }

    /// How many words are written.
    fn word_count(&self) -> usize {
        self.frame.len() / WORD_BYTES - 1
    }

    /// The word where `words` more words will start, when a reader takes a message that long.
    fn next_words(&self, words: usize) -> Result<usize, WireError> {
        let first = self.word_count();
        let end = first
            .checked_add(words)
            .and_then(|end| u64::try_from(end).ok());
        if end.is_none_or(|end| end > DEFAULT_TRAVERSAL_LIMIT_WORDS) {
            return Err(WireError::MessageTooLargeToWrite);
        }
        Ok(first)
    }

    /// Whether a struct list of `element_count` elements still has its place in a message that a reader takes.
    ///
    /// # Errors
    ///
    /// [`WireError::MessageTooLargeToWrite`].
    pub(crate) fn check_room_for_list(
        &self,
        element_count: usize,
        size: StructSize,
    ) -> Result<(), WireError> {
        let words = element_count.saturating_mul(size.total_words());
        // Before its elements, a list of structs has a word that says how many there are.
        self.next_words(words.saturating_add(1)).map(|_first| ())
    }

    /// Words added at the end, zeroed; the first one's index.
    fn allocate(&mut self, words: usize) -> Result<usize, WireError> {
        let first = self.next_words(words)?;
        self.frame.resize(self.frame.len() + words * WORD_BYTES, 0);
        Ok(first)
    }

    /// Where `word` stands in the frame.
    const fn word_range(word: usize) -> Range<usize> {
        let start = TABLE_BYTES + word * WORD_BYTES;
        start..start + WORD_BYTES
    }

    fn word(&self, word: usize) -> Option<u64> {
        let bytes = self.frame.get(MessageBuilder::word_range(word))?;
        bytes.first_chunk().copied().map(u64::from_le_bytes)
    }

    fn set_word(&mut self, word: usize, value: u64) -> Result<(), WireError> {
        let slot = self.frame.get_mut(MessageBuilder::word_range(word)).ok_or(
            WireError::FieldOutsideStruct {
                offset: u64::try_from(word).unwrap_or(u64::MAX),
            },
        )?;
        slot.copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    /// The word of pointer `field` of `slot`.
    fn pointer_word(slot: StructSlot, field: PointerField) -> Result<usize, WireError> {
        let index = field.index();
        if index >= slot.size.pointer_count {
            return Err(WireError::FieldOutsideStruct {
                offset: u64::from(index),
            });
        }
        let section = slot.data_word + usize::from(slot.size.data_words);
        Ok(section + usize::from(index))
    }

    /// Writes a new struct of `size` and points `pointer_word` at it.
    fn new_struct_at(
        &mut self,
        pointer_word: usize,
        size: StructSize,
    ) -> Result<StructSlot, WireError> {
        if size.total_words() == 0 {
            // A struct of no section at offset zero would be the all-zero word, the null
            // pointer: the specification writes it with offset -1, pointing at the
            // pointer itself (`doc/encoding.md`, "Structs").
            self.set_word(
                pointer_word,
                encode_struct_pointer(EMPTY_STRUCT_OFFSET, size),
            )?;
            return Ok(StructSlot {
                data_word: pointer_word,
                size,
            });
        }
        let data_word = self.allocate(size.total_words())?;
        let offset = forward_offset(pointer_word, data_word)?;
        self.set_word(pointer_word, encode_struct_pointer(offset, size))?;
        Ok(StructSlot { data_word, size })
    }

    /// The root struct, of `size`.
    ///
    /// # Errors
    ///
    /// [`WireError::MessageTooLargeToWrite`] beyond one segment's words.
    pub fn init_root(&mut self, size: StructSize) -> Result<StructSlot, WireError> {
        self.new_struct_at(0, size)
    }

    /// Writes `value` into `field` of `slot`, exclusive-ored with the field's default.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`] when the field lies beyond the data section.
    pub fn set<Value: WireValue>(
        &mut self,
        slot: StructSlot,
        field: DataField<Value>,
        value: Value,
    ) -> Result<(), WireError> {
        let bit_offset = field.bit_offset();
        let data_bits = u64::from(slot.size.data_words) * u64::from(WORD_BITS);
        let field_end = bit_offset.saturating_add(u64::from(Value::BITS));
        if field_end > data_bits {
            return Err(WireError::FieldOutsideStruct { offset: bit_offset });
        }
        let stored = value.to_bits() ^ field.default_value().to_bits();
        let word_index = usize::try_from(bit_offset / u64::from(WORD_BITS))
            .map_err(|_overflow| WireError::FieldOutsideStruct { offset: bit_offset })?;
        let shift = u32::try_from(bit_offset % u64::from(WORD_BITS)).unwrap_or(0);
        let mask = if Value::BITS >= WORD_BITS {
            u64::MAX
        } else {
            ((1_u64 << Value::BITS) - 1) << shift
        };
        let word = slot.data_word + word_index;
        let current = self.word(word).unwrap_or(0);
        let updated = (current & !mask) | ((stored << shift) & mask);
        self.set_word(word, updated)
    }

    /// A new struct of `size` in pointer `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`], [`WireError::MessageTooLargeToWrite`].
    pub fn init_struct(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        size: StructSize,
    ) -> Result<StructSlot, WireError> {
        let pointer_word = MessageBuilder::pointer_word(slot, field)?;
        self.new_struct_at(pointer_word, size)
    }

    /// Writes a list of `bytes`, then as many zero bytes as `end` counts in the list, padded to whole words, and points
    /// `pointer_word` at it.
    fn byte_list_at(
        &mut self,
        pointer_word: usize,
        bytes: &[u8],
        end: EndOfBytes,
    ) -> Result<(), WireError> {
        let list_bytes = bytes.len().saturating_add(end.zero_bytes());
        let element_count =
            u32::try_from(list_bytes).map_err(|_too_long| WireError::MessageTooLargeToWrite)?;
        let words = list_bytes.div_ceil(WORD_BYTES);
        let first_word = self.next_words(words)?;
        let list_room = words * WORD_BYTES;
        let padded_end = self.frame.len() + list_room;
        // With what is left to write, usually little: a frame that grew for the bytes alone would be copied again for it.
        self.frame
            .reserve(list_room.saturating_add(ROOM_AFTER_A_LIST_BYTES));
        self.frame.extend_from_slice(bytes);
        self.frame.resize(padded_end, 0);
        let offset = forward_offset(pointer_word, first_word)?;
        let pointer = encode_list_pointer(offset, ElementSize::Byte, element_count);
        self.set_word(pointer_word, pointer)
    }

    /// Writes `bytes` as the `Data` of pointer `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`], [`WireError::MessageTooLargeToWrite`].
    pub fn set_data(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        bytes: &[u8],
    ) -> Result<(), WireError> {
        let pointer_word = MessageBuilder::pointer_word(slot, field)?;
        self.byte_list_at(pointer_word, bytes, EndOfBytes::Bare)
    }

    /// Writes `text` as the `Text` of pointer `field` of `slot`, its zero byte added.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`], [`WireError::MessageTooLargeToWrite`].
    pub fn set_text(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        text: &str,
    ) -> Result<(), WireError> {
        let pointer_word = MessageBuilder::pointer_word(slot, field)?;
        self.byte_list_at(pointer_word, text.as_bytes(), EndOfBytes::ZeroByte)
    }

    /// Writes a capability pointer to entry `index` of the capability table.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`].
    pub fn set_capability(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        index: u32,
    ) -> Result<(), WireError> {
        let pointer_word = MessageBuilder::pointer_word(slot, field)?;
        self.set_word(pointer_word, encode_capability_pointer(index))
    }

    /// A new list of `element_count` structs of `size` in pointer `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`], [`WireError::MessageTooLargeToWrite`].
    pub fn init_struct_list(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        element_count: u32,
        size: StructSize,
    ) -> Result<StructListSlot, WireError> {
        let pointer_word = MessageBuilder::pointer_word(slot, field)?;
        self.struct_list_at(pointer_word, element_count, size)
    }

    fn struct_list_at(
        &mut self,
        pointer_word: usize,
        element_count: u32,
        size: StructSize,
    ) -> Result<StructListSlot, WireError> {
        let element_words = size.total_words();
        let words = usize::try_from(element_count)
            .ok()
            .and_then(|count| count.checked_mul(element_words))
            .ok_or(WireError::MessageTooLargeToWrite)?;
        let word_count =
            u32::try_from(words).map_err(|_too_long| WireError::MessageTooLargeToWrite)?;
        let tag_word = self.allocate(words + 1)?;
        self.set_word(tag_word, encode_composite_tag(element_count, size))?;
        let offset = forward_offset(pointer_word, tag_word)?;
        let pointer = encode_list_pointer(offset, ElementSize::InlineComposite, word_count);
        self.set_word(pointer_word, pointer)?;
        Ok(StructListSlot {
            first_word: tag_word + 1,
            element_count,
            element_size: size,
        })
    }

    /// Writes `items` as a `List(Data)` in pointer `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`], [`WireError::MessageTooLargeToWrite`].
    pub fn set_data_list<Item: AsRef<[u8]>>(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        items: &[Item],
    ) -> Result<(), WireError> {
        self.set_list_of_bytes(slot, field, items, EndOfBytes::Bare)
    }

    /// Writes `texts` as a `List(Text)` in pointer `field` of `slot`: each ends with a zero byte, as a text does.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`], [`WireError::MessageTooLargeToWrite`].
    pub fn set_text_list<Item: AsRef<str>>(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        texts: &[Item],
    ) -> Result<(), WireError> {
        let bytes_of_each: Vec<&[u8]> = texts.iter().map(|text| text.as_ref().as_bytes()).collect();
        self.set_list_of_bytes(slot, field, &bytes_of_each, EndOfBytes::ZeroByte)
    }

    /// Writes `items` as a list of lists of bytes, each ended by `end`.
    fn set_list_of_bytes<Item: AsRef<[u8]>>(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        items: &[Item],
        end: EndOfBytes,
    ) -> Result<(), WireError> {
        let pointer_word = MessageBuilder::pointer_word(slot, field)?;
        let element_count =
            u32::try_from(items.len()).map_err(|_too_long| WireError::MessageTooLargeToWrite)?;
        let first_word = self.allocate(items.len())?;
        let offset = forward_offset(pointer_word, first_word)?;
        let pointer = encode_list_pointer(offset, ElementSize::Pointer, element_count);
        self.set_word(pointer_word, pointer)?;
        self.reserve_for_items(items);
        for (index, item) in items.iter().enumerate() {
            self.byte_list_at(first_word + index, item.as_ref(), end)?;
        }
        Ok(())
    }

    /// Room for all of `items` at once, rather than a frame that grows, and is copied, several times. Items too large for
    /// a message get none: the first one that does not fit is refused.
    fn reserve_for_items<Item: AsRef<[u8]>>(&mut self, items: &[Item]) {
        let mut words: usize = 0;
        for item in items {
            words = words.saturating_add(item.as_ref().len().div_ceil(WORD_BYTES));
        }
        if self.next_words(words).is_ok() {
            let room = words * WORD_BYTES;
            self.frame
                .reserve(room.saturating_add(ROOM_AFTER_A_LIST_BYTES));
        }
    }

    /// Writes `values` as a list of eight-byte values (`List(Int64)`) in pointer `field`
    /// of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`], [`WireError::MessageTooLargeToWrite`].
    pub fn set_eight_byte_list<Value: WireValue>(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        values: &[Value],
    ) -> Result<(), WireError> {
        let pointer_word = MessageBuilder::pointer_word(slot, field)?;
        let element_count =
            u32::try_from(values.len()).map_err(|_too_long| WireError::MessageTooLargeToWrite)?;
        let first_word = self.allocate(values.len())?;
        for (index, value) in values.iter().enumerate() {
            self.set_word(first_word + index, value.to_bits())?;
        }
        let offset = forward_offset(pointer_word, first_word)?;
        let pointer = encode_list_pointer(offset, ElementSize::EightBytes, element_count);
        self.set_word(pointer_word, pointer)
    }

    /// Copies what `source` designates into pointer `field` of `slot`, deeply; every
    /// word read is charged to the source message's budget.
    ///
    /// # Errors
    ///
    /// [`WireError`] from reading the source or writing the copy.
    pub fn copy_pointer(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        source: &PointerReader<'_>,
    ) -> Result<(), WireError> {
        let pointer_word = MessageBuilder::pointer_word(slot, field)?;
        self.copy_into(pointer_word, source)
    }

    fn copy_into(
        &mut self,
        pointer_word: usize,
        source: &PointerReader<'_>,
    ) -> Result<(), WireError> {
        match source.copy_source()? {
            CopySource::Null => Ok(()),
            CopySource::Capability(index) => {
                self.set_word(pointer_word, encode_capability_pointer(index))
            }
            CopySource::Struct(reader) => {
                let target = self.new_struct_at(pointer_word, reader.size())?;
                self.copy_struct(target, &reader)
            }
            CopySource::List(list) => self.copy_list(pointer_word, &list),
        }
    }

    fn copy_struct(
        &mut self,
        target: StructSlot,
        source: &StructReader<'_>,
    ) -> Result<(), WireError> {
        let size = source.size();
        for word_index in 0..size.data_words {
            let field = DataField::<u64>::new(u32::from(word_index), 0);
            self.set(target, field, source.get(field))?;
        }
        for pointer_index in 0..size.pointer_count {
            let field = PointerField::new(pointer_index);
            let pointer_word = MessageBuilder::pointer_word(target, field)?;
            self.copy_into(pointer_word, &source.pointer(field))?;
        }
        Ok(())
    }

    fn copy_list(&mut self, pointer_word: usize, list: &RawList<'_>) -> Result<(), WireError> {
        match list.element_size() {
            ElementSize::InlineComposite => {
                let slot =
                    self.struct_list_at(pointer_word, list.element_count(), list.element_struct())?;
                for index in 0..list.element_count() {
                    let target = slot.element(index).ok_or(WireError::InvalidCompositeList)?;
                    let source = list
                        .struct_element(index)
                        .ok_or(WireError::InvalidCompositeList)?;
                    self.copy_struct(target, &source)?;
                }
                Ok(())
            }
            ElementSize::Pointer => {
                let count = list.element_count();
                let first_word = self.allocate(usize::try_from(count).unwrap_or(usize::MAX))?;
                let offset = forward_offset(pointer_word, first_word)?;
                self.set_word(
                    pointer_word,
                    encode_list_pointer(offset, ElementSize::Pointer, count),
                )?;
                for index in 0..count {
                    let element_word = first_word + usize::try_from(index).unwrap_or(usize::MAX);
                    self.copy_into(element_word, &list.pointer_element(index))?;
                }
                Ok(())
            }
            ElementSize::Empty
            | ElementSize::Bit
            | ElementSize::Byte
            | ElementSize::TwoBytes
            | ElementSize::FourBytes
            | ElementSize::EightBytes => {
                let words = list.data_words()?;
                let first_word = self.allocate(words.len())?;
                for (index, word) in words.iter().enumerate() {
                    self.set_word(first_word + index, *word)?;
                }
                let offset = forward_offset(pointer_word, first_word)?;
                let pointer =
                    encode_list_pointer(offset, list.element_size(), list.element_count());
                self.set_word(pointer_word, pointer)
            }
        }
    }

    /// The words written so far.
    #[must_use]
    pub fn words(&self) -> Vec<u64> {
        let word_bytes = self.frame.get(TABLE_BYTES..).unwrap_or_default();
        let (words, _none_left) = word_bytes.as_chunks();
        words.iter().copied().map(u64::from_le_bytes).collect()
    }

    /// The message's bytes on a stream: its segment table, then its one segment.
    ///
    /// # Errors
    ///
    /// [`WireError::MessageTooLargeToWrite`] beyond `u32::MAX` words.
    pub fn into_frame(mut self) -> Result<Vec<u8>, WireError> {
        let word_count = u32::try_from(self.word_count())
            .map_err(|_too_large| WireError::MessageTooLargeToWrite)?;
        self.frame
            .splice(SEGMENT_SIZE_RANGE, word_count.to_le_bytes());
        Ok(self.frame)
    }
}
