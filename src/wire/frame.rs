// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A message on a byte stream (`capnproto/capnproto@373e61ec doc/encoding.md`,
//! "Serialization Over a Stream"): the segment count minus one, each segment's size in
//! words, all as little-endian `u32`, padding to a whole word, then the segments.
//!
//! The sizes are checked before anything is allocated, with the reference's limits
//! (`c++/src/capnp/serialize.c++:196` and `:212`): at most 511 segments, and no more
//! words than the traversal limit.

use std::io::{self, Read};

use super::{ReadLimits, WORD_BYTES, WireError};

/// Bytes of one entry of the segment table.
const SEGMENT_SIZE_BYTES: usize = 4;
/// The most segments the reference reads: "The actual limit we are enforcing is 512,
/// but `firstWord[0]` contains segmentCount - 1, hence we compare to 511"
/// (`c++/src/capnp/serialize.c++:194-196`), so 511 segments at most.
pub const MAX_SEGMENTS: u32 = 511;

/// One segment of a message: its first word in the message's bytes, and its words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Segment {
    /// Its first word, counted from the first word of the first segment.
    pub(crate) first_word: usize,
    /// Its words.
    pub(crate) word_count: usize,
}

/// A received message: its segments' bytes, one after the other, and where each starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedMessage {
    bytes: Vec<u8>,
    segments: Vec<Segment>,
}

impl OwnedMessage {
    /// The message whose segments are `bytes`, cut as `segments` say; [`WireError::Truncated`] when they need more
    /// bytes than given.
    pub(crate) fn new(bytes: Vec<u8>, segments: Vec<Segment>) -> Result<OwnedMessage, WireError> {
        let mut needed_words: usize = 0;
        for segment in &segments {
            let end = segment.first_word.checked_add(segment.word_count);
            needed_words = needed_words.max(end.unwrap_or(usize::MAX));
        }
        let needed_bytes = needed_words.saturating_mul(WORD_BYTES);
        if needed_bytes > bytes.len() {
            return Err(WireError::Truncated {
                needed_bytes: u64::try_from(needed_bytes).unwrap_or(u64::MAX),
                available_bytes: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
            });
        }
        Ok(OwnedMessage { bytes, segments })
    }

    /// Its bytes, for whoever wipes them before they go.
    pub(crate) fn bytes_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }

    /// The segment numbered `segment`.
    #[inline]
    #[must_use]
    pub(crate) fn segment(&self, segment: u32) -> Option<Segment> {
        let index = usize::try_from(segment).ok()?;
        self.segments.get(index).copied()
    }

    /// How many segments it has.
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Its words, all segments together.
    #[must_use]
    pub fn total_words(&self) -> usize {
        self.bytes.len() / WORD_BYTES
    }

    /// The word at `word` (counted over all segments), if any.
    #[inline]
    #[must_use]
    pub fn word(&self, word: usize) -> Option<u64> {
        let start = word.checked_mul(WORD_BYTES)?;
        let end = start.checked_add(WORD_BYTES)?;
        let bytes = self.bytes.get(start..end)?;
        let array = <[u8; WORD_BYTES]>::try_from(bytes).ok()?;
        Some(u64::from_le_bytes(array))
    }

    /// The `length` bytes from word `word` on, if within the message.
    #[inline]
    #[must_use]
    pub fn bytes_from(&self, word: usize, length: usize) -> Option<&[u8]> {
        let start = word.checked_mul(WORD_BYTES)?;
        let end = start.checked_add(length)?;
        self.bytes.get(start..end)
    }
}

/// The sizes a segment table announces, checked against `limits`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SegmentTable {
    segments: Vec<Segment>,
    total_words: usize,
}

/// Bytes of the segment table of `segment_count` segments, padding included.
fn table_bytes(segment_count: usize) -> usize {
    let entries = segment_count.saturating_add(1);
    let unpadded = entries.saturating_mul(SEGMENT_SIZE_BYTES);
    unpadded.div_ceil(WORD_BYTES).saturating_mul(WORD_BYTES)
}

/// The little-endian `u32` at entry `index` of `table`.
fn table_entry(table: &[u8], index: usize) -> Option<u32> {
    let start = index.checked_mul(SEGMENT_SIZE_BYTES)?;
    let bytes = table.get(start..start.checked_add(SEGMENT_SIZE_BYTES)?)?;
    Some(u32::from_le_bytes(
        <[u8; SEGMENT_SIZE_BYTES]>::try_from(bytes).ok()?,
    ))
}

/// The segment count announced by the first entry of a table, checked.
fn segment_count_of(first_entry: u32) -> Result<usize, WireError> {
    let segment_count = u64::from(first_entry) + 1;
    let too_many = WireError::TooManySegments { segment_count };
    if first_entry >= MAX_SEGMENTS {
        return Err(too_many);
    }
    usize::try_from(segment_count).map_err(|_overflow| too_many)
}

/// Reads the sizes of a complete segment table and checks them against `limits`.
fn parse_table(table: &[u8], limits: &ReadLimits) -> Result<SegmentTable, WireError> {
    let first_entry = table_entry(table, 0).ok_or(WireError::Truncated {
        needed_bytes: 4,
        available_bytes: u64::try_from(table.len()).unwrap_or(u64::MAX),
    })?;
    let segment_count = segment_count_of(first_entry)?;
    let mut segments = Vec::with_capacity(segment_count);
    let mut total_words: u64 = 0;
    for index in 0..segment_count {
        let word_count = table_entry(table, index + 1).ok_or(WireError::Truncated {
            needed_bytes: u64::try_from(table_bytes(segment_count)).unwrap_or(u64::MAX),
            available_bytes: u64::try_from(table.len()).unwrap_or(u64::MAX),
        })?;
        let first_word = usize::try_from(total_words).unwrap_or(usize::MAX);
        total_words = total_words.saturating_add(u64::from(word_count));
        let word_count = usize::try_from(word_count).unwrap_or(usize::MAX);
        segments.push(Segment {
            first_word,
            word_count,
        });
    }
    if total_words > limits.traversal_limit_words {
        return Err(WireError::MessageTooLarge {
            words: total_words,
            limit_words: limits.traversal_limit_words,
        });
    }
    Ok(SegmentTable {
        segments,
        total_words: usize::try_from(total_words).unwrap_or(usize::MAX),
    })
}

/// Why a message could not be read from a stream.
#[derive(Debug)]
pub enum FrameError {
    /// The stream failed, or ended inside a message.
    Stream(io::Error),
    /// The message announced is refused.
    Wire(WireError),
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FrameError::Stream(error) => write!(formatter, "the stream: {error}"),
            FrameError::Wire(error) => write!(formatter, "the message: {error}"),
        }
    }
}

impl std::error::Error for FrameError {}

/// Reads exactly `buffer.len()` bytes; `Ok(false)` when the stream ends before the first.
fn read_exact_or_end(stream: &mut impl Read, buffer: &mut [u8]) -> io::Result<bool> {
    let mut filled = 0;
    while filled < buffer.len() {
        let rest = buffer.get_mut(filled..).unwrap_or_default();
        match stream.read(rest) {
            Ok(0) if filled == 0 => return Ok(false),
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

/// Bytes reserved at most for a message's body before any of it is read: those of the largest block, 4,000,000 weight
/// units (BIP 141). The systems give the memory page by page, as it is written, so an announced size that never comes
/// takes none; beyond, the body grows as its bytes come (the reference reserves the whole announced size at once,
/// `serialize.c++:221-226`).
const INITIAL_BODY_CAPACITY_BYTES: usize = 4_000_000;

/// A body up to this size is asked of the stream whole. A longer one is read in parts that grow, as `read_to_end` does,
/// which spares writing zeros where its bytes go.
const BODY_READ_WHOLE_BYTES: usize = 256 * 1024;

/// Reads `body_bytes` bytes of `stream`, the buffer growing as they come when they are many.
fn read_body(stream: &mut impl Read, body_bytes: usize) -> Result<Vec<u8>, FrameError> {
    if body_bytes <= BODY_READ_WHOLE_BYTES {
        let mut body = vec![0; body_bytes];
        let has_come = read_exact_or_end(stream, &mut body).map_err(FrameError::Stream)?;
        return if has_come {
            Ok(body)
        } else {
            Err(ended_inside_a_message())
        };
    }
    let mut bytes = Vec::with_capacity(body_bytes.min(INITIAL_BODY_CAPACITY_BYTES));
    let wanted = u64::try_from(body_bytes).unwrap_or(u64::MAX);
    let read = stream
        .by_ref()
        .take(wanted)
        .read_to_end(&mut bytes)
        .map_err(FrameError::Stream)?;
    if read < body_bytes {
        return Err(ended_inside_a_message());
    }
    Ok(bytes)
}

fn ended_inside_a_message() -> FrameError {
    FrameError::Stream(io::Error::from(io::ErrorKind::UnexpectedEof))
}

/// Reads the next message of `stream`; `Ok(None)` when the stream ends cleanly between
/// two messages. Nothing is allocated before the sizes pass `limits`.
///
/// # Errors
///
/// [`FrameError::Stream`] when the stream fails or ends inside a message,
/// [`FrameError::Wire`] when the segment table is refused.
pub fn read_message(
    stream: &mut impl Read,
    limits: &ReadLimits,
) -> Result<Option<OwnedMessage>, FrameError> {
    let mut first_word = [0_u8; WORD_BYTES];
    if !read_exact_or_end(stream, &mut first_word).map_err(FrameError::Stream)? {
        return Ok(None);
    }
    let first_entry = table_entry(&first_word, 0).unwrap_or(0);
    let segment_count = segment_count_of(first_entry).map_err(FrameError::Wire)?;
    let mut table = vec![0_u8; table_bytes(segment_count)];
    let (head, rest) = table.split_at_mut(WORD_BYTES.min(table_bytes(segment_count)));
    head.copy_from_slice(first_word.get(..head.len()).unwrap_or_default());
    stream.read_exact(rest).map_err(FrameError::Stream)?;
    let parsed = parse_table(&table, limits).map_err(FrameError::Wire)?;
    let bytes = read_body(stream, parsed.total_words.saturating_mul(WORD_BYTES))?;
    let message = OwnedMessage::new(bytes, parsed.segments).map_err(FrameError::Wire)?;
    Ok(Some(message))
}

/// Reads one message at the start of `bytes`: the message, and the bytes it took.
///
/// # Errors
///
/// [`WireError`] when the segment table is refused or the bytes end too early.
pub fn decode_message(
    bytes: &[u8],
    limits: &ReadLimits,
) -> Result<(OwnedMessage, usize), WireError> {
    let first_entry = table_entry(bytes, 0).ok_or(WireError::Truncated {
        needed_bytes: 4,
        available_bytes: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
    })?;
    let segment_count = segment_count_of(first_entry)?;
    let header_bytes = table_bytes(segment_count);
    let table = bytes.get(..header_bytes).ok_or(WireError::Truncated {
        needed_bytes: u64::try_from(header_bytes).unwrap_or(u64::MAX),
        available_bytes: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
    })?;
    let parsed = parse_table(table, limits)?;
    let body_bytes = parsed.total_words.saturating_mul(WORD_BYTES);
    let end = header_bytes.saturating_add(body_bytes);
    let body = bytes.get(header_bytes..end).ok_or(WireError::Truncated {
        needed_bytes: u64::try_from(end).unwrap_or(u64::MAX),
        available_bytes: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
    })?;
    let message = OwnedMessage::new(body.to_vec(), parsed.segments)?;
    Ok((message, end))
}

/// The bytes of a message of several segments, for tests of the reader's far pointers:
/// the table, then each segment's words.
///
/// # Errors
///
/// [`WireError::TooManySegments`] beyond [`MAX_SEGMENTS`],
/// [`WireError::MessageTooLargeToWrite`] for a segment beyond `u32::MAX` words.
#[cfg(test)]
pub(crate) fn encode_segments(segments: &[Vec<u64>]) -> Result<Vec<u8>, WireError> {
    let count = u32::try_from(segments.len()).unwrap_or(u32::MAX);
    if count == 0 || count > MAX_SEGMENTS {
        return Err(WireError::TooManySegments {
            segment_count: u64::from(count),
        });
    }
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(count - 1).to_le_bytes());
    for segment in segments {
        let words =
            u32::try_from(segment.len()).map_err(|_too_large| WireError::MessageTooLargeToWrite)?;
        bytes.extend_from_slice(&words.to_le_bytes());
    }
    while bytes.len() % WORD_BYTES != 0 {
        bytes.push(0);
    }
    for segment in segments {
        for word in segment {
            bytes.extend_from_slice(&word.to_le_bytes());
        }
    }
    Ok(bytes)
}
