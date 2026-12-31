// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The encoding, five families: what is written reads back, malformed and hostile messages
//! are refused with their precise error, defaults and unknown fields behave as the
//! specification says, far pointers read like direct ones, and the bytes have the
//! specification's shape.

use super::builder::MessageBuilder;
use super::frame::{OwnedMessage, Segment, decode_message, encode_segments, read_message};
use super::pointer::{encode_list_pointer, encode_struct_pointer};
use super::reader::MessageReader;
use super::*;

/// A struct of two data words and three pointers, with a field of each width.
const SAMPLE: StructSize = StructSize::new(2, 3);
const FLAG: DataField<bool> = DataField::new(0, false);
const DEFAULT_TRUE: DataField<bool> = DataField::new(1, true);
const SMALL: DataField<u16> = DataField::new(1, 0);
const COUNT: DataField<u32> = DataField::new(1, 7);
const AMOUNT: DataField<i64> = DataField::new(1, -5);
const RATIO: DataField<f64> = DataField::new(1, 0.0);
const NAME: PointerField = PointerField::new(0);
const BYTES: PointerField = PointerField::new(1);
const CHILD: PointerField = PointerField::new(2);

fn read_back(builder: MessageBuilder) -> OwnedMessage {
    let frame = builder.into_frame().unwrap();
    let (message, consumed) = decode_message(&frame, &ReadLimits::REFERENCE).unwrap();
    assert_eq!(consumed, frame.len());
    message
}

/// A message of one segment holding `words`.
fn one_segment(words: Vec<u64>) -> OwnedMessage {
    let frame = encode_segments(&[words]).unwrap();
    decode_message(&frame, &ReadLimits::REFERENCE).unwrap().0
}

#[test]
fn passing_a_struct_of_every_field_kind_reads_back_as_written() {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(SAMPLE).unwrap();
    builder.set(root, FLAG, true).unwrap();
    builder.set(root, DEFAULT_TRUE, false).unwrap();
    builder.set(root, SMALL, 0xBEEF).unwrap();
    builder.set(root, AMOUNT, -1_234_567).unwrap();
    builder.set_text(root, NAME, "pythread").unwrap();
    builder
        .set_data_list(root, BYTES, &[vec![1_u8, 2, 3], Vec::new()])
        .unwrap();
    let child = builder
        .init_struct(root, CHILD, StructSize::new(1, 1))
        .unwrap();
    builder
        .set_eight_byte_list(child, PointerField::new(0), &[-1_i64, 0, 7])
        .unwrap();
    builder.set(child, DataField::<u32>::new(1, 0), 99).unwrap();
    let message = read_back(builder);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let read_root = reader.root_struct().unwrap();
    assert!(read_root.get(FLAG));
    assert!(!read_root.get(DEFAULT_TRUE));
    assert_eq!(read_root.get(SMALL), 0xBEEF);
    assert_eq!(read_root.get(AMOUNT), -1_234_567);
    assert_eq!(read_root.pointer(NAME).text().unwrap(), "pythread");
    let list = read_root.pointer(BYTES).pointer_list().unwrap().unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(
        list.get(0).unwrap().data().unwrap(),
        Some(&[1_u8, 2, 3][..])
    );
    assert_eq!(list.get(1).unwrap().data().unwrap(), Some(&[][..]));
    let read_child = read_root.pointer(CHILD).struct_value().unwrap();
    assert_eq!(
        read_child
            .pointer(PointerField::new(0))
            .eight_byte_list::<i64>()
            .unwrap(),
        vec![-1, 0, 7]
    );
    assert_eq!(read_child.get(DataField::<u32>::new(1, 0)), 99);
}

/// What the reference gives to every reader: a node that read more, or less, would not be read alike.
#[test]
fn derived_the_limits_are_those_of_the_reference() {
    assert_eq!(ReadLimits::REFERENCE.traversal_limit_words, 8_388_608);
    assert_eq!(ReadLimits::REFERENCE.nesting_limit, 64);
}

#[test]
fn passing_a_message_counts_its_segments_and_its_words() {
    let frame = encode_segments(&[vec![1, 2], Vec::new(), vec![3]]).unwrap();
    let (message, _) = decode_message(&frame, &ReadLimits::REFERENCE).unwrap();

    assert_eq!(message.segment_count(), 3);
    assert_eq!(message.total_words(), 3);
}

/// A stream that gives what it is told to, one answer for each read.
struct Scripted {
    answers: Vec<Result<Vec<u8>, std::io::ErrorKind>>,
}

impl std::io::Read for Scripted {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.answers.is_empty() {
            return Ok(0);
        }
        let given = self.answers.remove(0).map_err(std::io::Error::from)?;
        buffer[..given.len()].copy_from_slice(&given);
        Ok(given.len())
    }
}

/// The kind of the failure of the stream, `None` for a clean end.
fn stream_failure(answers: Vec<Result<Vec<u8>, std::io::ErrorKind>>) -> Option<std::io::ErrorKind> {
    match read_message(&mut Scripted { answers }, &ReadLimits::REFERENCE) {
        Ok(None) => None,
        Err(FrameError::Stream(error)) => Some(error.kind()),
        other => panic!("{other:?}"),
    }
}

/// Between two messages, the end is an end; in the middle of one, something is lost.
#[test]
fn breaking_a_stream_cut_inside_the_first_word_has_not_ended() {
    assert_eq!(stream_failure(Vec::new()), None);
    for given_bytes in 1..8 {
        assert_eq!(
            stream_failure(vec![Ok(vec![0; given_bytes])]),
            Some(std::io::ErrorKind::UnexpectedEof),
            "{given_bytes} bytes"
        );
    }
}

/// A signal is no failure: the read goes on. Anything else is, and says what it was.
#[test]
fn neutral_an_interrupted_read_is_made_again() {
    let interrupted = || Err(std::io::ErrorKind::Interrupted);
    let empty_message = [Ok(vec![0; 3]), interrupted(), Ok(vec![0; 5])];
    let answers = [interrupted()].into_iter().chain(empty_message).collect();

    let read = read_message(&mut Scripted { answers }, &ReadLimits::REFERENCE);

    assert_eq!(read.unwrap().unwrap().total_words(), 0);
    let timed_out = vec![Ok(vec![0; 3]), Err(std::io::ErrorKind::TimedOut)];
    assert_eq!(
        stream_failure(timed_out),
        Some(std::io::ErrorKind::TimedOut)
    );
}

#[test]
fn derived_a_message_not_read_says_why() {
    let gone = std::io::Error::from(std::io::ErrorKind::BrokenPipe);
    let stream_text = format!("the stream: {gone}");
    let refusal = WireError::TooManySegments { segment_count: 512 };
    let message_text = format!("the message: {refusal}");

    assert_eq!(FrameError::Stream(gone).to_string(), stream_text);
    assert_eq!(FrameError::Wire(refusal).to_string(), message_text);
}

#[test]
fn breaking_a_table_of_512_segments_is_refused_before_anything_is_allocated() {
    let mut frame = 511_u32.to_le_bytes().to_vec();
    frame.extend_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(
        decode_message(&frame, &ReadLimits::REFERENCE),
        Err(WireError::TooManySegments { segment_count: 512 })
    );
    let mut stream = std::io::Cursor::new(frame);
    let refused = read_message(&mut stream, &ReadLimits::REFERENCE);
    // Its first word was enough: nothing of the table was asked for, nor given a place.
    assert_eq!(stream.position(), 8);
    assert!(matches!(
        refused,
        Err(FrameError::Wire(WireError::TooManySegments {
            segment_count: 512
        }))
    ));
}

#[test]
fn breaking_a_message_beyond_the_traversal_limit_is_refused_from_its_table() {
    let words = u32::try_from(DEFAULT_TRAVERSAL_LIMIT_WORDS + 1).unwrap();
    let mut frame = 0_u32.to_le_bytes().to_vec();
    frame.extend_from_slice(&words.to_le_bytes());
    assert_eq!(
        decode_message(&frame, &ReadLimits::REFERENCE),
        Err(WireError::MessageTooLarge {
            words: DEFAULT_TRAVERSAL_LIMIT_WORDS + 1,
            limit_words: DEFAULT_TRAVERSAL_LIMIT_WORDS
        })
    );
}

#[test]
fn breaking_bytes_that_end_inside_the_message_say_how_many_were_announced() {
    let mut frame = 0_u32.to_le_bytes().to_vec();
    frame.extend_from_slice(&2_u32.to_le_bytes());
    frame.extend_from_slice(&[0; 9]);
    assert_eq!(
        decode_message(&frame, &ReadLimits::REFERENCE),
        Err(WireError::Truncated {
            needed_bytes: 24,
            available_bytes: 17
        })
    );
}

#[test]
fn breaking_a_stream_announcing_more_than_it_sends_ends_as_a_truncated_stream() {
    // The table announces the largest message allowed, 64 MiB, then the stream ends.
    let words = u32::try_from(DEFAULT_TRAVERSAL_LIMIT_WORDS).unwrap();
    let mut frame = 0_u32.to_le_bytes().to_vec();
    frame.extend_from_slice(&words.to_le_bytes());
    frame.extend_from_slice(&[0; 24]);
    let mut stream = std::io::Cursor::new(frame);
    match read_message(&mut stream, &ReadLimits::REFERENCE) {
        Err(FrameError::Stream(error)) => {
            assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        }
        other => panic!("expected a truncated stream, got {other:?}"),
    }
}

#[test]
fn breaking_a_pointer_beyond_its_segment_is_refused() {
    let message = one_segment(vec![encode_struct_pointer(5, StructSize::new(1, 0))]);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    assert_eq!(
        reader.root_struct().err(),
        Some(WireError::OutOfBounds { segment: 0 })
    );
}

#[test]
fn breaking_segments_that_need_more_than_the_bytes_given_are_refused() {
    let beyond = Segment {
        first_word: 1,
        word_count: 2,
    };
    assert_eq!(
        OwnedMessage::new(vec![0; 16], vec![beyond]),
        Err(WireError::Truncated {
            needed_bytes: 24,
            available_bytes: 16
        })
    );
}

#[test]
fn breaking_a_message_whose_first_segment_is_empty_has_no_root() {
    let message = one_segment(Vec::new());
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    assert_eq!(
        reader.root().err(),
        Some(WireError::OutOfBounds { segment: 0 })
    );
}

/// The words of a list of structs are counted twice: in its pointer, then in its tag.
#[test]
fn breaking_a_struct_list_whose_tag_announces_more_than_its_words_is_refused() {
    let elements = StructSize::new(1, 0);
    let list_of_two_words = encode_list_pointer(0, ElementSize::InlineComposite, 2);
    let three_announced = encode_struct_pointer(3, elements);
    let message = one_segment(vec![
        encode_struct_pointer(0, StructSize::new(0, 1)),
        list_of_two_words,
        three_announced,
        10,
        11,
    ]);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let list = reader.root_struct().unwrap().pointer(NAME).struct_list();
    assert_eq!(list.err(), Some(WireError::InvalidCompositeList));
}

/// The tag of a list of structs is one word more than those the pointer counts: a list that lacks its
/// last word is refused, not read as zeros.
#[test]
fn breaking_a_struct_list_whose_last_word_is_missing_is_refused() {
    let elements = StructSize::new(1, 0);
    let list_of = |words: Vec<u64>| {
        let mut message = vec![
            encode_struct_pointer(0, StructSize::new(0, 1)),
            encode_list_pointer(0, ElementSize::InlineComposite, 2),
            encode_struct_pointer(2, elements),
        ];
        message.extend(words);
        one_segment(message)
    };
    let (whole, cut) = (list_of(vec![10, 11]), list_of(vec![10]));

    let reader = MessageReader::new(&whole, &ReadLimits::REFERENCE);
    let list = reader.root_struct().unwrap().pointer(NAME).struct_list();
    let list = list.unwrap().unwrap();
    assert_eq!((list.len(), list.is_empty()), (2, false));
    let second = list.get(1).unwrap().get(DataField::<u64>::new(0, 0));
    assert_eq!(second, 11);
    let reader_of_the_cut = MessageReader::new(&cut, &ReadLimits::REFERENCE);
    let refused = reader_of_the_cut
        .root_struct()
        .unwrap()
        .pointer(NAME)
        .struct_list();
    assert_eq!(refused.err(), Some(WireError::OutOfBounds { segment: 0 }));
}

/// Structs of no section take no word: a list of them is charged for its elements, or one word would
/// announce half a billion of them for nothing.
#[test]
fn breaking_a_list_of_empty_structs_cannot_pass_the_budget() {
    let elements = 1_000;
    let message = one_segment(vec![
        encode_list_pointer(0, ElementSize::InlineComposite, 0),
        encode_struct_pointer(elements, StructSize::new(0, 0)),
    ]);
    let read_under = |traversal_limit_words| {
        let limits = ReadLimits {
            traversal_limit_words,
            nesting_limit: DEFAULT_NESTING_LIMIT,
        };
        let reader = MessageReader::new(&message, &limits);
        let list = reader.root().unwrap().struct_list();
        list.map(|list| list.unwrap().len())
    };

    assert_eq!(read_under(1_000), Ok(1_000));
    assert_eq!(read_under(999), Err(WireError::TraversalLimitExceeded));
}

/// What a field holds, asked before it is read.
#[test]
fn passing_each_kind_of_pointer_is_told() {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(StructSize::new(0, 4)).unwrap();
    let [of_struct, of_list, of_capability, of_nothing] = [0, 1, 2, 3].map(PointerField::new);
    builder
        .init_struct(root, of_struct, StructSize::new(1, 0))
        .unwrap();
    builder
        .set_data_list(root, of_list, &[b"one".to_vec()])
        .unwrap();
    builder.set_capability(root, of_capability, 5).unwrap();
    let message = read_back(builder);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let read_root = reader.root_struct().unwrap();

    let kinds = [of_struct, of_list, of_capability, of_nothing]
        .map(|field| read_root.pointer(field).kind().unwrap());

    let expected = [
        Some(PointerKind::Struct),
        Some(PointerKind::List),
        Some(PointerKind::Capability),
        None,
    ];
    assert_eq!(kinds, expected);
    let index = read_root.pointer(of_capability).capability_index();
    assert_eq!(index, Ok(Some(5)));
    let list = read_root.pointer(of_list).pointer_list().unwrap().unwrap();
    assert!(!list.is_empty());
}

#[test]
fn neutral_a_list_of_no_pointer_is_empty() {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(SAMPLE).unwrap();
    builder.set_data_list::<Vec<u8>>(root, BYTES, &[]).unwrap();
    let message = read_back(builder);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);

    let list = reader.root_struct().unwrap().pointer(BYTES).pointer_list();

    let list = list.unwrap().unwrap();
    assert_eq!((list.len(), list.is_empty()), (0, true));
    assert!(list.get(0).is_none());
}

#[test]
fn breaking_a_text_made_of_larger_elements_is_refused_with_both_sizes() {
    let message = one_segment(vec![
        encode_struct_pointer(0, StructSize::new(0, 1)),
        encode_list_pointer(0, ElementSize::EightBytes, 1),
        0,
    ]);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    assert_eq!(
        reader.root_struct().unwrap().pointer(NAME).text(),
        Err(WireError::UnexpectedElementSize {
            expected: ElementSize::Byte,
            found: ElementSize::EightBytes
        })
    );
}

#[test]
fn breaking_a_text_without_its_zero_byte_is_refused() {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(SAMPLE).unwrap();
    builder.set_data(root, NAME, b"no end").unwrap();
    let message = read_back(builder);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let read_root = reader.root_struct().unwrap();
    assert_eq!(
        read_root.pointer(NAME).text(),
        Err(WireError::TextNotTerminated)
    );
}

#[test]
fn breaking_pointers_sharing_one_target_cannot_read_past_the_budget() {
    // A list of 100 pointers, each to the same struct of 50 words: 5 100 words read for
    // a message of 151, refused under a budget of 1 000.
    let mut words = vec![encode_list_pointer(0, ElementSize::Pointer, 100)];
    for index in 0..100_i32 {
        words.push(encode_struct_pointer(99 - index, StructSize::new(50, 0)));
    }
    words.extend(std::iter::repeat_n(0, 50));
    let message = one_segment(words);
    let limits = ReadLimits {
        traversal_limit_words: 1_000,
        nesting_limit: DEFAULT_NESTING_LIMIT,
    };
    let reader = MessageReader::new(&message, &limits);
    let list = reader.root().unwrap().pointer_list().unwrap().unwrap();
    let mut outcome = Ok(());
    for index in 0..list.len() {
        if let Err(error) = list.get(index).unwrap().struct_value() {
            outcome = Err(error);
            break;
        }
    }
    assert_eq!(outcome, Err(WireError::TraversalLimitExceeded));
}

#[test]
fn breaking_a_struct_that_points_at_itself_meets_the_nesting_limit() {
    // Word 1 is a struct of one pointer whose pointer (word 1 itself) points back at it.
    let words = vec![
        encode_struct_pointer(0, StructSize::new(0, 1)),
        encode_struct_pointer(-1, StructSize::new(0, 1)),
    ];
    let message = one_segment(words);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let mut current = reader.root_struct().unwrap();
    let mut outcome = Ok(());
    for _ in 0..=DEFAULT_NESTING_LIMIT {
        match current.pointer(PointerField::new(0)).struct_value() {
            Ok(next) => current = next,
            Err(error) => {
                outcome = Err(error);
                break;
            }
        }
    }
    assert_eq!(outcome, Err(WireError::NestingLimitExceeded));
}

#[test]
fn breaking_a_far_pointer_to_a_far_pointer_is_refused() {
    let far_to_segment_1 = (1_u64 << 32) | 2;
    let message = OwnedMessage::new(
        [
            far_to_segment_1.to_le_bytes(),
            far_to_segment_1.to_le_bytes(),
        ]
        .concat(),
        vec![
            Segment {
                first_word: 0,
                word_count: 1,
            },
            Segment {
                first_word: 1,
                word_count: 1,
            },
        ],
    )
    .unwrap();
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    assert_eq!(
        reader.root_struct().err(),
        Some(WireError::InvalidFarPointer)
    );
}

#[test]
fn breaking_a_field_written_outside_its_struct_is_an_error_not_a_silent_loss() {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(StructSize::new(1, 1)).unwrap();
    assert_eq!(
        builder.set(root, DataField::<u64>::new(1, 0), 1),
        Err(WireError::FieldOutsideStruct { offset: 64 })
    );
    assert_eq!(
        builder.set_text(root, PointerField::new(1), "x"),
        Err(WireError::FieldOutsideStruct { offset: 1 })
    );
}

#[test]
fn neutral_fields_beyond_the_struct_read_as_their_defaults() {
    let mut builder = MessageBuilder::new();
    builder.init_root(StructSize::new(0, 0)).unwrap();
    let message = read_back(builder);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let read_root = reader.root_struct().unwrap();
    assert!(read_root.get(DEFAULT_TRUE));
    assert_eq!(read_root.get(COUNT), 7);
    assert_eq!(read_root.get(AMOUNT), -5);
    assert!(read_root.pointer(NAME).is_null().unwrap());
    assert_eq!(read_root.pointer(NAME).text().unwrap(), "");
}

#[test]
fn neutral_a_larger_struct_keeps_the_fields_an_older_reader_knows() {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(StructSize::new(4, 6)).unwrap();
    builder.set(root, SMALL, 12).unwrap();
    builder
        .set(root, DataField::<u64>::new(3, 0), u64::MAX)
        .unwrap();
    builder.set_text(root, NAME, "known").unwrap();
    builder
        .set_text(root, PointerField::new(5), "unknown")
        .unwrap();
    let message = read_back(builder);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let read_root = reader.root_struct().unwrap();
    assert_eq!(read_root.get(SMALL), 12);
    assert_eq!(read_root.pointer(NAME).text().unwrap(), "known");
}

/// The words of a one-segment message whose root is a struct of one data word holding
/// `value`.
fn direct_root(value: u64) -> Vec<u64> {
    vec![encode_struct_pointer(0, StructSize::new(1, 0)), value]
}

#[test]
fn inverse_single_and_double_far_pointers_read_like_a_direct_pointer() {
    let value = 0x0123_4567_89AB_CDEF;
    // Single far: the root in segment 0 points at a landing pad (word 0 of segment 1)
    // whose struct pointer counts from the pad.
    let single = encode_segments(&[
        vec![(1_u64 << 32) | 2],
        vec![encode_struct_pointer(0, StructSize::new(1, 0)), value],
    ])
    .unwrap();
    // Double far: the root points at a two-word pad in segment 1: a far pointer to the
    // content's start in segment 2, then the content's tag.
    let double = encode_segments(&[
        vec![(1_u64 << 32) | (1 << 2) | 2],
        vec![
            (2_u64 << 32) | 2,
            encode_struct_pointer(0, StructSize::new(1, 0)),
        ],
        vec![value],
    ])
    .unwrap();
    for frame in [single, double] {
        let (message, _) = decode_message(&frame, &ReadLimits::REFERENCE).unwrap();
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        let read_root = reader.root_struct().unwrap();
        assert_eq!(read_root.get(DataField::<u64>::new(0, 0)), value);
    }
    let direct = one_segment(direct_root(value));
    let reader = MessageReader::new(&direct, &ReadLimits::REFERENCE);
    assert_eq!(
        reader
            .root_struct()
            .unwrap()
            .get(DataField::<u64>::new(0, 0)),
        value
    );
}

#[test]
fn inverse_a_deep_copy_writes_the_same_words_and_a_stream_reads_the_frame_back() {
    let mut original = MessageBuilder::new();
    let root = original.init_root(SAMPLE).unwrap();
    builder_fill(&mut original, root);
    let words = original.words();
    let message = read_back(original);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let source = reader.root_struct().unwrap();
    let mut copy = MessageBuilder::new();
    let copy_root = copy.init_root(SAMPLE).unwrap();
    for index in 0..SAMPLE.pointer_count {
        let field = PointerField::new(index);
        copy.copy_pointer(copy_root, field, &source.pointer(field))
            .unwrap();
    }
    for word_index in 0..u32::from(SAMPLE.data_words) {
        let field = DataField::<u64>::new(word_index, 0);
        copy.set(copy_root, field, source.get(field)).unwrap();
    }
    assert_eq!(copy.words(), words.as_slice());
    let frame = copy.into_frame().unwrap();
    let mut stream = std::io::Cursor::new([frame.clone(), frame].concat());
    let first = read_message(&mut stream, &ReadLimits::REFERENCE)
        .unwrap()
        .unwrap();
    let second = read_message(&mut stream, &ReadLimits::REFERENCE)
        .unwrap()
        .unwrap();
    assert_eq!(first, second);
    assert!(
        read_message(&mut stream, &ReadLimits::REFERENCE)
            .unwrap()
            .is_none()
    );
}

fn builder_fill(builder: &mut MessageBuilder, root: builder::StructSlot) {
    builder.set(root, COUNT, 42).unwrap();
    builder.set(root, RATIO, 0.5).unwrap();
    builder.set_text(root, NAME, "copy me").unwrap();
    builder
        .set_data_list(root, BYTES, &[b"ab".to_vec()])
        .unwrap();
    let child = builder
        .init_struct(root, CHILD, StructSize::new(1, 0))
        .unwrap();
    builder.set(child, FLAG, true).unwrap();
}

/// Each element of a list, and each word of a text, in its place.
#[test]
fn inverse_lists_of_several_elements_are_copied_in_order() {
    let mut original = MessageBuilder::new();
    let root = original.init_root(SAMPLE).unwrap();
    let long_text = "more than one word, so that their order shows";
    original.set_text(root, NAME, long_text).unwrap();
    let items = [b"first".to_vec(), Vec::new(), b"the third item".to_vec()];
    original.set_data_list(root, BYTES, &items).unwrap();
    let pairs = original
        .init_struct_list(root, CHILD, 2, StructSize::new(1, 1))
        .unwrap();
    for (index, number) in [(0, 10_i64), (1, 20)] {
        let pair = pairs.element(index).unwrap();
        original.set(pair, DataField::new(0, 0), number).unwrap();
        original
            .set_eight_byte_list(pair, NAME, &[number, number + 1, -1])
            .unwrap();
    }
    let message = read_back(original);
    let source_reader = MessageReader::new(&message, &ReadLimits::REFERENCE);

    let mut copy = MessageBuilder::new();
    let holder = copy.init_root(StructSize::new(0, 1)).unwrap();
    copy.copy_pointer(holder, NAME, &source_reader.root().unwrap())
        .unwrap();

    let copied = read_back(copy);
    let reader = MessageReader::new(&copied, &ReadLimits::REFERENCE);
    let copied_root = reader
        .root_struct()
        .unwrap()
        .pointer(NAME)
        .struct_value()
        .unwrap();
    assert_eq!(copied_root.pointer(NAME).text().unwrap(), long_text);
    let copied_items = copied_root.pointer(BYTES).pointer_list().unwrap().unwrap();
    for (index, item) in (0..).zip(&items) {
        let copied_item = copied_items.get(index).unwrap();
        assert_eq!(copied_item.data_or_empty().unwrap(), item);
    }
    let copied_pairs = copied_root.pointer(CHILD).struct_list().unwrap().unwrap();
    for (index, number) in [(0, 10_i64), (1, 20)] {
        let pair = copied_pairs.get(index).unwrap();
        assert_eq!(pair.get(DataField::<i64>::new(0, 0)), number);
        let numbers = pair.pointer(NAME).eight_byte_list::<i64>().unwrap();
        assert_eq!(numbers, [number, number + 1, -1]);
    }
}

/// Its tag is the zero word, which anywhere else is the null pointer.
#[test]
fn inverse_an_empty_list_of_empty_structs_reads_back() {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(SAMPLE).unwrap();
    builder
        .init_struct_list(root, CHILD, 0, StructSize::new(0, 0))
        .unwrap();
    let message = read_back(builder);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let list = reader.root_struct().unwrap().pointer(CHILD).struct_list();
    assert_eq!(list.unwrap().unwrap().len(), 0);
}

#[test]
fn derived_a_value_equal_to_its_default_is_stored_as_zero_bits() {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(SAMPLE).unwrap();
    builder.set(root, DEFAULT_TRUE, true).unwrap();
    builder.set(root, COUNT, 7).unwrap();
    builder.set(root, AMOUNT, -5).unwrap();
    assert_eq!(builder.words().get(1..3), Some(&[0_u64, 0][..]));
}

#[test]
fn derived_an_empty_struct_is_not_the_null_word_and_the_frame_counts_segments_minus_one() {
    let mut builder = MessageBuilder::new();
    builder.init_root(StructSize::new(0, 0)).unwrap();
    assert_ne!(builder.words().first(), Some(&0));
    let frame = builder.clone().into_frame().unwrap();
    assert_eq!(frame.get(0..4), Some(&0_u32.to_le_bytes()[..]));
    assert_eq!(frame.get(4..8), Some(&1_u32.to_le_bytes()[..]));
    let message = read_back(builder);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    assert!(!reader.root().unwrap().is_null().unwrap());
    let three = encode_segments(&[vec![0], vec![], vec![1, 2]]).unwrap();
    assert_eq!(three.get(0..4), Some(&2_u32.to_le_bytes()[..]));
    assert_eq!(three.len(), 16 + 3 * WORD_BYTES);
}

/// A one-pointer holder of a copy of `message`'s root, read under `budget_words`.
fn copy_under_budget(message: &OwnedMessage, budget_words: u64) -> Result<(), WireError> {
    let limits = ReadLimits {
        traversal_limit_words: budget_words,
        nesting_limit: DEFAULT_NESTING_LIMIT,
    };
    let reader = MessageReader::new(message, &limits);
    let mut builder = MessageBuilder::new();
    let holder = builder.init_root(StructSize::new(0, 1)).unwrap();
    builder.copy_pointer(holder, PointerField::new(0), &reader.root().unwrap())
}

#[test]
fn neutral_a_void_list_charged_exactly_the_budget_is_read() {
    // 2^23 void elements, each charged one word: the whole traversal limit of the reference.
    let elements = 1_u32 << 23;
    let message = one_segment(vec![encode_list_pointer(0, ElementSize::Empty, elements)]);
    assert_eq!(copy_under_budget(&message, u64::from(elements)), Ok(()));
}

/// The same list, as the fuzzer found it: `void-list-at-the-traversal-limit` in `fuzz/regressions`.
#[rustfmt::skip]
const VOID_LIST_FOUND_BY_THE_FUZZER: &[u8] = &[
    0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x04, 0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x01, 0x00, 0x06, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0xf7, 0xff, 0x00, 0x00, 0x01, 0x00, 0x00,
    0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
    0x00, 0x01, 0x00, 0x00, 0x00,
];

#[test]
fn neutral_the_void_list_found_by_the_fuzzer_is_read() {
    let (message, _frame_bytes) =
        decode_message(VOID_LIST_FOUND_BY_THE_FUZZER, &ReadLimits::REFERENCE).unwrap();
    assert_eq!(copy_under_budget(&message, 1 << 23), Ok(()));
}

#[test]
fn breaking_a_void_list_one_word_beyond_the_budget_is_refused() {
    let elements = 1_u32 << 23;
    let message = one_segment(vec![encode_list_pointer(0, ElementSize::Empty, elements)]);
    assert_eq!(
        copy_under_budget(&message, u64::from(elements) - 1),
        Err(WireError::TraversalLimitExceeded)
    );
}

/// A root that is a struct of one pointer, to a list of bytes `offset` words after it. Three words follow it in its segment;
/// two others are a second segment.
fn message_with_a_list_of_bytes(offset: i32, byte_count: u32) -> OwnedMessage {
    const FIRST_SEGMENT_WORDS: usize = 5;
    const SECOND_SEGMENT_WORDS: usize = 2;
    let words = [
        encode_struct_pointer(0, StructSize::new(0, 1)),
        encode_list_pointer(offset, ElementSize::Byte, byte_count),
        0x0807_0605_0403_0201,
        0x1817_1615_1413_1211,
        0x2827_2625_2423_2221,
        u64::MAX,
        u64::MAX,
    ];
    let segments = vec![
        Segment {
            first_word: 0,
            word_count: FIRST_SEGMENT_WORDS,
        },
        Segment {
            first_word: FIRST_SEGMENT_WORDS,
            word_count: SECOND_SEGMENT_WORDS,
        },
    ];
    OwnedMessage::new(words.map(u64::to_le_bytes).concat(), segments).unwrap()
}

/// A list of bytes is read by a short way, and by the long one when the short one gives nothing. Over every place around
/// the end of a segment, every size around it, every budget and every depth, they give the same bytes for the same price,
/// or the short one leaves the refusal to the long one, unpaid.
#[test]
fn neutral_the_short_way_to_a_list_of_bytes_gives_what_the_long_one_gives() {
    let mut given_by_the_short_way = 0;
    for offset in -3..=5 {
        for byte_count in [0, 1, 8, 9, 16, 24, 25, 32, 40] {
            let message = message_with_a_list_of_bytes(offset, byte_count);
            for traversal_limit_words in 1..=6 {
                for nesting_limit in 1..=2 {
                    let limits = ReadLimits {
                        traversal_limit_words,
                        nesting_limit,
                    };
                    let short_reader = MessageReader::new(&message, &limits);
                    let long_reader = MessageReader::new(&message, &limits);
                    let short = short_reader
                        .root_struct()
                        .unwrap()
                        .pointer(PointerField::new(0));
                    let long = long_reader
                        .root_struct()
                        .unwrap()
                        .pointer(PointerField::new(0));
                    let unpaid_words = short_reader.remaining_words();
                    let case = format!("{offset} {byte_count} {limits:?}");
                    let by_the_long_way = long.any_bytes();
                    if let Some(bytes) = short.near_bytes() {
                        assert_eq!(by_the_long_way, Ok(Some(bytes)), "{case}");
                        let paid = (
                            short_reader.remaining_words(),
                            long_reader.remaining_words(),
                        );
                        assert_eq!(paid.0, paid.1, "{case}");
                        given_by_the_short_way += 1;
                    } else {
                        assert!(by_the_long_way.is_err(), "{case}: {by_the_long_way:?}");
                        assert_eq!(short_reader.remaining_words(), unpaid_words, "{case}");
                        assert_eq!(short.data(), by_the_long_way, "{case}");
                    }
                }
            }
        }
    }
    assert!(given_by_the_short_way > 0);
}

/// The message whose segments hold these words.
fn segments_of(segments: &[Vec<u64>]) -> OwnedMessage {
    let frame = encode_segments(segments).unwrap();
    decode_message(&frame, &ReadLimits::REFERENCE).unwrap().0
}

/// The word of a pointer to a struct of one word of numbers, `offset` words after it.
fn to_a_number(offset: i32) -> u64 {
    u64::from(offset.cast_unsigned() << 2) | (1 << 32)
}

/// A pointer of the second segment that goes back into the first one: a segment ends at both of its ends.
#[test]
fn breaking_a_pointer_that_goes_back_before_its_segment_is_refused() {
    const SECRET: u64 = 0x5ec2_e700_0000_0001;
    /// To the first word of the second segment, a landing pad of one word.
    const FAR: u64 = (1 << 32) | 2;
    let read = |offset| {
        let message = segments_of(&[vec![FAR, SECRET], vec![to_a_number(offset), 7]]);
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        reader
            .root_struct()
            .map(|root| root.get(DataField::<u64>::new(0, 0)))
    };

    assert_eq!(read(0), Ok(7));
    assert_eq!(read(-2), Err(WireError::OutOfBounds { segment: 1 }));
}

/// A list of one struct whose only pointer goes back to the list: whoever walks it is stopped, before its stack is.
#[test]
fn breaking_a_list_that_holds_itself_meets_the_nesting_limit() {
    /// One struct, of one pointer and no number.
    const TAG: u64 = (1 << 2) | (1 << 48);
    /// A list of structs, one word of them, `offset` words after the pointer.
    fn to_the_list(offset: i32) -> u64 {
        u64::from(offset.cast_unsigned() << 2) | 1 | (7 << 32) | (1 << 35)
    }
    let message = one_segment(vec![to_the_list(0), TAG, to_the_list(-2)]);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let mut pointer = reader.root().unwrap();
    let mut depth = 0;

    let stopped = loop {
        match pointer.struct_list() {
            Ok(list) => pointer = list.unwrap().get(0).unwrap().pointer(NAME),
            Err(error) => break error,
        }
        depth += 1;
        assert!(depth <= 1_000, "nothing stops the walk");
    };

    assert_eq!((stopped, depth), (WireError::NestingLimitExceeded, 64));
}

/// The copy of a message names the same objects, by their numbers.
#[test]
fn neutral_a_copy_names_the_same_objects() {
    let one_pointer = StructSize::new(0, 1);
    let mut original = MessageBuilder::new();
    let root = original.init_root(one_pointer).unwrap();
    original.set_capability(root, NAME, 5).unwrap();
    let message = read_back(original);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);

    let mut copy = MessageBuilder::new();
    let holder = copy.init_root(one_pointer).unwrap();
    copy.copy_pointer(holder, NAME, &reader.root().unwrap())
        .unwrap();

    let copied = read_back(copy);
    let copy_reader = MessageReader::new(&copied, &ReadLimits::REFERENCE);
    let inside = copy_reader.root_struct().unwrap().pointer(NAME);
    let object = inside.struct_value().unwrap().pointer(NAME);
    assert_eq!(object.capability_index(), Ok(Some(5)));
}

/// A text ends with a zero byte, and so does each text of a list: read as bytes, it would be refused as a text.
#[test]
fn inverse_a_list_of_texts_reads_back_as_texts() {
    let texts = ["one", "", "deux mots, été"];
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(SAMPLE).unwrap();
    builder.set_text_list(root, NAME, &texts).unwrap();
    builder.set_data_list(root, BYTES, &texts).unwrap();

    let message = read_back(builder);

    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let content = reader.root_struct().unwrap();
    let as_texts = content.pointer(NAME).pointer_list().unwrap().unwrap();
    let as_bytes = content.pointer(BYTES).pointer_list().unwrap().unwrap();
    assert_eq!((as_texts.len(), as_bytes.len()), (3, 3));
    for (place, text) in (0..).zip(texts) {
        assert_eq!(as_texts.get(place).unwrap().text(), Ok(text));
        let bytes = as_bytes.get(place).unwrap().data();
        assert_eq!(bytes, Ok(Some(text.as_bytes())));
    }
}
