// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! What a client writes to a server, on any bytes: the frame, the RPC message, and every pointer of it walked by a deep copy.
//! Nothing panics; the stream reader agrees with the slice reader; a message the copy
//! writes reads back, and copying the copy gives the same words (the copy is exact).

#![no_main]

use std::io::Cursor;

use bitcoin2050_ipc::rpc::protocol::{RpcMessage, decode_message as decode_rpc};
use bitcoin2050_ipc::wire::builder::MessageBuilder;
use bitcoin2050_ipc::wire::frame::{OwnedMessage, decode_message, read_message};
use bitcoin2050_ipc::wire::reader::MessageReader;
use bitcoin2050_ipc::wire::{PointerField, ReadLimits, StructSize, WORD_BYTES};
use libfuzzer_sys::fuzz_target;

/// The struct the copy writes the received root into: one pointer.
const HOLDER: StructSize = StructSize::new(0, 1);
const HELD: PointerField = PointerField::new(0);
/// The holder's words, charged when the copy is read.
const HOLDER_WORDS: u64 = 1;

/// A one-pointer message holding a copy of `message`'s root, if it can be read.
fn copy_root(message: &OwnedMessage, limits: &ReadLimits) -> Option<MessageBuilder> {
    let reader = MessageReader::new(message, limits);
    let root = reader.root().ok()?;
    let mut builder = MessageBuilder::new();
    let holder = builder.init_root(HOLDER).ok()?;
    builder.copy_pointer(holder, HELD, &root).ok()?;
    Some(builder)
}

/// Walks what the RPC message names: the payload of a call or return. The capabilities kept for
/// a call of `message_bytes` never outnumber its words.
fn walk_rpc(message: &OwnedMessage, message_bytes: usize, limits: &ReadLimits) {
    let reader = MessageReader::new(message, limits);
    let Ok(decoded) = decode_rpc(&reader) else {
        return;
    };
    if let RpcMessage::Call(call) = decoded {
        assert!(call.params.capabilities.len() <= message_bytes / WORD_BYTES);
        let mut builder = MessageBuilder::new();
        if let Ok(holder) = builder.init_root(HOLDER) {
            // Only the walk matters here: a refused payload is a valid outcome.
            let _walked = builder.copy_pointer(holder, HELD, &call.params.content);
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let limits = ReadLimits::REFERENCE;
    let from_slice = decode_message(data, &limits);
    let from_stream = read_message(&mut Cursor::new(data), &limits);
    if let (Ok((sliced, _)), Ok(Some(streamed))) = (&from_slice, &from_stream) {
        assert_eq!(sliced, streamed);
    }
    let Ok((message, _)) = from_slice else {
        return;
    };
    walk_rpc(&message, data.len(), &limits);
    let Some(first_copy) = copy_root(&message, &limits) else {
        return;
    };
    let first_words = first_copy.words();
    let Ok(frame) = first_copy.into_frame() else {
        return;
    };
    // The copy adds the holder's words to what was read: its reading needs that much more
    // budget (`regressions/message_decoder` holds a void list charged exactly the limit).
    let copy_limits = ReadLimits {
        traversal_limit_words: limits.traversal_limit_words + HOLDER_WORDS,
        nesting_limit: limits.nesting_limit,
    };
    let reread = decode_message(&frame, &copy_limits);
    assert!(reread.is_ok(), "a written message reads back");
    let Ok((reread, _)) = reread else {
        return;
    };
    let reader = MessageReader::new(&reread, &copy_limits);
    let holder_read = reader.root_struct();
    assert!(holder_read.is_ok(), "the holder reads back");
    let Ok(holder_read) = holder_read else {
        return;
    };
    let mut second_copy = MessageBuilder::new();
    let Ok(holder) = second_copy.init_root(HOLDER) else {
        return;
    };
    let copied = second_copy.copy_pointer(holder, HELD, &holder_read.pointer(HELD));
    assert!(copied.is_ok(), "a written message copies");
    assert_eq!(second_copy.words(), first_words);
});
