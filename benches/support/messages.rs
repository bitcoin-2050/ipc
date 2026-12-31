// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A message that holds the transactions of a block, written and read by this crate and by
//! `capnp`. `tests/measured_operations.rs` checks that both write the same bytes and read
//! the same transactions.

use bitcoin2050_ipc::wire::builder::MessageBuilder;
use bitcoin2050_ipc::wire::frame::read_message;
use bitcoin2050_ipc::wire::reader::MessageReader;
use bitcoin2050_ipc::wire::{PointerField, ReadLimits, StructSize};
use capnp::message::{HeapAllocator, ReaderOptions};
use capnp::serialize;

use crate::echo_capnp::transactions;

const TRANSACTIONS_SIZE: StructSize = StructSize::new(0, 1);
const ITEMS: PointerField = PointerField::new(0);

/// `count` transactions of about the usual size, no two of the same size in a row.
pub(crate) fn sample_transactions(count: usize) -> Vec<Vec<u8>> {
    let mut samples = Vec::with_capacity(count);
    for index in 0..count {
        samples.push(vec![0xab; 190 + index % 97]);
    }
    samples
}

pub(crate) fn write_with_ours(items: &[Vec<u8>]) -> Vec<u8> {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(TRANSACTIONS_SIZE).unwrap();
    builder.set_data_list(root, ITEMS, items).unwrap();
    builder.into_frame().unwrap()
}

/// `segment_words`: enough for the whole message, so that `capnp` writes one segment too.
pub(crate) fn write_with_capnp(items: &[Vec<u8>], segment_words: u32) -> Vec<u8> {
    let allocator = HeapAllocator::new().first_segment_words(segment_words);
    let mut message = capnp::message::Builder::new(allocator);
    let root = message.init_root::<transactions::Builder<'_>>();
    let mut list = root.init_items(u32::try_from(items.len()).unwrap());
    for (index, item) in (0..).zip(items) {
        list.set(index, item);
    }
    let mut frame = Vec::new();
    serialize::write_message(&mut frame, &message).unwrap();
    frame
}

/// Hands every transaction of the message in `frame` to `take_item`.
pub(crate) fn read_with_ours(mut frame: &[u8], mut take_item: impl FnMut(&[u8])) {
    let limits = ReadLimits::REFERENCE;
    let message = read_message(&mut frame, &limits).unwrap().unwrap();
    let reader = MessageReader::new(&message, &limits);
    let root = reader.root_struct().unwrap();
    let items = root.pointer(ITEMS).pointer_list().unwrap().unwrap();
    for index in 0..items.len() {
        let item = items.get(index).unwrap();
        take_item(item.data_or_empty().unwrap());
    }
}

pub(crate) fn read_with_capnp(mut frame: &[u8], mut take_item: impl FnMut(&[u8])) {
    let message = serialize::read_message(&mut frame, ReaderOptions::new()).unwrap();
    let root = message.get_root::<transactions::Reader<'_>>().unwrap();
    for item in root.get_items().unwrap() {
        take_item(item.unwrap());
    }
}
