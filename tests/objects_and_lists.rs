// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! What a service of one's own gives and takes: objects, which belong to one connection, and lists, both ways.

#![allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]

use std::any::Any;
use std::io::Write;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::{ClientConnection, ClientError, RemoteCapability};
use bitcoin2050_ipc::rpc::protocol::{
    CapDescriptor, RpcMessage, begin_return_results, decode_message as decode_protocol_message,
    finish_payload, payload,
};
use bitcoin2050_ipc::rpc::server::{
    Capability, IncomingCall, ParamCapability, ServerSettings, serve_connection,
};
use bitcoin2050_ipc::schema::{Execution, InterfaceId, Method};
use bitcoin2050_ipc::wire::builder::MessageBuilder;
use bitcoin2050_ipc::wire::reader::MessageReader;
use bitcoin2050_ipc::wire::{
    DataField, PointerField, ReadLimits, StructSize, WireError, read_message,
};

const BANK: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0101);
const ACCOUNT: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0102);
/// Gives the account of a number.
const OPEN: Method = method(0, "open");
/// Says the number of an account.
const WHOSE: Method = method(1, "whose");
/// Takes numbers and lines, and gives the lines whose number is among them.
const PICK: Method = method(2, "pick");
/// Begins its answer twice, an account in the first and another in the second, then writes in the first once more.
const CHANGE_ITS_MIND: Method = method(3, "change_its_mind");
const MESSAGE: StructSize = StructSize::new(1, 2);
const NUMBER: DataField<u64> = DataField::new(0, 0);
const OBJECT: PointerField = PointerField::new(0);
const NUMBERS: PointerField = PointerField::new(0);
const LINES: PointerField = PointerField::new(1);
/// A number and a text.
const LINE: StructSize = StructSize::new(1, 1);
const TEXT: PointerField = PointerField::new(0);

const fn method(ordinal: u16, name: &'static str) -> Method {
    Method {
        interface: BANK,
        ordinal,
        name,
        execution: Execution::OnEventLoop,
    }
}

struct Account(u64);

impl Capability for Account {
    fn interface(&self) -> InterfaceId {
        ACCOUNT
    }

    fn call(&self, _call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        Err(ExceptionInfo::failed("an account answers nothing"))
    }
}

struct Bank;

impl Capability for Bank {
    fn interface(&self) -> InterfaceId {
        BANK
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        [OPEN, WHOSE, PICK, CHANGE_ITS_MIND]
            .into_iter()
            .find(|method| method.ordinal == ordinal)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        if call.method() == OPEN {
            let account = Arc::new(Account(call.params().get(NUMBER)));
            let root = call.results().init_root(MESSAGE)?;
            return Ok(call.results().set_capability(root, OBJECT, account)?);
        }
        if call.method() == PICK {
            return pick(call);
        }
        if call.method() == CHANGE_ITS_MIND {
            let first = call.results().init_root(StructSize::new(0, 1))?;
            call.results()
                .set_capability(first, OBJECT, Arc::new(Account(1)))?;
            let second = call.results().init_root(MESSAGE)?;
            call.results().set(second, NUMBER, 2)?;
            call.results()
                .set_capability(first, OBJECT, Arc::new(Account(3)))?;
            return Ok(call
                .results()
                .set_capability(second, OBJECT, Arc::new(Account(2)))?);
        }
        let ParamCapability::Local(object) = call.capability(&call.params().pointer(OBJECT))?
        else {
            return Err(ExceptionInfo::failed("no account was given"));
        };
        let object: &dyn Any = &*object;
        let account = object.downcast_ref::<Account>().unwrap();
        let root = call.results().init_root(MESSAGE)?;
        Ok(call.results().set(root, NUMBER, account.0)?)
    }
}

fn pick(call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
    let wanted: Vec<u64> = call.params().pointer(NUMBERS).eight_byte_list()?;
    let mut picked = Vec::new();
    if let Some(lines) = call.params().pointer(LINES).struct_list()? {
        for index in 0..lines.len() {
            let line = lines.get(index).unwrap();
            if wanted.contains(&line.get(NUMBER)) {
                picked.push((line.get(NUMBER), line.pointer(TEXT).text()?.to_owned()));
            }
        }
    }
    let root = call.results().init_root(MESSAGE)?;
    let count = u32::try_from(picked.len()).unwrap();
    let list = call.results().init_struct_list(root, LINES, count, LINE)?;
    for (index, (number, text)) in (0..).zip(&picked) {
        let line = list.element(index).unwrap();
        call.results().set(line, NUMBER, *number)?;
        call.results().set_text(line, TEXT, text)?;
    }
    Ok(())
}

fn bank() -> (Arc<ClientConnection>, RemoteCapability) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    std::thread::spawn(move || {
        serve_connection(theirs, Arc::new(Bank), ServerSettings::new("bank")).ok()
    });
    let connection = ClientConnection::over(ours).unwrap();
    let bootstrap = connection.bootstrap().unwrap().wait().unwrap();
    let bank = bootstrap.content_capability().unwrap().unwrap();
    (connection, bank)
}

fn open(bank: &RemoteCapability, number: u64) -> RemoteCapability {
    let opened = bank.call(OPEN, |params| {
        let root = params.init_root(MESSAGE)?;
        params.set(root, NUMBER, number)
    });
    opened.unwrap().capability(OBJECT).unwrap().unwrap()
}

fn whose(bank: &RemoteCapability, account: &RemoteCapability) -> Result<u64, ClientError> {
    let answer = bank.call(WHOSE, |params| {
        let root = params.init_root(MESSAGE)?;
        params.set_remote(root, OBJECT, account)
    })?;
    answer.read(|results| Ok(results.get(NUMBER)))
}

/// On the line of Ana, the number of Ben's account is that of hers: she would have been given his answers.
#[test]
fn breaking_an_object_of_another_connection_is_refused() {
    let ((_line_of_ana, for_ana), (_line_of_ben, for_ben)) = (bank(), bank());
    let (ana, ben) = (open(&for_ana, 1111), open(&for_ben, 2222));
    assert_eq!(whose(&for_ana, &ana).unwrap(), 1111);
    assert_eq!(whose(&for_ben, &ben).unwrap(), 2222);

    let error = whose(&for_ana, &ben).unwrap_err();

    assert!(
        matches!(
            error,
            ClientError::Wire(WireError::CapabilityOfAnotherConnection)
        ),
        "{error}"
    );
    assert_eq!(
        WireError::CapabilityOfAnotherConnection.to_string(),
        "this object came on another connection: ask for it again on this one"
    );
    // Nothing was sent, and the line goes on.
    assert_eq!(whose(&for_ana, &ana).unwrap(), 1111);
}

#[test]
fn passing_lists_of_numbers_and_of_structs_go_both_ways() {
    let (_connection, bank) = bank();
    let lines = [(7, "seven"), (8, "eight"), (9, ""), (7, "seven again")];

    let answer = bank.call(PICK, |params| {
        let root = params.init_root(MESSAGE)?;
        params.set_eight_byte_list(root, NUMBERS, &[7_u64, 9])?;
        let list = params.init_struct_list(root, LINES, 4, LINE)?;
        for (index, (number, text)) in (0..).zip(lines) {
            let line = list.element(index).unwrap();
            params.set(line, NUMBER, number)?;
            params.set_text(line, TEXT, text)?;
        }
        assert_eq!(list.element(4), None);
        Ok(())
    });

    let picked = answer.unwrap().read(|results| {
        let list = results.pointer(LINES).struct_list()?.unwrap();
        let mut picked = Vec::new();
        for line in (0..list.len()).filter_map(|index| list.get(index)) {
            picked.push((line.get(NUMBER), line.pointer(TEXT).text()?.to_owned()));
        }
        Ok(picked)
    });
    let expected = [(7, "seven"), (9, ""), (7, "seven again")];
    let expected = expected.map(|(number, text)| (number, text.to_owned()));
    assert_eq!(picked.unwrap(), expected);
}

/// The format serves for a file too.
#[test]
fn inverse_a_message_kept_in_a_file_is_read_back() {
    let mut message = MessageBuilder::new();
    let root = message.init_root(LINE).unwrap();
    message.set(root, NUMBER, 42).unwrap();
    message.set_text(root, TEXT, "forty-two").unwrap();
    let bytes = message.into_frame().unwrap();

    let mut file = bytes.as_slice();
    let kept = read_message(&mut file, &ReadLimits::REFERENCE)
        .unwrap()
        .unwrap();
    let end = read_message(&mut file, &ReadLimits::REFERENCE).unwrap();

    let reader = MessageReader::new(&kept, &ReadLimits::REFERENCE);
    let content = reader.root_struct().unwrap();
    assert_eq!(content.get(NUMBER), 42);
    assert_eq!(content.pointer(TEXT).text().unwrap(), "forty-two");
    assert_eq!(end, None);
}

/// The call names an object: it is there until the call has left, even held by the question alone.
#[test]
fn passing_an_object_held_by_the_question_alone_is_still_there() {
    let (_connection, bank) = bank();
    let account = open(&bank, 1111);

    let answer = bank.call(WHOSE, move |params| {
        let root = params.init_root(MESSAGE)?;
        params.set_remote(root, OBJECT, &account)
    });

    let number = answer.unwrap().read(|results| Ok(results.get(NUMBER)));
    assert_eq!(number.unwrap(), 1111);
}

/// What the next message of a client is, and the number of what it is about.
fn next_message(server_end: &mut UnixStream) -> String {
    let message = read_message(server_end, &ReadLimits::REFERENCE).unwrap();
    let message = message.unwrap();
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    match decode_protocol_message(&reader).unwrap() {
        RpcMessage::Bootstrap { question_id } => format!("bootstrap {question_id}"),
        RpcMessage::Call(call) => format!("call {}", call.question_id),
        RpcMessage::Finish { question_id, .. } => format!("finish {question_id}"),
        RpcMessage::Release { capability_id, .. } => format!("release {capability_id}"),
        RpcMessage::Return(_)
        | RpcMessage::Resolve { .. }
        | RpcMessage::Disembargo { .. }
        | RpcMessage::Abort(_)
        | RpcMessage::Unimplemented
        | RpcMessage::Unsupported { .. } => "another message".to_owned(),
    }
}

/// Then it is given back, and not before: the server is asked about it, then told that nobody holds it any more.
#[test]
fn inverse_an_object_held_by_the_question_alone_is_given_back_after_it() {
    const EXPORT: u32 = 5;
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    let connection = ClientConnection::over(ours).unwrap();
    let asked = connection.bootstrap().unwrap();
    let mut answer = begin_return_results(0).unwrap();
    let slot = answer.payload;
    answer
        .builder
        .set_capability(slot, payload::CONTENT, 0)
        .unwrap();
    let frame = finish_payload(answer, &[CapDescriptor::SenderHosted(EXPORT)]).unwrap();
    theirs.write_all(&frame).unwrap();
    let held = asked.wait().unwrap().content_capability().unwrap().unwrap();

    let naming = held.clone();
    let pending = held.send(WHOSE, move |params| {
        let root = params.init_root(MESSAGE)?;
        params.set_remote(root, OBJECT, &naming)
    });
    drop(held);

    let seen: Vec<String> = (0..4).map(|_| next_message(&mut theirs)).collect();
    drop(pending);
    assert_eq!(seen, ["bootstrap 0", "finish 0", "call 1", "release 5"]);
}

/// A promise is good for as long as it is held: before its answer comes, once it was taken, and when nobody will take it.
/// The server would close the connection of everybody for a call on an answer that it was told to forget.
#[test]
fn neutral_a_promise_outlives_the_answer_that_keeps_it() {
    let (_connection, bank) = bank();
    let send_open = |number| {
        bank.send(OPEN, |params| {
            let root = params.init_root(MESSAGE)?;
            params.set(root, NUMBER, number)
        })
        .unwrap()
    };
    let (taken, given_up) = (send_open(7), send_open(8));
    let of_the_taken = taken.pipelined(&[OBJECT.index()]);
    let of_the_given_up = given_up.pipelined(&[OBJECT.index()]);
    assert_eq!(whose(&bank, &of_the_taken).unwrap(), 7);

    taken.wait().unwrap();
    drop(given_up);

    assert_eq!(whose(&bank, &of_the_taken).unwrap(), 7);
    assert_eq!(whose(&bank, &of_the_given_up).unwrap(), 8);
    // An account answers nothing, and says so: the call has reached it.
    let on_the_promise = of_the_given_up.call(WHOSE, |_| Ok(())).map(drop);
    assert!(matches!(on_the_promise, Err(ClientError::Remote(_))));
    assert_eq!(whose(&bank, &open(&bank, 9)).unwrap(), 9);
}

/// First asked for once the answer was taken, a promise has nothing behind it: it is refused before it leaves.
#[test]
fn breaking_a_promise_made_after_its_answer_is_refused_where_it_is_used() {
    let (_connection, bank) = bank();
    let mut opening = bank
        .send(OPEN, |params| params.init_root(MESSAGE).map(drop))
        .unwrap();
    while opening.poll_for(Duration::from_secs(1)).unwrap().is_none() {}

    let too_late = opening.pipelined(&[OBJECT.index()]);

    let on_it = too_late.call(WHOSE, |_| Ok(())).map(drop).unwrap_err();
    let naming_it = whose(&bank, &too_late).unwrap_err();
    for refusal in [on_it, naming_it] {
        assert_eq!(
            refusal.to_string(),
            "message: the answer that promised this object was taken before: ask the object that it gave"
        );
    }
    assert_eq!(whose(&bank, &open(&bank, 9)).unwrap(), 9);
}

/// With the last promise, the server is told that it may forget the answer: not before, and not never.
#[test]
fn derived_a_question_ends_with_the_last_promise_of_its_answer() {
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    let connection = ClientConnection::over(ours).unwrap();
    let asked = connection.bootstrap().unwrap();
    let promised = asked.pipelined(&[]);

    drop(asked);
    let called = promised.send(WHOSE, |_| Ok(())).unwrap();
    drop(promised);
    drop(called);

    let seen: Vec<String> = (0..4).map(|_| next_message(&mut theirs)).collect();
    assert_eq!(seen, ["bootstrap 0", "call 1", "finish 0", "finish 1"]);
}

/// The second struct takes the place of the first, with its size and its objects: a promise leads to no object of the
/// first, not even one placed there late.
#[test]
fn neutral_an_answer_begun_twice_is_the_second_one() {
    let (_connection, bank) = bank();

    let answering = bank.send(CHANGE_ITS_MIND, |_| Ok(())).unwrap();
    let promised = whose(&bank, &answering.pipelined(&[OBJECT.index()]));
    let answer = answering.wait().unwrap();

    assert_eq!(answer.read(|results| Ok(results.get(NUMBER))).unwrap(), 2);
    let account = answer.capability(OBJECT).unwrap().unwrap();
    assert_eq!(whose(&bank, &account).unwrap(), 2);
    assert_eq!(promised.unwrap(), 2);
}

/// The same for a question.
#[test]
fn neutral_a_question_begun_twice_is_the_second_one() {
    let (_connection, bank) = bank();

    let opened = bank.call(OPEN, |params| {
        let first = params.init_root(StructSize::new(1, 0))?;
        params.set(first, NUMBER, 1)?;
        let second = params.init_root(MESSAGE)?;
        params.set(second, NUMBER, 2)
    });

    let account = opened.unwrap().capability(OBJECT).unwrap().unwrap();
    assert_eq!(whose(&bank, &account).unwrap(), 2);
}
