// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! One end leaves while messages wait for it unread. macOS then ends the stream of the other one; Linux says once
//! `ConnectionReset`, and ends it after. The end is told in the same words on both. And one end that is frozen: it reads
//! nothing, and closes nothing.

#![allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::mpsc::channel;
use std::thread::JoinHandle;
use std::time::Duration;

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::{ClientConnection, ClientError, RemoteCapability};
use bitcoin2050_ipc::rpc::protocol::{encode_bootstrap, encode_return_exception};
use bitcoin2050_ipc::rpc::server::{
    Capability, ConnectionEnd, IncomingCall, ServerSettings, serve_connection,
};
use bitcoin2050_ipc::schema::{Execution, InterfaceId, Method};
use bitcoin2050_ipc::wire::{PointerField, StructSize};

/// The first question of a client.
const FIRST_QUESTION: u32 = 0;
/// Longer than anything here takes, on a machine that does much else.
const PATIENCE: Duration = Duration::from_secs(20);
const NOT_LONG: Duration = Duration::from_millis(50);

const NOTHING: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0003);
const GIVE: Method = Method {
    interface: NOTHING,
    ordinal: 0,
    name: "give",
    execution: Execution::OnEventLoop,
};
const ONE_CONTENT: StructSize = StructSize::new(0, 1);
const CONTENT: PointerField = PointerField::new(0);
const MORE_THAN_A_SOCKET_HOLDS: usize = 16 << 20;
/// The first word of a message of 512 segments, one more than a reader takes.
const TOO_MANY_SEGMENTS: [u8; 8] = [0xff, 0x01, 0, 0, 0, 0, 0, 0];
const REFUSED_FOR_ITS_SEGMENTS: &str =
    "disconnected: an invalid message: Message has too many segments (512).";

struct Nothing;

impl Capability for Nothing {
    fn interface(&self) -> InterfaceId {
        NOTHING
    }

    fn call(&self, _call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        Err(ExceptionInfo::failed("there is nothing to call"))
    }
}

/// A client written by hand, and the server that serves it.
fn served() -> (UnixStream, JoinHandle<ConnectionEnd>) {
    let (client, server_end) = UnixStream::pair().unwrap();
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let served = std::thread::spawn(move || {
        serve_connection(server_end, Arc::new(Nothing), ServerSettings::new("server")).unwrap()
    });
    (client, served)
}

/// Leaves once the server has answered, the answer unread but for its first byte.
fn leave_with_an_answer_unread(mut client: UnixStream) {
    let mut first_byte = [0];
    client.read_exact(&mut first_byte).unwrap();
    drop(client);
}

/// What the server said before it left comes before the news that it did.
#[test]
fn passing_the_last_answer_of_a_server_that_leaves_is_read() {
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    let connection = ClientConnection::over(ours).unwrap();
    let asked = connection.bootstrap().unwrap();
    let mut first_byte = [0];
    theirs.read_exact(&mut first_byte).unwrap();
    let answer = encode_return_exception(FIRST_QUESTION, &ExceptionInfo::failed("closing"));
    theirs.write_all(&answer.unwrap()).unwrap();

    drop(theirs);

    let answered = asked.wait().map(drop).unwrap_err();
    assert!(matches!(answered, ClientError::Remote(_)), "{answered}");
}

/// The question fills the socket, and the server leaves in the middle of it.
#[test]
fn breaking_a_question_cut_by_the_end_of_the_server_is_disconnected() {
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    let connection = ClientConnection::over(ours).unwrap();
    let bootstrap = connection.bootstrap().unwrap();
    let leaving = std::thread::spawn(move || {
        let mut start = vec![0; encode_bootstrap(FIRST_QUESTION).unwrap().len() + 1];
        theirs.read_exact(&mut start).unwrap();
    });

    let refusal = bootstrap
        .pipelined(&[])
        .send(GIVE, |params| {
            let root = params.init_root(ONE_CONTENT)?;
            params.set_data(root, CONTENT, &vec![7; MORE_THAN_A_SOCKET_HOLDS])
        })
        .unwrap_err();

    leaving.join().unwrap();
    assert_eq!(
        refusal.to_string(),
        "disconnected: the server closed the connection"
    );
}

#[test]
fn inverse_a_client_that_leaves_an_answer_unread_has_closed() {
    let (mut client, served) = served();
    client
        .write_all(&encode_bootstrap(FIRST_QUESTION).unwrap())
        .unwrap();

    leave_with_an_answer_unread(client);

    assert_eq!(served.join().unwrap(), ConnectionEnd::ClosedByClient);
}

/// A message cut in two is a fault, whether an answer was left unread or not.
#[test]
fn neutral_an_end_inside_a_message_is_still_a_fault() {
    let (mut client, served) = served();
    client
        .write_all(&encode_bootstrap(FIRST_QUESTION).unwrap())
        .unwrap();
    let cut_question = encode_bootstrap(FIRST_QUESTION + 1).unwrap();
    client
        .write_all(cut_question.split_last().unwrap().1)
        .unwrap();

    leave_with_an_answer_unread(client);

    let cut = std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
    let expected = ConnectionEnd::Fault(format!("frame: the stream: {cut}"));
    assert_eq!(served.join().unwrap(), expected);
}

/// A client of a server that is there and reads nothing, with an object of it to ask.
fn client_of_a_frozen_server() -> (UnixStream, Arc<ClientConnection>, RemoteCapability) {
    let (ours, frozen) = UnixStream::pair().unwrap();
    frozen.set_read_timeout(Some(PATIENCE)).unwrap();
    let connection = ClientConnection::over(ours).unwrap();
    connection.set_patience(Some(NOT_LONG));
    let object = connection.bootstrap().unwrap().pipelined(&[]);
    (frozen, connection, object)
}

fn give(object: &RemoteCapability, byte_count: usize) -> Result<(), ClientError> {
    let answered = object.call(GIVE, |params| {
        let root = params.init_root(ONE_CONTENT)?;
        params.set_data(root, CONTENT, &vec![7; byte_count])
    });
    answered.map(drop)
}

/// A whole block, for instance: larger than the socket holds, it waited for ever in the write, whatever the patience.
#[test]
fn breaking_a_large_question_to_a_frozen_server_ends_the_patience() {
    let (_frozen, _connection, object) = client_of_a_frozen_server();
    let (sender, ended) = channel();
    std::thread::spawn(move || {
        let first = give(&object, MORE_THAN_A_SOCKET_HOLDS);
        sender.send((first, give(&object, 1))).ok();
    });

    let (first, next) = ended.recv_timeout(PATIENCE).unwrap();

    assert!(matches!(first, Err(ClientError::TimedOut)), "{first:?}");
    assert_eq!(
        next.unwrap_err().to_string(),
        "disconnected: the server stopped reading in the middle of a question"
    );
}

/// The connection goes on when nothing was cut: the server may answer the next question.
#[test]
fn neutral_a_small_question_to_a_frozen_server_closes_nothing() {
    let (_frozen, connection, object) = client_of_a_frozen_server();

    let outcomes = [give(&object, 1), give(&object, 1)];

    for outcome in outcomes {
        assert!(matches!(outcome, Err(ClientError::TimedOut)), "{outcome:?}");
    }
    connection.bootstrap().unwrap();
}

/// Whether the client has shut its end: a read then finds the end of the stream, after what was sent.
fn is_shut_by_the_client(server_end: &mut UnixStream) -> bool {
    server_end.read_to_end(&mut Vec::new()).is_ok()
}

/// A client that refuses a message is done with the connection, and its server has to know: it would keep its threads and
/// its objects for as long as that program lives.
#[test]
fn derived_a_client_that_refuses_a_message_shuts_its_socket() {
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    theirs.set_read_timeout(Some(PATIENCE)).unwrap();
    let connection = ClientConnection::over(ours).unwrap();
    let asked = connection.bootstrap().unwrap();
    theirs.write_all(&TOO_MANY_SEGMENTS).unwrap();

    let refusal = asked.wait().map(drop).unwrap_err();

    assert_eq!(refusal.to_string(), REFUSED_FOR_ITS_SEGMENTS);
    assert!(is_shut_by_the_client(&mut theirs));
    assert_eq!(
        connection.bootstrap().unwrap_err().to_string(),
        REFUSED_FOR_ITS_SEGMENTS
    );
}

/// Half a question cannot be taken back: the server that wakes up sees the end, and not half a question for ever.
#[test]
fn derived_a_question_cut_by_the_patience_shuts_the_socket() {
    let (mut frozen, _connection, object) = client_of_a_frozen_server();

    let cut = give(&object, MORE_THAN_A_SOCKET_HOLDS);

    assert!(matches!(cut, Err(ClientError::TimedOut)), "{cut:?}");
    assert!(is_shut_by_the_client(&mut frozen));
}

/// The question of one thread fills the socket of a server that reads nothing, and that server then says something that is
/// no message: the refusal frees the question too, which would have waited for ever.
#[test]
fn breaking_a_message_refused_frees_the_question_that_is_leaving() {
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    let connection = ClientConnection::over(ours).unwrap();
    let object = connection.bootstrap().unwrap().pipelined(&[]);
    let (sender, ended) = channel();
    std::thread::spawn(move || {
        sender.send(give(&object, MORE_THAN_A_SOCKET_HOLDS)).ok();
    });
    // The first word of the question is there: the rest of it is leaving.
    let mut start = vec![0; encode_bootstrap(FIRST_QUESTION).unwrap().len() + 1];
    theirs.read_exact(&mut start).unwrap();

    theirs.write_all(&TOO_MANY_SEGMENTS).unwrap();

    let refusal = ended.recv_timeout(PATIENCE).unwrap().unwrap_err();
    assert_eq!(refusal.to_string(), REFUSED_FOR_ITS_SEGMENTS);
}
