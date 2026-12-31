// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! What a client holds and lets go: its numbers, its references, its answers and its socket.

use std::io::{Read, Write};
use std::os::fd::OwnedFd;

use super::*;
use crate::rpc::protocol::begin_return_results;
use crate::wire::WORD_BYTES;

const IMPORT: u32 = 5;
const NOT_LONG: Duration = Duration::from_millis(20);
const PATIENCE: Duration = Duration::from_secs(20);

/// A client, and the other end of its socket.
fn client_and_server_end() -> (Arc<ClientConnection>, UnixStream) {
    let (server_end, client_end) = UnixStream::pair().unwrap();
    server_end.set_read_timeout(Some(PATIENCE)).unwrap();
    (ClientConnection::over(client_end).unwrap(), server_end)
}

/// The next message that the client sent.
fn next_message(server_end: &mut UnixStream) -> OwnedMessage {
    read_message(server_end, &ReadLimits::REFERENCE)
        .unwrap()
        .unwrap()
}

/// Two objects under one number would be one to the server.
#[test]
fn derived_each_object_of_the_client_has_its_own_number() {
    let (client, _server_end) = client_and_server_end();

    let numbers = [(); 3].map(|()| client.new_export_id());

    assert_eq!(numbers, [0, 1, 2]);
}

/// The last handle goes while the server gives the capability again: the new one is still in use.
#[test]
fn neutral_a_capability_given_again_is_not_released() {
    let (client, mut server_end) = client_and_server_end();
    let given_again = client.import(IMPORT);
    let last_of_before = ImportHandle {
        connection: Arc::downgrade(&client),
        capability_id: IMPORT,
    };

    drop(last_of_before);
    assert!(client.lock().imports.contains_key(&IMPORT));
    drop(given_again);

    assert!(!client.lock().imports.contains_key(&IMPORT));
    let message = next_message(&mut server_end);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let released = decode_message(&reader).unwrap();
    let RpcMessage::Release {
        capability_id,
        reference_count,
    } = released
    else {
        panic!("{released:?}");
    };
    assert_eq!((capability_id, reference_count), (IMPORT, 1));
}

/// Asked before it comes, an answer is `None` and the call goes on; asked after, it is there, once.
#[test]
fn passing_an_answer_is_taken_when_it_has_come() {
    let (client, mut server_end) = client_and_server_end();
    let mut pending = client.bootstrap().unwrap();
    assert!(pending.poll_for(NOT_LONG).unwrap().is_none());

    let answer = finish_payload(begin_return_results(pending.question_id).unwrap(), &[]);
    server_end.write_all(&answer.unwrap()).unwrap();

    assert!(pending.poll_for(PATIENCE).unwrap().is_some());
    let taken_twice = pending.poll_for(PATIENCE).unwrap_err();
    assert_eq!(
        taken_twice.to_string(),
        "protocol: the answer was already taken"
    );
}

/// Nobody has to close a client: the server sees it leave when the last of its handles goes.
#[test]
fn derived_a_client_let_go_closes_its_socket() {
    let (client, mut server_end) = client_and_server_end();

    drop(client);

    assert_eq!(server_end.read(&mut [0; 1]).unwrap(), 0);
}

/// A client without its reader: the call that comes first after the end then sees it in its write.
fn client_without_a_reader() -> (Arc<ClientConnection>, UnixStream) {
    let (server_end, client_end) = UnixStream::pair().unwrap();
    let client = Arc::new(ClientConnection {
        writer: Mutex::new(Some(SocketWriter::new(client_end))),
        state: Mutex::new(ClientState::default()),
        patience: Mutex::new(None),
    });
    (client, server_end)
}

const SERVER_HAS_LEFT: &str = "disconnected: the server closed the connection";

#[test]
fn breaking_a_question_that_cannot_leave_is_disconnected() {
    let (client, server_end) = client_without_a_reader();
    drop(server_end);

    let refusal = client.bootstrap().unwrap_err();

    assert_eq!(refusal.to_string(), SERVER_HAS_LEFT);
}

/// macOS refuses to give a time to a socket whose other end has left: it is the end that is told, not that refusal.
#[test]
fn breaking_a_patience_does_not_hide_that_the_server_has_left() {
    let (client, server_end) = client_without_a_reader();
    drop(server_end);
    client.set_patience(Some(PATIENCE));
    assert_eq!(client.bootstrap().unwrap_err().to_string(), SERVER_HAS_LEFT);

    let (patient_client, its_server_end) = client_without_a_reader();
    patient_client.set_patience(Some(PATIENCE));
    patient_client.bootstrap().unwrap();
    drop(its_server_end);
    for patience in [Some(PATIENCE), Some(NOT_LONG), None] {
        patient_client.set_patience(patience);
        let refusal = patient_client.bootstrap().unwrap_err();
        assert_eq!(refusal.to_string(), SERVER_HAS_LEFT, "{patience:?}");
    }
}

/// What a log shows of each object: its name and its number, never what it carries.
#[test]
fn derived_each_object_prints_its_name() {
    let (client, mut server_end) = client_and_server_end();
    let mut pending = client.bootstrap().unwrap();
    let imported = RemoteCapability {
        connection: Arc::clone(&client),
        reference: Reference::Imported(client.import(IMPORT)),
    };
    let answer = finish_payload(begin_return_results(pending.question_id).unwrap(), &[]);
    server_end.write_all(&answer.unwrap()).unwrap();
    let response = pending.poll_for(PATIENCE).unwrap().unwrap();

    assert_eq!(format!("{client:?}"), "ClientConnection { .. }");
    assert_eq!(format!("{pending:?}"), "PendingCall(0)");
    assert_eq!(format!("{imported:?}"), "RemoteCapability(import 5)");
    let promised = format!("{:?}", pending.pipelined(&[0]));
    assert!(
        promised.starts_with("RemoteCapability(promised "),
        "{promised}"
    );
    assert_eq!(format!("{response:?}"), "Response { capabilities: 0, .. }");
    let params = ParamsBuilder {
        connection: Arc::clone(&client),
        outgoing: begin_return_results(1).unwrap(),
        named: Vec::new(),
        capabilities: Vec::new(),
    };
    assert_eq!(format!("{params:?}"), "ParamsBuilder { .. }");
}

/// Answers the question that `next_message` gives, with a text of `text_bytes` and `capabilities`.
fn answer_question(
    server_end: &mut UnixStream,
    question_id: u32,
    text_bytes: usize,
    capabilities: &[CapDescriptor],
) {
    let mut results = begin_return_results(question_id).unwrap();
    let root =
        results
            .builder
            .init_struct(results.payload, payload::CONTENT, StructSize::new(0, 1));
    let text = "a".repeat(text_bytes);
    results
        .builder
        .set_text(root.unwrap(), PointerField::new(0), &text)
        .unwrap();
    let frame = finish_payload(results, capabilities).unwrap();
    server_end.write_all(&frame).unwrap();
}

/// The question that the next message finishes; `None` for another message.
fn finished_question(server_end: &mut UnixStream) -> Option<u32> {
    let message = next_message(server_end);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let RpcMessage::Finish { question_id, .. } = decode_message(&reader).unwrap() else {
        return None;
    };
    Some(question_id)
}

/// The server hears that a short answer was taken with the message that follows, before it, and not alone.
#[test]
fn passing_the_end_of_a_short_answer_leaves_with_the_next_question() {
    let (client, mut server_end) = client_and_server_end();
    let mut short = client.bootstrap().unwrap();
    assert_eq!(finished_question(&mut server_end), None);
    answer_question(&mut server_end, short.question_id, 10, &[]);
    assert!(short.poll_for(PATIENCE).unwrap().is_some());

    server_end.set_read_timeout(Some(NOT_LONG)).unwrap();
    let nothing_alone = server_end.read(&mut [0; 1]).unwrap_err();
    assert!(is_out_of_time(&nothing_alone), "{nothing_alone}");

    server_end.set_read_timeout(Some(PATIENCE)).unwrap();
    let _next = client.bootstrap().unwrap();
    assert_eq!(finished_question(&mut server_end), Some(short.question_id));
    assert_eq!(finished_question(&mut server_end), None);
}

/// An answer that keeps an object of the server, or many of its bytes, is finished at once.
#[test]
fn neutral_the_end_of_a_heavy_answer_does_not_wait() {
    let object = [CapDescriptor::SenderHosted(IMPORT)];
    let heavy_answers: [(usize, &[CapDescriptor]); 2] =
        [(10, &object), (LIGHT_ANSWER_WORDS * WORD_BYTES, &[])];
    for (text_bytes, capabilities) in heavy_answers {
        let (client, mut server_end) = client_and_server_end();
        let mut heavy = client.bootstrap().unwrap();
        assert_eq!(finished_question(&mut server_end), None);
        answer_question(&mut server_end, heavy.question_id, text_bytes, capabilities);

        let _kept = heavy.poll_for(PATIENCE).unwrap().unwrap();

        assert_eq!(finished_question(&mut server_end), Some(heavy.question_id));
    }
}

/// A write that fails for another reason than time or the end of the server: a part of the question may have left, and what
/// would follow it would be read as its rest. The connection is over, and says why.
#[test]
fn breaking_a_question_that_cannot_be_written_ends_the_connection() {
    // The end of a pipe that only reads, in the place of the socket: a write to it is refused.
    let (reading_end, _writing_end) = io::pipe().unwrap();
    let refusing = SocketWriter::new(UnixStream::from(OwnedFd::from(reading_end)));
    let connection = Arc::new(ClientConnection {
        writer: Mutex::new(Some(refusing)),
        state: Mutex::default(),
        patience: Mutex::new(None),
    });

    let first = connection.bootstrap().unwrap_err();
    let next = connection.bootstrap().unwrap_err();

    let ClientError::Socket(reason) = first else {
        unreachable!("{first}");
    };
    assert_eq!(
        next.to_string(),
        format!("disconnected: a message could not be written: {reason}")
    );
}
