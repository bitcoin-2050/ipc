// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A client that writes and never reads: the thread that has the turn of the connection waits
//! in its write, and nothing but the end of the connection may free it. Each test says that
//! this end frees every thread.

use std::io::Write;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use bitcoin2050_ipc::rpc::protocol::{
    ExceptionInfo, MessageTarget, PromisedAnswer, begin_call, encode_bootstrap, finish_payload,
    payload,
};
use bitcoin2050_ipc::rpc::server::{
    Capability, ConnectionEnd, ConnectionHandle, IncomingCall, METHOD_NOT_IMPLEMENTED,
    ServerSettings, serve_connection,
};
use bitcoin2050_ipc::schema::init::{CONSTRUCT, INIT, MAKE_MINING, construct_struct};
use bitcoin2050_ipc::schema::proxy::{MAKE_POOL, THREAD_MAP, make_pool_params};
use bitcoin2050_ipc::schema::{InterfaceId, Method};
use bitcoin2050_ipc::wire::{StructSize, WireError};

const BOOTSTRAP_QUESTION: u32 = 0;
const CONSTRUCT_QUESTION: u32 = 1;
const POOL_QUESTION: u32 = 2;
const WAITING_QUESTION: u32 = 3;
const FIRST_UNREAD_QUESTION: u32 = 10;
/// The bootstrap capability is the connection's first export.
const INIT_EXPORT: u32 = 0;
const ONE_POINTER: StructSize = StructSize::new(0, 1);
/// A write of the client that waits this long says that the server reads no more.
const WRITE_STUCK_AFTER: Duration = Duration::from_millis(500);
/// Far more questions than the buffers of a socket hold.
const MOST_UNREAD_QUESTIONS: u32 = 200_000;
/// How long the test waits for what must come.
const PATIENCE: Duration = Duration::from_secs(20);

/// A door the test opens.
#[derive(Default)]
struct Gate {
    is_open: Mutex<bool>,
    opened: Condvar,
}

impl Gate {
    fn open(&self) {
        *self.is_open.lock().unwrap() = true;
        self.opened.notify_all();
    }

    fn wait(&self) {
        let mut is_open = self.is_open.lock().unwrap();
        while !*is_open {
            is_open = self.opened.wait(is_open).unwrap();
        }
    }
}

/// An `Init` whose `makeMining`, run on a server thread, waits for the gate.
struct GatedInit {
    gate: Arc<Gate>,
}

impl Capability for GatedInit {
    fn interface(&self) -> InterfaceId {
        INIT
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let method = call.method();
        if method == CONSTRUCT {
            let thread_map = call.thread_map();
            let results = call.results();
            let failed = |error: WireError| ExceptionInfo::failed(error.to_string());
            let root = results.init_root(construct_struct::SIZE).map_err(failed)?;
            return results
                .set_capability(root, construct_struct::THREAD_MAP, thread_map)
                .map_err(failed);
        }
        if method == MAKE_MINING {
            self.gate.wait();
            return Err(ExceptionInfo::failed("the gate opened on nothing"));
        }
        Err(ExceptionInfo::unimplemented(METHOD_NOT_IMPLEMENTED))
    }
}

/// A connection being served, whose client reads nothing.
struct UnreadConnection {
    client: UnixStream,
    handle: ConnectionHandle,
    gate: Arc<Gate>,
    /// Tells how the connection ended.
    ended: Receiver<ConnectionEnd>,
}

impl UnreadConnection {
    /// The client's first calls, one of them waiting on a server thread, then calls until
    /// the server reads no more: its reader is then stuck in the write of an answer.
    fn stuck() -> UnreadConnection {
        let (server_end, client) = UnixStream::pair().unwrap();
        let handle = ConnectionHandle::for_stream(&server_end).unwrap();
        let gate = Arc::new(Gate::default());
        let init = GatedInit {
            gate: Arc::clone(&gate),
        };
        let (end_sender, ended) = channel();
        std::thread::spawn(move || {
            let end = serve_connection(server_end, Arc::new(init), ServerSettings::new("server"));
            end_sender.send(end.unwrap()).ok();
        });
        let mut connection = UnreadConnection {
            client,
            handle,
            gate,
            ended,
        };
        connection.write_until_the_server_reads_no_more();
        connection
    }

    fn write_until_the_server_reads_no_more(&mut self) {
        self.client
            .set_write_timeout(Some(WRITE_STUCK_AFTER))
            .unwrap();
        self.client.write_all(&first_frames()).unwrap();
        let refused_at_once = Method {
            ordinal: 99,
            ..CONSTRUCT
        };
        let last_question = FIRST_UNREAD_QUESTION + MOST_UNREAD_QUESTIONS;
        let is_stuck = (FIRST_UNREAD_QUESTION..last_question).any(|question| {
            let frame = call_frame(question, refused_at_once);
            self.client.write_all(&frame).is_err()
        });
        assert!(is_stuck, "the server reads for ever and keeps every answer");
        assert_eq!(self.ended.try_recv().ok(), None);
    }

    /// Whether every thread of the server let the connection's bootstrap go.
    fn is_let_go(&self) -> bool {
        let rounds = PATIENCE.as_millis() / WRITE_STUCK_AFTER.as_millis();
        for _ in 0..rounds {
            if Arc::strong_count(&self.gate) == 1 {
                return true;
            }
            std::thread::sleep(WRITE_STUCK_AFTER);
        }
        false
    }
}

/// The frame of a call of `method` on the bootstrap, its parameters empty.
fn call_frame(question: u32, method: Method) -> Vec<u8> {
    let target = MessageTarget::ImportedCapability(INIT_EXPORT);
    let mut call = begin_call(question, &target, method.interface, method.ordinal).unwrap();
    let payload_slot = call.payload;
    call.builder
        .init_struct(payload_slot, payload::CONTENT, ONE_POINTER)
        .unwrap();
    finish_payload(call, &[]).unwrap()
}

/// The bootstrap, a pool of one thread, and a call that waits on it for the gate.
fn first_frames() -> Vec<u8> {
    let mut frames = encode_bootstrap(BOOTSTRAP_QUESTION).unwrap();
    frames.extend(call_frame(CONSTRUCT_QUESTION, CONSTRUCT));
    let thread_map = MessageTarget::PromisedAnswer(PromisedAnswer {
        question_id: CONSTRUCT_QUESTION,
        transform: vec![0],
    });
    let mut pool = begin_call(POOL_QUESTION, &thread_map, THREAD_MAP, MAKE_POOL.ordinal).unwrap();
    let payload_slot = pool.payload;
    let params = pool
        .builder
        .init_struct(payload_slot, payload::CONTENT, StructSize::new(1, 0))
        .unwrap();
    pool.builder
        .set(params, make_pool_params::COUNT, 1)
        .unwrap();
    frames.extend(finish_payload(pool, &[]).unwrap());
    frames.extend(call_frame(WAITING_QUESTION, MAKE_MINING));
    frames
}

/// The server was stuck in the write of an answer: that write is what fails, and nothing else.
fn assert_ended_in_a_write(ended: &Receiver<ConnectionEnd>) {
    let end = ended.recv_timeout(PATIENCE).unwrap();
    let ConnectionEnd::Fault(reason) = &end else {
        unreachable!("{end:?}");
    };
    assert!(reason.starts_with("write: "), "{reason}");
}

#[test]
fn breaking_a_client_that_never_reads_is_let_go_when_the_server_stops() {
    let connection = UnreadConnection::stuck();
    connection.gate.open();

    connection.handle.close().unwrap();

    assert_ended_in_a_write(&connection.ended);
    assert!(connection.is_let_go());
}

/// macOS refuses to close both sides of a socket whose peer shut its own sending side.
#[test]
fn breaking_one_that_also_stopped_sending_is_let_go_too() {
    let connection = UnreadConnection::stuck();
    connection.client.shutdown(Shutdown::Write).unwrap();
    connection.gate.open();

    connection.handle.close().unwrap();

    assert_ended_in_a_write(&connection.ended);
    assert!(connection.is_let_go());
}

#[test]
fn inverse_a_client_that_leaves_without_reading_frees_every_thread() {
    let mut connection = UnreadConnection::stuck();
    connection.gate.open();

    // Its end of the socket is closed, and nothing else is: another pair takes its place here.
    let (elsewhere, _) = UnixStream::pair().unwrap();
    drop(std::mem::replace(&mut connection.client, elsewhere));

    assert_ended_in_a_write(&connection.ended);
    assert!(connection.is_let_go());
}

/// The call still running when the connection closes does not hold the connection's end;
/// its thread goes once it is over.
#[test]
fn derived_a_call_still_running_does_not_hold_the_end_of_the_connection() {
    let connection = UnreadConnection::stuck();

    connection.handle.close().unwrap();

    assert_ended_in_a_write(&connection.ended);
    connection.gate.open();
    assert!(connection.is_let_go());
}

/// Nothing closes the connection: the server waits, and says nothing of an end.
#[test]
fn neutral_a_client_slow_to_read_is_waited_for() {
    let connection = UnreadConnection::stuck();

    let end = connection.ended.recv_timeout(WRITE_STUCK_AFTER);

    assert_eq!(end, Err(RecvTimeoutError::Timeout));
}

/// The witness: a client that reads its answers sends every question.
#[test]
fn passing_a_client_that_reads_is_never_stuck() {
    let (server_end, mut client) = UnixStream::pair().unwrap();
    let init = GatedInit {
        gate: Arc::new(Gate::default()),
    };
    let served = std::thread::spawn(move || {
        serve_connection(server_end, Arc::new(init), ServerSettings::new("server"))
    });
    let mut reading_end = client.try_clone().unwrap();
    let reader = std::thread::spawn(move || std::io::copy(&mut reading_end, &mut std::io::sink()));
    client
        .write_all(&encode_bootstrap(BOOTSTRAP_QUESTION).unwrap())
        .unwrap();
    client.set_write_timeout(Some(PATIENCE)).unwrap();
    let refused_at_once = Method {
        ordinal: 99,
        ..CONSTRUCT
    };

    for question in FIRST_UNREAD_QUESTION..FIRST_UNREAD_QUESTION + MOST_UNREAD_QUESTIONS / 10 {
        client
            .write_all(&call_frame(question, refused_at_once))
            .unwrap();
    }
    client.shutdown(Shutdown::Write).unwrap();

    assert_eq!(
        served.join().unwrap().unwrap(),
        ConnectionEnd::ClosedByClient
    );
    assert!(reader.join().unwrap().unwrap() > 0);
}
