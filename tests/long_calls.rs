// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Methods that wait, on a thread of their own, and messages that no reader would take.

#![allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]

use std::os::unix::net::UnixStream;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::{ClientConnection, ClientError, RemoteCapability};
use bitcoin2050_ipc::rpc::server::{Capability, IncomingCall, ServerSettings, serve_connection};
use bitcoin2050_ipc::schema::{Execution, InterfaceId, Method};
use bitcoin2050_ipc::wire::{DataField, PointerField, StructSize, WireError};

const DOORS: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0002);
/// Waits until the door opens, or until its client leaves.
const WAIT: Method = method(0, "wait", Execution::OnItsOwnThread);
const OPEN: Method = method(1, "open", Execution::OnEventLoop);
/// Answers with as many bytes as it is asked for.
const GIVE: Method = method(2, "give", Execution::OnEventLoop);
/// Have a mistake in them.
const FAIL_APART: Method = method(3, "fail_apart", Execution::OnItsOwnThread);
const FAIL_AT_ONCE: Method = method(4, "fail_at_once", Execution::OnEventLoop);
const A_NUMBER_AND_BYTES: StructSize = StructSize::new(1, 1);
const NUMBER: DataField<u64> = DataField::new(0, 0);
const BYTES: PointerField = PointerField::new(0);
/// Longer than anything here takes, on a machine that does much else.
const PATIENCE: Duration = Duration::from_secs(20);
/// What a reader takes at most, in bytes.
const MOST_BYTES: usize = 64 << 20;

const fn method(ordinal: u16, name: &'static str, execution: Execution) -> Method {
    Method {
        interface: DOORS,
        ordinal,
        name,
        execution,
    }
}

#[derive(Default)]
struct Door {
    is_open: Mutex<bool>,
    changed: Condvar,
}

/// What became of a call that waited.
#[derive(Debug, PartialEq, Eq)]
enum WaitEnd {
    Opened,
    ClientLeft,
}

struct Server {
    door: Arc<Door>,
    wait_started: Sender<()>,
    wait_ended: Sender<WaitEnd>,
}

impl Server {
    fn wait(&self, call: &IncomingCall<'_>) -> WaitEnd {
        let door = Arc::clone(&self.door);
        call.cancellation().add_waker(Arc::new(move || {
            let _held = door.is_open.lock().unwrap();
            door.changed.notify_all();
        }));
        self.wait_started.send(()).unwrap();
        let mut is_open = self.door.is_open.lock().unwrap();
        while !*is_open {
            if call.cancellation().is_canceled() {
                return WaitEnd::ClientLeft;
            }
            is_open = self.door.changed.wait(is_open).unwrap();
        }
        WaitEnd::Opened
    }
}

impl Capability for Server {
    fn interface(&self) -> InterfaceId {
        DOORS
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        let mut methods = [WAIT, OPEN, GIVE, FAIL_APART, FAIL_AT_ONCE].into_iter();
        methods.find(|method| method.ordinal == ordinal)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        if call.method() == WAIT {
            let end = self.wait(call);
            self.wait_ended.send(end).unwrap();
        }
        if call.method() == OPEN {
            *self.door.is_open.lock().unwrap() = true;
            self.door.changed.notify_all();
        }
        if [FAIL_APART, FAIL_AT_ONCE].contains(&call.method()) {
            let nothing: [u8; 0] = [];
            let first = usize::try_from(call.params().get(NUMBER)).unwrap();
            assert_eq!(nothing[first], 0, "there is no first of nothing");
        }
        let root = call.results().init_root(A_NUMBER_AND_BYTES)?;
        if call.method() == GIVE {
            let byte_count = usize::try_from(call.params().get(NUMBER)).unwrap();
            call.results().set_data(root, BYTES, &vec![7; byte_count])?;
        }
        Ok(())
    }
}

struct Doors {
    connection: Arc<ClientConnection>,
    server: RemoteCapability,
    wait_started: Receiver<()>,
    wait_ended: Receiver<WaitEnd>,
}

fn doors() -> Doors {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let (started_sender, wait_started) = channel();
    let (ended_sender, wait_ended) = channel();
    let doors_served = Server {
        door: Arc::default(),
        wait_started: started_sender,
        wait_ended: ended_sender,
    };
    std::thread::spawn(move || {
        serve_connection(theirs, Arc::new(doors_served), ServerSettings::new("doors")).ok()
    });
    let connection = ClientConnection::over(ours).unwrap();
    let bootstrap = connection.bootstrap().unwrap().wait().unwrap();
    let server = bootstrap.content_capability().unwrap().unwrap();
    Doors {
        connection,
        server,
        wait_started,
        wait_ended,
    }
}

fn ask(server: &RemoteCapability, method: Method, number: u64) -> Result<usize, ClientError> {
    let response = server.call(method, |params| {
        let root = params.init_root(A_NUMBER_AND_BYTES)?;
        params.set(root, NUMBER, number)
    })?;
    response.read(|results| Ok(results.pointer(BYTES).data()?.unwrap_or_default().len()))
}

/// The call that opens the door is heard while another waits for it, on the same connection.
#[test]
fn passing_a_call_that_waits_leaves_the_others_their_turn() {
    let doors = doors();
    let waiting = doors.server.send(WAIT, |_| Ok(())).unwrap();
    doors.wait_started.recv_timeout(PATIENCE).unwrap();
    ask(&doors.server, OPEN, 0).unwrap();
    waiting.wait_for(PATIENCE).unwrap();
    let end = doors.wait_ended.recv_timeout(PATIENCE).unwrap();
    assert_eq!(end, WaitEnd::Opened);
}

#[test]
fn breaking_a_client_that_gives_up_ends_the_call_that_waits() {
    let doors = doors();
    let waiting = doors.server.send(WAIT, |_| Ok(())).unwrap();
    doors.wait_started.recv_timeout(PATIENCE).unwrap();
    let given_up = waiting.wait_for(Duration::from_millis(10));
    assert!(matches!(given_up, Err(ClientError::TimedOut)));
    let end = doors.wait_ended.recv_timeout(PATIENCE).unwrap();
    assert_eq!(end, WaitEnd::ClientLeft);
    // The connection serves the next one.
    assert_eq!(ask(&doors.server, GIVE, 3).unwrap(), 3);
}

#[test]
fn breaking_a_connection_that_closes_ends_the_call_that_waits() {
    let doors = doors();
    let waiting = doors.server.send(WAIT, |_| Ok(())).unwrap();
    doors.wait_started.recv_timeout(PATIENCE).unwrap();
    doors.connection.close();
    let end = doors.wait_ended.recv_timeout(PATIENCE).unwrap();
    assert_eq!(end, WaitEnd::ClientLeft);
    // The call that waited, and one made since: the server is not the one that closed.
    let ours = "disconnected: the connection was closed on this side";
    assert_eq!(waiting.wait().map(drop).unwrap_err().to_string(), ours);
    assert_eq!(ask(&doors.server, GIVE, 1).unwrap_err().to_string(), ours);
}

#[test]
fn inverse_a_server_that_closes_is_named() {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let connection = ClientConnection::over(ours).unwrap();
    let waiting = connection.bootstrap().unwrap();

    drop(theirs);

    assert_eq!(
        waiting.wait().map(drop).unwrap_err().to_string(),
        "disconnected: the server closed the connection"
    );
}

/// Each call has its thread, and ends it: more calls than the threads allowed pass, one after the other.
#[test]
fn derived_the_threads_of_ended_calls_are_given_back() {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let (started_sender, _wait_started) = channel();
    let (ended_sender, _wait_ended) = channel();
    let door = Arc::new(Door::default());
    *door.is_open.lock().unwrap() = true;
    let doors_served = Server {
        door,
        wait_started: started_sender,
        wait_ended: ended_sender,
    };
    let settings = ServerSettings {
        max_threads_per_connection: 2,
        ..ServerSettings::new("doors")
    };
    std::thread::spawn(move || serve_connection(theirs, Arc::new(doors_served), settings).ok());
    let connection = ClientConnection::over(ours).unwrap();
    let bootstrap = connection.bootstrap().unwrap().wait().unwrap();
    let server = bootstrap.content_capability().unwrap().unwrap();
    for _ in 0..50 {
        server.call(WAIT, |_| Ok(())).unwrap();
    }
}

/// Its caller is told, wherever the method runs, and the others go on. On a thread of its own, it was waited for without end.
#[test]
fn breaking_a_method_that_panics_answers_its_caller() {
    let doors = doors();
    for method in [FAIL_APART, FAIL_AT_ONCE, FAIL_APART] {
        let failing = doors
            .server
            .send(method, |params| {
                params.init_root(A_NUMBER_AND_BYTES).map(drop)
            })
            .unwrap();
        let Err(ClientError::Remote(exception)) = failing.wait_for(PATIENCE) else {
            unreachable!("the caller of {} has no answer", method.name);
        };
        let expected = format!(
            "the method {} stopped before its answer: it panicked",
            method.name
        );
        assert_eq!(exception.reason, expected);
        assert_eq!(ask(&doors.server, GIVE, 3).unwrap(), 3);
    }
}

/// The message is refused where it is made, with the reason, and the connection goes on: sent all the same, it
/// closed the connection on a broken pipe.
#[test]
fn breaking_a_question_above_what_a_reader_takes_is_refused_before_it_leaves() {
    let doors = doors();
    let content = vec![1; MOST_BYTES];
    let refusal = doors
        .server
        .call(GIVE, |params| {
            let root = params.init_root(A_NUMBER_AND_BYTES)?;
            params.set_data(root, BYTES, &content)
        })
        .map(drop)
        .unwrap_err();
    assert!(
        matches!(
            refusal,
            ClientError::Wire(WireError::MessageTooLargeToWrite)
        ),
        "{refusal}"
    );
    assert_eq!(ask(&doors.server, GIVE, 3).unwrap(), 3);
}

#[test]
fn inverse_an_answer_above_what_a_reader_takes_is_an_exception() {
    let doors = doors();
    let refusal = ask(&doors.server, GIVE, MOST_BYTES as u64).unwrap_err();
    let ClientError::Remote(exception) = &refusal else {
        unreachable!("{refusal}");
    };
    assert_eq!(
        exception.reason,
        "message too large: a reader takes 64 MiB at most"
    );
    assert_eq!(ask(&doors.server, GIVE, 3).unwrap(), 3);
}

/// The last word of an answer is the count of its capabilities. One that has no room left for it is refused like the
/// others, and the connection goes on.
#[test]
fn derived_an_answer_of_any_size_ends_no_more_than_its_call() {
    let doors = doors();
    let mut largest = 0;
    for byte_count in (MOST_BYTES - 104..MOST_BYTES - 64).step_by(8) {
        match ask(&doors.server, GIVE, byte_count as u64) {
            Ok(received) => {
                assert_eq!(received, byte_count);
                largest = byte_count;
            }
            Err(ClientError::Remote(exception)) => assert_eq!(
                exception.reason,
                "message too large: a reader takes 64 MiB at most"
            ),
            Err(lost) => unreachable!("{byte_count}: {lost}"),
        }
    }
    assert_eq!(largest, MOST_BYTES - 88);
}

#[test]
fn neutral_a_message_just_below_the_limit_passes() {
    let doors = doors();
    let byte_count = MOST_BYTES - 1_024;
    let received = ask(&doors.server, GIVE, byte_count as u64).unwrap();
    assert_eq!(received, byte_count);
}

/// Deaf to its cancellation, as a long calculation is: it ends when the door says so.
struct Calculation {
    door: Mutex<Receiver<()>>,
    begun: Sender<()>,
}

impl Capability for Calculation {
    fn interface(&self) -> InterfaceId {
        DOORS
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        (ordinal == WAIT.ordinal).then_some(WAIT)
    }

    fn call(&self, _call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        self.begun.send(()).unwrap();
        self.door.lock().unwrap().recv_timeout(PATIENCE).unwrap();
        Ok(())
    }
}

/// Given up, the first call still runs. With one thread allowed, a second one is refused until it ends: whoever asks and
/// gives up does not make as many threads as it likes.
#[test]
fn breaking_a_call_given_up_keeps_its_thread_until_it_ends() {
    const NO_THREAD_LEFT: &str =
        "remote exception, failed: too many threads on this connection (at most 1)";
    let (ours, theirs) = UnixStream::pair().unwrap();
    let (open, door) = channel();
    let (begun, has_begun) = channel();
    let calculation = Calculation {
        door: Mutex::new(door),
        begun,
    };
    let settings = ServerSettings {
        max_threads_per_connection: 1,
        ..ServerSettings::new("slow")
    };
    std::thread::spawn(move || serve_connection(theirs, Arc::new(calculation), settings).ok());
    let connection = ClientConnection::over(ours).unwrap();
    let bootstrap = connection.bootstrap().unwrap().wait().unwrap();
    let server = bootstrap.content_capability().unwrap().unwrap();
    let first = server.send(WAIT, |_| Ok(())).unwrap();
    has_begun.recv_timeout(PATIENCE).unwrap();
    drop(first);

    let refused = server.call(WAIT, |_| Ok(())).map(drop).unwrap_err();

    assert_eq!(refused.to_string(), NO_THREAD_LEFT);
    open.send(()).unwrap();
    open.send(()).unwrap();
    // The thread is given back soon after its call has ended.
    let start = Instant::now();
    while let Err(refusal) = server.call(WAIT, |_| Ok(())).map(drop) {
        assert_eq!(refusal.to_string(), NO_THREAD_LEFT);
        assert!(start.elapsed() < PATIENCE, "the thread is never given back");
        std::thread::sleep(Duration::from_millis(5));
    }
}
