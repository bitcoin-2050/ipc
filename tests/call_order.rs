// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The calls of a connection are taken one at a time, in the order the client sent them,
//! whichever thread takes them. `rpc.capnp`: "calls made on the same capability are delivered
//! in the order they were made"; libmultiprocess holds it by its single event loop.

use std::io::Write;
use std::os::unix::net::UnixStream;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use bitcoin2050_ipc::rpc::protocol::{
    CapDescriptor, ExceptionInfo, MessageTarget, PromisedAnswer, ReturnOutcome, RpcMessage,
    begin_call, decode_message, encode_bootstrap, encode_finish, encode_release, finish_payload,
    payload,
};
use bitcoin2050_ipc::rpc::server::{
    Capability, ConnectionEnd, IncomingCall, METHOD_NOT_IMPLEMENTED, ServerSettings,
    serve_connection,
};
use bitcoin2050_ipc::schema::init::{CONSTRUCT, INIT, MAKE_MINING, construct_struct};
use bitcoin2050_ipc::schema::proxy::{MAKE_POOL, THREAD_MAP, make_pool_params};
use bitcoin2050_ipc::schema::{InterfaceId, Method};
use bitcoin2050_ipc::wire::frame::read_message;
use bitcoin2050_ipc::wire::reader::MessageReader;
use bitcoin2050_ipc::wire::{ReadLimits, StructSize, WireError};

const BOOTSTRAP_QUESTION: u32 = 0;
const CONSTRUCT_QUESTION: u32 = 1;
const POOL_QUESTION: u32 = 2;
/// The call that waits until the test lets it end; its result is another `Init`.
const WAITING_QUESTION: u32 = 3;
/// The calls sent while it waits, on its result.
const FIRST_QUEUED: u32 = 10;
const SECOND_QUEUED: u32 = 11;
/// A call sent after its answer came.
const LATE_QUESTION: u32 = 12;
/// Answered at once: what was sent before it was then read.
const MARKER_QUESTION: u32 = 20;
/// The bootstrap capability is the connection's first export, and the thread map its second.
const INIT_EXPORT: u32 = 0;
const THREAD_MAP_EXPORT: u32 = 1;
/// The capability the waiting call returns.
const RETURNED_EXPORT: u32 = 2;
/// How long the first queued call stays in the server: far more than the reader needs to
/// take a message.
const STAY_OF_THE_FIRST_CALL: Duration = Duration::from_millis(300);
/// How long the test waits for what must come.
const PATIENCE: Duration = Duration::from_secs(30);
const ONE_POINTER: StructSize = StructSize::new(0, 1);

/// The `Init` the waiting call returns: its first call stays a while, and each says when it
/// is over.
struct SlowFirstInit {
    calls_over: Sender<()>,
    is_first: Mutex<bool>,
    /// What the first call hears while it stays: another call over before it.
    overtaken: Mutex<Receiver<()>>,
    was_overtaken: Arc<Mutex<Option<bool>>>,
}

impl SlowFirstInit {
    fn stay_if_first(&self) {
        let is_first = std::mem::replace(&mut *self.is_first.lock().unwrap(), false);
        if !is_first {
            self.calls_over.send(()).unwrap();
            return;
        }
        let heard = self
            .overtaken
            .lock()
            .unwrap()
            .recv_timeout(STAY_OF_THE_FIRST_CALL);
        *self.was_overtaken.lock().unwrap() = Some(heard != Err(RecvTimeoutError::Timeout));
    }
}

impl Capability for SlowFirstInit {
    fn interface(&self) -> InterfaceId {
        INIT
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        self.stay_if_first();
        let results = call.results();
        results.init_root(construct_struct::SIZE).map_err(failed)?;
        Ok(())
    }
}

/// The bootstrap `Init`: `makeMining` waits for the test, then returns the other one.
struct WaitingInit {
    door: Mutex<Receiver<()>>,
    returned: Arc<dyn Capability>,
}

fn failed(error: WireError) -> ExceptionInfo {
    ExceptionInfo::failed(error.to_string())
}

impl Capability for WaitingInit {
    fn interface(&self) -> InterfaceId {
        INIT
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let method = call.method();
        let capability = if method == CONSTRUCT {
            call.thread_map()
        } else if method == MAKE_MINING {
            self.door.lock().unwrap().recv_timeout(PATIENCE).unwrap();
            Arc::clone(&self.returned)
        } else {
            return Err(ExceptionInfo::unimplemented(METHOD_NOT_IMPLEMENTED));
        };
        let results = call.results();
        let root = results.init_root(construct_struct::SIZE).map_err(failed)?;
        results
            .set_capability(root, construct_struct::THREAD_MAP, capability)
            .map_err(failed)
    }
}

/// A connection served, and what the test holds of it.
struct Played {
    client: UnixStream,
    door: Sender<()>,
    was_overtaken: Arc<Mutex<Option<bool>>>,
    served: JoinHandle<std::io::Result<ConnectionEnd>>,
}

/// A server whose client asked for the call that waits, on the connection's one thread.
fn with_a_call_that_waits() -> Played {
    let (server_end, mut client) = UnixStream::pair().unwrap();
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let (door, behind_the_door) = channel();
    let (calls_over, overtaken) = channel();
    let was_overtaken = Arc::new(Mutex::new(None));
    let init = WaitingInit {
        door: Mutex::new(behind_the_door),
        returned: Arc::new(SlowFirstInit {
            calls_over,
            is_first: Mutex::new(true),
            overtaken: Mutex::new(overtaken),
            was_overtaken: Arc::clone(&was_overtaken),
        }),
    };
    let served = std::thread::spawn(move || {
        serve_connection(server_end, Arc::new(init), ServerSettings::new("order"))
    });
    let mut frames = encode_bootstrap(BOOTSTRAP_QUESTION).unwrap();
    frames.extend(call_on(INIT_EXPORT, CONSTRUCT_QUESTION, CONSTRUCT));
    frames.extend(pool_frame());
    frames.extend(call_on(INIT_EXPORT, WAITING_QUESTION, MAKE_MINING));
    client.write_all(&frames).unwrap();
    assert_eq!(answer_to(&mut client, POOL_QUESTION), "results");
    Played {
        client,
        door,
        was_overtaken,
        served,
    }
}

fn call_frame(question: u32, target: &MessageTarget, method: Method) -> Vec<u8> {
    let mut call = begin_call(question, target, method.interface, method.ordinal).unwrap();
    let payload_slot = call.payload;
    call.builder
        .init_struct(payload_slot, payload::CONTENT, ONE_POINTER)
        .unwrap();
    finish_payload(call, &[]).unwrap()
}

fn call_on(export: u32, question: u32, method: Method) -> Vec<u8> {
    call_frame(question, &MessageTarget::ImportedCapability(export), method)
}

fn promised_result_of(question: u32) -> PromisedAnswer {
    PromisedAnswer {
        question_id: question,
        transform: vec![0],
    }
}

/// `construct`, answered where it is read, on the result of the call that waits.
fn queued_call(question: u32) -> Vec<u8> {
    let target = MessageTarget::PromisedAnswer(promised_result_of(WAITING_QUESTION));
    call_frame(question, &target, CONSTRUCT)
}

/// The frame that gives the connection a pool of one thread.
fn pool_frame() -> Vec<u8> {
    let target = MessageTarget::ImportedCapability(THREAD_MAP_EXPORT);
    let mut call = begin_call(POOL_QUESTION, &target, THREAD_MAP, MAKE_POOL.ordinal).unwrap();
    let payload_slot = call.payload;
    let params = call
        .builder
        .init_struct(payload_slot, payload::CONTENT, StructSize::new(1, 0))
        .unwrap();
    call.builder
        .set(params, make_pool_params::COUNT, 1)
        .unwrap();
    finish_payload(call, &[]).unwrap()
}

/// How `question` ended, the messages before its `Return` read and left aside.
fn answer_to(client: &mut UnixStream, question: u32) -> String {
    loop {
        let message = read_message(client, &ReadLimits::REFERENCE).unwrap();
        let Some(message) = message else {
            return "connection closed".to_owned();
        };
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        match decode_message(&reader).unwrap() {
            RpcMessage::Return(returned) if returned.answer_id == question => {
                return match returned.outcome {
                    ReturnOutcome::Results(_) => "results".to_owned(),
                    ReturnOutcome::Exception(exception) => exception.reason,
                    ReturnOutcome::Canceled => "canceled".to_owned(),
                    ReturnOutcome::Other(member) => format!("member {member}"),
                };
            }
            RpcMessage::Abort(exception) => return format!("aborted: {}", exception.reason),
            RpcMessage::Unimplemented
            | RpcMessage::Bootstrap { .. }
            | RpcMessage::Call(_)
            | RpcMessage::Return(_)
            | RpcMessage::Finish { .. }
            | RpcMessage::Resolve { .. }
            | RpcMessage::Release { .. }
            | RpcMessage::Disembargo { .. }
            | RpcMessage::Unsupported { .. } => {}
        }
    }
}

impl Played {
    /// Queues `questions` on the result of the call that waits, and returns once the server
    /// has read them: a later call is then served while another thread takes them.
    fn queue(&mut self, questions: &[u32]) {
        let mut frames = Vec::new();
        for question in questions {
            frames.extend(queued_call(*question));
        }
        frames.extend(call_on(INIT_EXPORT, MARKER_QUESTION, CONSTRUCT));
        self.client.write_all(&frames).unwrap();
        assert_eq!(answer_to(&mut self.client, MARKER_QUESTION), "results");
    }

    fn end(self) -> (Option<bool>, ConnectionEnd) {
        drop(self.client);
        let end = self.served.join().unwrap().unwrap();
        let was_overtaken = *self.was_overtaken.lock().unwrap();
        (was_overtaken, end)
    }
}

/// A call read while another thread takes those queued before it does not pass them.
#[test]
fn breaking_a_call_that_comes_while_the_queued_ones_are_taken_does_not_pass_them() {
    let mut played = with_a_call_that_waits();
    played.queue(&[FIRST_QUEUED]);
    played.door.send(()).unwrap();
    assert_eq!(answer_to(&mut played.client, WAITING_QUESTION), "results");

    played
        .client
        .write_all(&queued_call(LATE_QUESTION))
        .unwrap();
    let late_answer = answer_to(&mut played.client, LATE_QUESTION);

    assert_eq!(late_answer, "results");
    assert_eq!(played.end(), (Some(false), ConnectionEnd::ClosedByClient));
}

/// The same call made on the capability itself, which the client knows by then.
#[test]
fn inverse_a_call_on_the_capability_returned_does_not_pass_the_queued_ones_either() {
    let mut played = with_a_call_that_waits();
    played.queue(&[FIRST_QUEUED]);
    played.door.send(()).unwrap();
    assert_eq!(answer_to(&mut played.client, WAITING_QUESTION), "results");

    let direct_call = call_on(RETURNED_EXPORT, LATE_QUESTION, CONSTRUCT);
    played.client.write_all(&direct_call).unwrap();
    let late_answer = answer_to(&mut played.client, LATE_QUESTION);

    assert_eq!(late_answer, "results");
    assert_eq!(played.end(), (Some(false), ConnectionEnd::ClosedByClient));
}

/// A client sends `Finish` for a question as soon as its answer comes, as Cap'n Proto's
/// does: the calls queued on that answer are served all the same, and the connection stays.
#[test]
fn neutral_an_answer_finished_at_once_leaves_the_calls_queued_on_it_served() {
    let mut played = with_a_call_that_waits();
    played.queue(&[FIRST_QUEUED, SECOND_QUEUED]);
    played.door.send(()).unwrap();
    assert_eq!(answer_to(&mut played.client, WAITING_QUESTION), "results");

    let finish = encode_finish(WAITING_QUESTION, true).unwrap();
    played.client.write_all(&finish).unwrap();
    let second_answer = answer_to(&mut played.client, SECOND_QUEUED);

    assert_eq!(second_answer, "results");
    assert_eq!(played.end(), (Some(false), ConnectionEnd::ClosedByClient));
}

/// A call holds its target from the moment it is read: the client may let go of it while a
/// capability among the call's parameters is still to come.
#[test]
fn derived_a_call_keeps_its_target_while_a_parameter_of_it_is_awaited() {
    let mut played = with_a_call_that_waits();
    let mut call = begin_call(
        FIRST_QUEUED,
        &MessageTarget::ImportedCapability(THREAD_MAP_EXPORT),
        THREAD_MAP,
        MAKE_POOL.ordinal,
    )
    .unwrap();
    let payload_slot = call.payload;
    call.builder
        .init_struct(payload_slot, payload::CONTENT, StructSize::new(1, 0))
        .unwrap();
    let awaited = CapDescriptor::ReceiverAnswer(promised_result_of(WAITING_QUESTION));
    let mut frames = finish_payload(call, &[awaited]).unwrap();
    frames.extend(encode_release(THREAD_MAP_EXPORT, 1).unwrap());
    // Answered where it is read: the release was then taken.
    frames.extend(call_on(INIT_EXPORT, SECOND_QUEUED, CONSTRUCT));
    played.client.write_all(&frames).unwrap();
    assert_eq!(answer_to(&mut played.client, SECOND_QUEUED), "results");

    played.door.send(()).unwrap();
    let answer = answer_to(&mut played.client, FIRST_QUEUED);

    assert!(answer.contains("pool"), "{answer}");
    assert_eq!(played.end(), (None, ConnectionEnd::ClosedByClient));
}

/// A call whose parameters are no struct fails alone, whether its method runs where it is
/// read or on a server thread: the connection stays.
#[test]
fn breaking_a_call_without_a_struct_of_parameters_fails_alone_on_every_path() {
    let mut played = with_a_call_that_waits();
    for (question, method) in [(FIRST_QUEUED, CONSTRUCT), (SECOND_QUEUED, MAKE_MINING)] {
        let target = MessageTarget::ImportedCapability(INIT_EXPORT);
        let mut call = begin_call(question, &target, method.interface, method.ordinal).unwrap();
        let payload_slot = call.payload;
        call.builder
            .set_text(payload_slot, payload::CONTENT, "not a struct")
            .unwrap();
        let frame = finish_payload(call, &[]).unwrap();
        played.client.write_all(&frame).unwrap();

        assert_eq!(
            answer_to(&mut played.client, question),
            "the call's message: expected a Struct pointer, found a List pointer"
        );
    }
    played.door.send(()).unwrap();
    assert_eq!(answer_to(&mut played.client, WAITING_QUESTION), "results");
    assert_eq!(played.end(), (None, ConnectionEnd::ClosedByClient));
}

/// The calls queued and those that come later are all served, each once.
#[test]
fn passing_the_calls_queued_and_those_after_them_are_all_served() {
    let mut played = with_a_call_that_waits();
    played.queue(&[FIRST_QUEUED, SECOND_QUEUED]);
    played.door.send(()).unwrap();
    for question in [WAITING_QUESTION, FIRST_QUEUED, SECOND_QUEUED] {
        assert_eq!(answer_to(&mut played.client, question), "results");
    }

    let direct_call = call_on(RETURNED_EXPORT, LATE_QUESTION, CONSTRUCT);
    played.client.write_all(&direct_call).unwrap();

    assert_eq!(answer_to(&mut played.client, LATE_QUESTION), "results");
    assert_eq!(played.end().1, ConnectionEnd::ClosedByClient);
}
