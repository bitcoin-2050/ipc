// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Calls behind a call that waits, in chains as long as a client likes, and threads made one
//! after the other: neither ends the server, nor fills it.

use std::io::Write;
use std::os::unix::net::UnixStream;
use std::process::Command;
use std::sync::{Arc, Condvar, Mutex};

use bitcoin2050_ipc::node_client::{ConnectStyle, NodeConnection};
use bitcoin2050_ipc::rpc::protocol::{
    ExceptionInfo, MessageTarget, PromisedAnswer, ReturnOutcome, RpcMessage, begin_call,
    decode_message, encode_bootstrap, encode_finish, finish_payload, payload,
};
use bitcoin2050_ipc::rpc::server::{
    Capability, IncomingCall, METHOD_NOT_IMPLEMENTED, ServerSettings, serve_connection,
};
use bitcoin2050_ipc::schema::init::{CONSTRUCT, INIT, MAKE_MINING, construct_struct};
use bitcoin2050_ipc::schema::mining::{GET_TIP, MINING};
use bitcoin2050_ipc::schema::proxy::{MAKE_POOL, THREAD_MAP, make_pool_params};
use bitcoin2050_ipc::schema::{InterfaceId, Method};
use bitcoin2050_ipc::wire::frame::read_message;
use bitcoin2050_ipc::wire::reader::MessageReader;
use bitcoin2050_ipc::wire::{ReadLimits, StructSize};

/// Set in the process that serves the long chain, which may not survive it.
const CHAIN_CHILD_VARIABLE: &str = "IPC_TEST_CHAIN_CHILD";
/// Calls each addressed to the result of the one before.
const CHAIN_LENGTH: u32 = 100_000;
/// The first questions of the connection.
const BOOTSTRAP_QUESTION: u32 = 0;
const CONSTRUCT_QUESTION: u32 = 1;
const POOL_QUESTION: u32 = 2;
const WAITING_QUESTION: u32 = 3;
const FIRST_CHAINED_QUESTION: u32 = 4;
/// The bootstrap capability is the connection's first export.
const INIT_EXPORT: u32 = 0;

/// Refused at once.
const UNKNOWN_METHOD: Method = Method {
    ordinal: 99,
    ..CONSTRUCT
};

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

/// An `Init` whose `makeMining` waits for the gate, then fails, as that of a node
/// stopped while its chain loads.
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
            let failed =
                |error: bitcoin2050_ipc::wire::WireError| ExceptionInfo::failed(error.to_string());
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

/// The frame of a call of `method` on `target`, its parameters a struct of `size` filled
/// with nothing.
fn call_frame(question: u32, target: &MessageTarget, method: Method, size: StructSize) -> Vec<u8> {
    let mut call = begin_call(question, target, method.interface, method.ordinal).unwrap();
    let payload_slot = call.payload;
    call.builder
        .init_struct(payload_slot, payload::CONTENT, size)
        .unwrap();
    finish_payload(call, &[]).unwrap()
}

/// The first capability of the results of `question`.
fn result_of(question: u32) -> MessageTarget {
    MessageTarget::PromisedAnswer(PromisedAnswer {
        question_id: question,
        transform: vec![0],
    })
}

/// The frame that gives the connection a pool of one thread.
fn pool_frame() -> Vec<u8> {
    let mut call = begin_call(
        POOL_QUESTION,
        &result_of(CONSTRUCT_QUESTION),
        THREAD_MAP,
        MAKE_POOL.ordinal,
    )
    .unwrap();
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

/// Reads the server's messages until the `Return` of `question`.
fn read_until_return_of(stream: &mut UnixStream, question: u32) {
    loop {
        // `None`: the server closed the connection.
        let message = read_message(stream, &ReadLimits::REFERENCE)
            .unwrap()
            .unwrap();
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        let decoded = decode_message(&reader).unwrap();
        if let RpcMessage::Return(returned) = &decoded
            && returned.answer_id == question
        {
            return;
        }
        assert!(
            !matches!(decoded, RpcMessage::Abort(_)),
            "the server aborted: {decoded:?}"
        );
    }
}

/// Queues [`CHAIN_LENGTH`] calls behind one that waits, then lets that one end.
fn serve_a_long_chain() {
    let (server_end, mut client_end) = UnixStream::pair().unwrap();
    let gate = Arc::new(Gate::default());
    let init = GatedInit {
        gate: Arc::clone(&gate),
    };
    let served = std::thread::spawn(move || {
        serve_connection(server_end, Arc::new(init), ServerSettings::new("server"))
    });
    let init_target = MessageTarget::ImportedCapability(INIT_EXPORT);
    let one_pointer = StructSize::new(0, 1);
    let mut frames = encode_bootstrap(BOOTSTRAP_QUESTION).unwrap();
    frames.extend(call_frame(
        CONSTRUCT_QUESTION,
        &init_target,
        CONSTRUCT,
        one_pointer,
    ));
    frames.extend(pool_frame());
    frames.extend(call_frame(
        WAITING_QUESTION,
        &init_target,
        MAKE_MINING,
        one_pointer,
    ));
    let last_chained = FIRST_CHAINED_QUESTION + CHAIN_LENGTH - 1;
    assert_eq!(GET_TIP.interface, MINING);
    for question in FIRST_CHAINED_QUESTION..=last_chained {
        frames.extend(call_frame(
            question,
            &result_of(question - 1),
            GET_TIP,
            StructSize::new(0, 0),
        ));
    }
    // Answered at once, so that every call before it was taken when its answer comes.
    let marker_question = last_chained + 1;
    frames.extend(call_frame(
        marker_question,
        &init_target,
        UNKNOWN_METHOD,
        one_pointer,
    ));
    let mut writing_end = client_end.try_clone().unwrap();
    let writer = std::thread::spawn(move || writing_end.write_all(&frames));

    read_until_return_of(&mut client_end, marker_question);
    writer.join().unwrap().unwrap();
    gate.open();
    read_until_return_of(&mut client_end, last_chained);
    drop(client_end);
    served.join().unwrap().unwrap();
}

/// A client may address a call to the result of a call still running, and so on: when
/// the first ends, each of the others is answered, and the process that serves them is
/// still there. The test runs itself in another process, whose end it watches.
#[test]
fn breaking_a_long_chain_of_calls_does_not_end_the_process_that_serves_it() {
    const TEST_NAME: &str =
        "breaking_a_long_chain_of_calls_does_not_end_the_process_that_serves_it";
    if std::env::var_os(CHAIN_CHILD_VARIABLE).is_some() {
        serve_a_long_chain();
        return;
    }

    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST_NAME, "--include-ignored", "--nocapture"])
        .env(CHAIN_CHILD_VARIABLE, "1")
        .output()
        .unwrap();

    assert!(
        child.status.success(),
        "{}: {}",
        child.status,
        String::from_utf8_lossy(&child.stderr)
    );
}

/// The bound is of the threads a connection has, not of those it ever had: a template
/// provider that makes and releases one thread after another is served for ever.
#[test]
fn breaking_threads_released_give_their_places_back() {
    const MOST_THREADS: usize = 8;
    const THREADS_MADE_IN_TURN: usize = 40;
    let (server_end, client_end) = UnixStream::pair().unwrap();
    let init = GatedInit {
        gate: Arc::new(Gate::default()),
    };
    let mut settings = ServerSettings::new("server");
    settings.max_threads_per_connection = MOST_THREADS;
    let served = std::thread::spawn(move || serve_connection(server_end, Arc::new(init), settings));
    let connection =
        NodeConnection::over(client_end, "client", ConnectStyle::AwaitingThreads).unwrap();

    let mut made = 0;
    let mut refusal = None;
    for index in 0..THREADS_MADE_IN_TURN {
        match connection.new_thread(&format!("downstream-{index}")) {
            Ok(thread) => {
                // Its name asked, so that the thread is known to have been there.
                connection.thread_name(&thread).unwrap();
                drop(thread);
                made += 1;
            }
            Err(error) => {
                refusal = Some(format!("{error:?}"));
                break;
            }
        }
    }
    connection.close();
    served.join().unwrap().unwrap();

    assert_eq!((made, refusal), (THREADS_MADE_IN_TURN, None));
}

/// The questions answered up to `last_question`, in the order of their answers, each with
/// how it ended.
fn answers_until(stream: &mut UnixStream, last_question: u32) -> Vec<(u32, String)> {
    let mut answers = Vec::new();
    loop {
        let message = read_message(stream, &ReadLimits::REFERENCE)
            .unwrap()
            .unwrap();
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        let RpcMessage::Return(returned) = decode_message(&reader).unwrap() else {
            continue;
        };
        let ended = match returned.outcome {
            ReturnOutcome::Results(_) => "results".to_owned(),
            ReturnOutcome::Exception(exception) => exception.reason,
            ReturnOutcome::Canceled => "canceled".to_owned(),
            ReturnOutcome::Other(member) => format!("member {member}"),
        };
        answers.push((returned.answer_id, ended));
        if returned.answer_id == last_question {
            return answers;
        }
    }
}

/// Three calls on the result of the call that waits.
const BROTHERS: [u32; 3] = [10, 11, 12];
/// A chain on the first brother, whose middle the client cancels.
const CHAIN_MIDDLE: u32 = 20;
const CHAIN_END: u32 = 21;
/// A call sent after the end of the middle, and answered at once: the server has then read all that comes before.
const MARKER: u32 = 22;
/// A call sent once the chain is over.
const AFTERWARDS: u32 = 30;

/// The frames that queue the brothers and the chain behind the call that waits, and cancel
/// the chain in its middle.
fn frames_of_a_chain_canceled_in_its_middle() -> Vec<u8> {
    let init_target = MessageTarget::ImportedCapability(INIT_EXPORT);
    let one_pointer = StructSize::new(0, 1);
    let nothing = StructSize::new(0, 0);
    let mut frames = encode_bootstrap(BOOTSTRAP_QUESTION).unwrap();
    frames.extend(call_frame(
        CONSTRUCT_QUESTION,
        &init_target,
        CONSTRUCT,
        one_pointer,
    ));
    frames.extend(pool_frame());
    frames.extend(call_frame(
        WAITING_QUESTION,
        &init_target,
        MAKE_MINING,
        one_pointer,
    ));
    let queued = [
        (BROTHERS[0], WAITING_QUESTION),
        (BROTHERS[1], WAITING_QUESTION),
        (BROTHERS[2], WAITING_QUESTION),
        (CHAIN_MIDDLE, BROTHERS[0]),
        (CHAIN_END, CHAIN_MIDDLE),
    ];
    for (question, awaited) in queued {
        frames.extend(call_frame(question, &result_of(awaited), GET_TIP, nothing));
    }
    frames.extend(encode_finish(CHAIN_MIDDLE, true).unwrap());
    frames.extend(call_frame(
        MARKER,
        &init_target,
        UNKNOWN_METHOD,
        one_pointer,
    ));
    frames
}

/// How each question of that chain ends. The call that waited fails, and its brothers with it, for they were addressed to
/// what it would have given.
fn ends_of_a_chain_canceled_in_its_middle() -> [(u32, String); 11] {
    let failed = "the gate opened on nothing";
    let given_up = "the call it was pipelined on was canceled";
    let unknown = "Method not implemented.; interfaceName = capnp/init.capnp:Init; typeId = 9815814193794562661; \
                   methodId = 99";
    [
        (BOOTSTRAP_QUESTION, "results"),
        (CONSTRUCT_QUESTION, "results"),
        (POOL_QUESTION, "results"),
        (WAITING_QUESTION, failed),
        (BROTHERS[0], failed),
        (BROTHERS[1], failed),
        (BROTHERS[2], failed),
        (CHAIN_MIDDLE, "canceled"),
        (CHAIN_END, given_up),
        (MARKER, unknown),
        (AFTERWARDS, unknown),
    ]
    .map(|(question, end)| (question, end.to_owned()))
}

/// Calls behind one that waits, one of them canceled before the wait ends: each is
/// answered once, the brothers in the order they were sent, and the connection still
/// serves.
#[test]
fn inverse_a_chain_canceled_in_its_middle_answers_every_call_once_and_in_order() {
    let (server_end, mut client_end) = UnixStream::pair().unwrap();
    let gate = Arc::new(Gate::default());
    let init = GatedInit {
        gate: Arc::clone(&gate),
    };
    let served = std::thread::spawn(move || {
        serve_connection(server_end, Arc::new(init), ServerSettings::new("server"))
    });
    client_end
        .write_all(&frames_of_a_chain_canceled_in_its_middle())
        .unwrap();
    let mut answers = answers_until(&mut client_end, MARKER);
    gate.open();
    answers.extend(answers_until(&mut client_end, BROTHERS[2]));
    let init_target = MessageTarget::ImportedCapability(INIT_EXPORT);
    let one_pointer = StructSize::new(0, 1);
    client_end
        .write_all(&call_frame(
            AFTERWARDS,
            &init_target,
            UNKNOWN_METHOD,
            one_pointer,
        ))
        .unwrap();
    answers.extend(answers_until(&mut client_end, AFTERWARDS));
    drop(client_end);
    served.join().unwrap().unwrap();

    let mut ends = answers.clone();
    ends.sort_unstable();
    assert_eq!(ends, ends_of_a_chain_canceled_in_its_middle());
    let order: Vec<u32> = answers.iter().map(|(question, _)| *question).collect();
    let mut brothers_order = order.clone();
    brothers_order.retain(|question| BROTHERS.contains(question));
    assert_eq!(brothers_order, BROTHERS, "{answers:?}");
    for question in [WAITING_QUESTION, CHAIN_MIDDLE, CHAIN_END, AFTERWARDS] {
        let times = order
            .iter()
            .filter(|answered| **answered == question)
            .count();
        assert_eq!(times, 1, "question {question}: {answers:?}");
    }
}
