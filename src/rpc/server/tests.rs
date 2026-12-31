// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The server engine, five families, against test capabilities over a socket pair: the
//! two client styles reach a capability, protocol faults and libmultiprocess's refusals
//! give their exact errors, threads run side by side, a release frees an object, an
//! early `Finish` cancels a wait, and a call pipelined on a running call waits for it.

use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use super::*;
use crate::node_client::{ConnectStyle, CreateOptions, NodeConnection};
use crate::rpc::client::ClientError;
use crate::rpc::protocol::{
    CapDescriptor, ExceptionKind, MessageTarget, RpcMessage, begin_call, begin_return_results,
    decode_message, encode_bootstrap, finish_payload, payload,
};
use crate::schema::InterfaceId;
use crate::schema::common::block_ref;
use crate::schema::echo::{ECHO, ECHO_METHOD, echo_params};
use crate::schema::init::{
    CONSTRUCT, INIT, MAKE_ECHO, MAKE_MINING, MAKE_MINING_OLD_2, MAKE_MINING_OLD_2_ERROR,
    construct_struct,
};
use crate::schema::mining::{
    BLOCK_TEMPLATE, CREATE_NEW_BLOCK, GET_BLOCK_HEADER, GET_TIP, MINING, WAIT_TIP_CHANGED,
    get_tip_results,
};
use crate::schema::proxy::{GET_NAME, MAKE_POOL, THREAD, context, make_pool_params};
use crate::schema::{Execution, Method, context_only_params, pointer_result};
use crate::wire::builder::MessageBuilder;
use crate::wire::frame::{OwnedMessage, decode_message as decode_frame, read_message};
use crate::wire::reader::MessageReader;
use crate::wire::{DataField, PointerField, ReadLimits, StructSize, WireError};

/// Far more than a loaded machine needs for a local call.
const PATIENCE: Duration = Duration::from_secs(30);
/// How long a call that must wait is watched for not answering.
const NOT_ANSWERED_WITHIN: Duration = Duration::from_millis(150);
/// The tip the test `Mining` gives.
const TEST_TIP_HEIGHT: i32 = 7;
/// The header the test template gives.
const TEST_HEADER: [u8; 80] = [9; 80];

/// A gate the test capabilities wait on, opened by the test.
#[derive(Default)]
struct Gate {
    is_open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn open(&self) {
        *self.is_open.lock().unwrap() = true;
        self.changed.notify_all();
    }

    fn wake(&self) {
        let _guard = self.is_open.lock().unwrap();
        self.changed.notify_all();
    }

    /// Waits until open (true) or canceled (false).
    fn wait(self: &Arc<Self>, cancellation: &Arc<Cancellation>) -> bool {
        let gate = Arc::clone(self);
        cancellation.add_waker(Arc::new(move || gate.wake()));
        let mut is_open = self.is_open.lock().unwrap();
        loop {
            if *is_open {
                return true;
            }
            if cancellation.is_canceled() {
                return false;
            }
            is_open = self.changed.wait(is_open).unwrap();
        }
    }
}

/// What the test capabilities count.
#[derive(Default)]
struct Counters {
    echoes_dropped: AtomicUsize,
    waits_begun: AtomicUsize,
    waits_canceled: AtomicUsize,
}

struct TestInit {
    gate: Arc<Gate>,
    counters: Arc<Counters>,
}

struct TestEcho {
    counters: Arc<Counters>,
}

impl Drop for TestEcho {
    fn drop(&mut self) {
        self.counters.echoes_dropped.fetch_add(1, Ordering::SeqCst);
    }
}

struct TestMining {
    gate: Arc<Gate>,
    counters: Arc<Counters>,
}

struct TestTemplate;

fn failed(error: WireError) -> ExceptionInfo {
    ExceptionInfo::failed(error.to_string())
}

fn return_capability(
    call: &mut IncomingCall<'_>,
    capability: Arc<dyn Capability>,
) -> Result<(), ExceptionInfo> {
    let results = call.results();
    let root = results.init_root(pointer_result::SIZE).map_err(failed)?;
    results
        .set_capability(root, pointer_result::RESULT, capability)
        .map_err(failed)
}

impl Capability for TestInit {
    fn interface(&self) -> InterfaceId {
        INIT
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let method = call.method();
        if method == CONSTRUCT {
            let thread_map = call.thread_map();
            let results = call.results();
            let root = results.init_root(construct_struct::SIZE).map_err(failed)?;
            return results
                .set_capability(root, construct_struct::THREAD_MAP, thread_map)
                .map_err(failed);
        }
        if method == MAKE_ECHO {
            let echo = TestEcho {
                counters: Arc::clone(&self.counters),
            };
            return return_capability(call, Arc::new(echo));
        }
        if method == MAKE_MINING {
            let mining = TestMining {
                gate: Arc::clone(&self.gate),
                counters: Arc::clone(&self.counters),
            };
            return return_capability(call, Arc::new(mining));
        }
        if method == MAKE_MINING_OLD_2 {
            return Err(ExceptionInfo::failed(MAKE_MINING_OLD_2_ERROR));
        }
        Err(ExceptionInfo::unimplemented(METHOD_NOT_IMPLEMENTED))
    }
}

impl Capability for TestEcho {
    fn interface(&self) -> InterfaceId {
        ECHO
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        if call.method() != ECHO_METHOD {
            return Ok(());
        }
        let text = call
            .params()
            .pointer(echo_params::ECHO)
            .text()
            .map_err(failed)?
            .to_owned();
        let results = call.results();
        let root = results.init_root(pointer_result::SIZE).map_err(failed)?;
        results
            .set_text(root, pointer_result::RESULT, &text)
            .map_err(failed)
    }
}

impl Capability for TestMining {
    fn interface(&self) -> InterfaceId {
        MINING
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let method = call.method();
        if method == GET_TIP {
            let results = call.results();
            let root = results.init_root(get_tip_results::SIZE).map_err(failed)?;
            results
                .set(root, get_tip_results::HAS_RESULT, true)
                .map_err(failed)?;
            let tip = results
                .init_struct(root, get_tip_results::RESULT, block_ref::SIZE)
                .map_err(failed)?;
            return results
                .set(tip, block_ref::HEIGHT, TEST_TIP_HEIGHT)
                .map_err(failed);
        }
        if method == WAIT_TIP_CHANGED {
            self.counters.waits_begun.fetch_add(1, Ordering::SeqCst);
            if !self.gate.wait(call.cancellation()) {
                self.counters.waits_canceled.fetch_add(1, Ordering::SeqCst);
            }
            return Ok(());
        }
        if method == CREATE_NEW_BLOCK {
            self.gate.wait(call.cancellation());
            return return_capability(call, Arc::new(TestTemplate));
        }
        Err(ExceptionInfo::unimplemented(METHOD_NOT_IMPLEMENTED))
    }
}

impl Capability for TestTemplate {
    fn interface(&self) -> InterfaceId {
        BLOCK_TEMPLATE
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        if call.method() != GET_BLOCK_HEADER {
            return Err(ExceptionInfo::unimplemented(METHOD_NOT_IMPLEMENTED));
        }
        let results = call.results();
        let root = results.init_root(pointer_result::SIZE).map_err(failed)?;
        results
            .set_data(root, pointer_result::RESULT, &TEST_HEADER)
            .map_err(failed)
    }
}

/// A server of a [`TestInit`] on one end of a socket pair; the other end, its gate and
/// counters.
struct TestServer {
    client_end: Option<UnixStream>,
    gate: Arc<Gate>,
    counters: Arc<Counters>,
    served: std::thread::JoinHandle<std::io::Result<ConnectionEnd>>,
}

fn serve_test(settings: ServerSettings) -> TestServer {
    let (server_end, client_end) = UnixStream::pair().unwrap();
    let gate = Arc::new(Gate::default());
    let counters = Arc::new(Counters::default());
    let init = TestInit {
        gate: Arc::clone(&gate),
        counters: Arc::clone(&counters),
    };
    let served = std::thread::spawn(move || serve_connection(server_end, Arc::new(init), settings));
    TestServer {
        client_end: Some(client_end),
        gate,
        counters,
        served,
    }
}

impl TestServer {
    fn connect(&mut self, style: ConnectStyle) -> NodeConnection {
        NodeConnection::over(self.client_end.take().unwrap(), "probe", style).unwrap()
    }
}

fn default_settings() -> ServerSettings {
    ServerSettings::new("test-node")
}

fn wait_until(condition: impl Fn() -> bool) {
    let started = Instant::now();
    while !condition() {
        assert!(started.elapsed() < PATIENCE, "the condition never held");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn remote_reason(outcome: Result<impl std::fmt::Debug, ClientError>) -> (ExceptionKind, String) {
    match outcome {
        Err(ClientError::Remote(exception)) => (exception.kind, exception.reason),
        other => panic!("expected a remote exception, got {other:?}"),
    }
}

/// A log names what a call was given and what it answers, without what they hold.
#[test]
fn derived_the_parameters_and_the_results_print_what_they_are() {
    let init: Arc<dyn Capability> = Arc::new(TestInit {
        gate: Arc::new(Gate::default()),
        counters: Arc::new(Counters::default()),
    });
    let results = ResultsBuilder::new(begin_return_results(1).unwrap());

    assert_eq!(format!("{:?}", ParamCapability::Null), "Null");
    assert_eq!(
        format!("{:?}", ParamCapability::Local(init)),
        format!("Local({:#x})", INIT.0)
    );
    let remote = ParamCapability::Remote { import_id: 5 };
    assert_eq!(format!("{remote:?}"), "Remote(5)");
    let broken = ParamCapability::Broken("released".to_owned());
    assert_eq!(format!("{broken:?}"), "Broken(released)");
    assert_eq!(
        format!("{results:?}"),
        "ResultsBuilder { root: None, capabilities: 0, .. }"
    );
}

/// A wait in progress ends when its call is canceled, and sees that it was.
#[test]
fn passing_a_cancellation_wakes_whoever_waits() {
    let cancellation = Arc::new(Cancellation::default());
    let seen = Arc::new(Mutex::new(Vec::new()));
    for waiter in ["first", "second"] {
        let (weak, seen) = (Arc::downgrade(&cancellation), Arc::clone(&seen));
        cancellation.add_waker(Arc::new(move || {
            let is_canceled = weak.upgrade().unwrap().is_canceled();
            seen.lock().unwrap().push((waiter, is_canceled));
        }));
    }
    let running = format!("{cancellation:?}");

    cancellation.cancel();

    assert_eq!(*seen.lock().unwrap(), [("first", true), ("second", true)]);
    assert_eq!(running, "Cancellation { is_canceled: false, .. }");
}

#[test]
fn passing_each_client_style_reaches_a_capability_through_bootstrap_construct_and_its_thread() {
    for style in [ConnectStyle::Libmultiprocess, ConnectStyle::AwaitingThreads] {
        let mut server = serve_test(default_settings());
        let connection = server.connect(style);
        let echo = connection.make_echo().unwrap();
        assert_eq!(echo.echo("pythread").unwrap(), "pythread");
        let name = connection.thread_name(connection.thread()).unwrap();
        assert_eq!(
            name,
            format!("test-node-{}/ipc-0 (from probe)", std::process::id())
        );
        let mining = connection.make_mining().unwrap();
        assert_eq!(mining.get_tip().unwrap().unwrap().height, TEST_TIP_HEIGHT);
        connection.close();
        assert_eq!(
            server.served.join().unwrap().unwrap(),
            ConnectionEnd::ClosedByClient
        );
    }
}

/// Reads messages from `stream` until an `Abort`: its reason.
fn abort_reason(stream: &mut UnixStream) -> String {
    loop {
        let message = read_message(stream, &ReadLimits::REFERENCE)
            .unwrap()
            .unwrap();
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        if let RpcMessage::Abort(exception) = decode_message(&reader).unwrap() {
            return exception.reason;
        }
    }
}

#[test]
fn breaking_a_call_on_an_export_never_made_aborts_the_connection_as_capnp_does() {
    let mut server = serve_test(default_settings());
    let mut stream = server.client_end.take().unwrap();
    std::io::Write::write_all(&mut stream, &encode_bootstrap(0).unwrap()).unwrap();
    let mut call = begin_call(
        1,
        &MessageTarget::ImportedCapability(42),
        INIT,
        MAKE_ECHO.ordinal,
    )
    .unwrap();
    let payload_slot = call.payload;
    call.builder
        .init_struct(payload_slot, payload::CONTENT, StructSize::new(0, 1))
        .unwrap();
    std::io::Write::write_all(&mut stream, &finish_payload(call, &[]).unwrap()).unwrap();
    assert_eq!(
        abort_reason(&mut stream),
        "Message target is not a current export ID (42)."
    );
    assert_eq!(
        server.served.join().unwrap().unwrap(),
        ConnectionEnd::Fault(
            "protocol: Message target is not a current export ID (42).".to_owned()
        )
    );
}

/// A `Resolve`, which this crate never sends: promise 4 is the object that the client hosts under
/// `capability_id`.
fn promise_resolved_to(capability_id: u32) -> Vec<u8> {
    let mut builder = MessageBuilder::new();
    let body_field = PointerField::new(0);
    let one_and_one = StructSize::new(1, 1);
    let message = builder.init_root(one_and_one).unwrap();
    builder
        .set(message, DataField::<u16>::new(0, 0), 5)
        .unwrap();
    let resolve = builder
        .init_struct(message, body_field, one_and_one)
        .unwrap();
    builder
        .set(resolve, DataField::<u32>::new(0, 0), 4)
        .unwrap();
    let descriptor = builder
        .init_struct(resolve, body_field, one_and_one)
        .unwrap();
    builder
        .set(descriptor, DataField::<u16>::new(0, 0), 1)
        .unwrap();
    builder
        .set(descriptor, DataField::<u32>::new(1, 0), capability_id)
        .unwrap();
    builder.into_frame().unwrap()
}

/// The server keeps no object of its client: the one a promise resolves to is given back at once, or
/// the client would keep it for ever.
#[test]
fn derived_an_object_given_by_a_promise_is_released() {
    let mut server = serve_test(default_settings());
    let mut stream = server.client_end.take().unwrap();

    std::io::Write::write_all(&mut stream, &promise_resolved_to(9)).unwrap();

    let message = read_message(&mut stream, &ReadLimits::REFERENCE).unwrap();
    let message = message.unwrap();
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let answer = decode_message(&reader).unwrap();
    let RpcMessage::Release {
        capability_id,
        reference_count,
    } = answer
    else {
        panic!("{answer:?}");
    };
    assert_eq!((capability_id, reference_count), (9, 1));
}

/// Two questions of one number at once: their answers could not be told apart.
#[test]
fn breaking_a_question_number_still_in_use_aborts_the_connection() {
    let mut server = serve_test(default_settings());
    let mut stream = server.client_end.take().unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    for _ in 0..2 {
        std::io::Write::write_all(&mut stream, &encode_bootstrap(5).unwrap()).unwrap();
    }
    let reason = "question 5 is already in use";
    assert_eq!(abort_reason(&mut stream), reason);
    assert_eq!(
        server.served.join().unwrap().unwrap(),
        ConnectionEnd::Fault(format!("protocol: {reason}"))
    );
}

#[test]
fn breaking_a_method_that_a_thread_does_not_have_is_unimplemented() {
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    let unknown = Method {
        ordinal: GET_NAME.ordinal + 1,
        ..GET_NAME
    };
    let outcome = connection.thread().call(unknown, |params| {
        params.init_root(StructSize::new(0, 0)).map(|_| ())
    });
    assert_eq!(
        remote_reason(outcome),
        (
            ExceptionKind::Unimplemented,
            method_not_implemented(THREAD, unknown.ordinal)
        )
    );
}

/// A call whose table of capabilities announces `count` structs of `size`.
fn call_with_a_table(count: u32, size: StructSize) -> OwnedMessage {
    let target = MessageTarget::ImportedCapability(0);
    let mut call = begin_call(1, &target, INIT, MAKE_ECHO.ordinal).unwrap();
    call.builder
        .init_struct_list(call.payload, payload::CAP_TABLE, count, size)
        .unwrap();
    let frame = call.builder.into_frame().unwrap();
    let (message, _) = decode_frame(&frame, &ReadLimits::REFERENCE).unwrap();
    message
}

#[test]
fn breaking_a_table_of_capabilities_without_bytes_is_refused() {
    let message = call_with_a_table(1_000_000, StructSize::new(0, 0));
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    let refusal = decode_message(&reader).err();
    assert_eq!(refusal, Some(WireError::InvalidCompositeList));
}

#[test]
fn neutral_an_empty_table_of_capabilities_is_read() {
    for size in [StructSize::new(0, 0), StructSize::new(1, 1)] {
        let message = call_with_a_table(0, size);
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        let RpcMessage::Call(call) = decode_message(&reader).unwrap() else {
            panic!("expected a call");
        };
        assert_eq!(call.params.capabilities, []);
    }
}

#[test]
fn breaking_a_method_the_schema_lacks_answers_method_not_implemented() {
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    let unknown = Method {
        ordinal: 9,
        ..CONSTRUCT
    };
    let outcome = connection.init().call(unknown, |params| {
        params.init_root(StructSize::new(0, 0)).map(|_| ())
    });
    assert_eq!(
        remote_reason(outcome),
        (
            ExceptionKind::Unimplemented,
            // The exact text of the C++ implementation, observed: clients compare it.
            "Method not implemented.; interfaceName = capnp/init.capnp:Init; typeId = 9815814193794562661; methodId = 9".to_owned()
        )
    );
    let old = connection.make_mining_old_2();
    assert_eq!(
        remote_reason(old),
        (ExceptionKind::Failed, MAKE_MINING_OLD_2_ERROR.to_owned())
    );
}

#[test]
fn breaking_a_context_without_a_thread_or_naming_no_thread_is_refused_with_libmultiprocess_s_text()
{
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    let without_thread = connection.init().call(MAKE_ECHO, |params| {
        let root = params.init_root(context_only_params::SIZE)?;
        params
            .init_struct(root, context_only_params::CONTEXT, context::SIZE)
            .map(|_| ())
    });
    assert_eq!(
        remote_reason(without_thread),
        (
            ExceptionKind::Failed,
            "no thread specified and no pool configured".to_owned()
        )
    );
    let init = connection.init().clone();
    let not_a_thread = connection.init().call(MAKE_ECHO, |params| {
        let root = params.init_root(context_only_params::SIZE)?;
        let context_slot = params.init_struct(root, context_only_params::CONTEXT, context::SIZE)?;
        params.set_remote(context_slot, context::THREAD, &init)
    });
    assert_eq!(
        remote_reason(not_a_thread),
        (ExceptionKind::Failed, "invalid thread handle".to_owned())
    );
}

#[test]
fn breaking_threads_beyond_the_connection_s_bound_are_refused() {
    let settings = ServerSettings {
        max_threads_per_connection: 2,
        ..default_settings()
    };
    let mut server = serve_test(settings);
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    // Held while the third is asked: a thread released gives its place back.
    let _second = connection.new_thread("second").unwrap();
    let third = connection.new_thread("third");
    assert_eq!(
        remote_reason(third),
        (
            ExceptionKind::Failed,
            "too many threads on this connection (at most 2)".to_owned()
        )
    );
}

#[test]
fn neutral_a_call_waiting_on_one_thread_leaves_another_thread_free() {
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    let mining = connection.make_mining().unwrap();
    let waiting = mining.send_wait_tip_changed(&[0; 32], None).unwrap();
    let other = mining.on_thread(connection.new_thread("other").unwrap());
    let started = Instant::now();
    assert_eq!(other.get_tip().unwrap().unwrap().height, TEST_TIP_HEIGHT);
    assert!(started.elapsed() < PATIENCE);
    server.gate.open();
    waiting.wait_for(PATIENCE).unwrap();
}

#[test]
fn neutral_after_make_pool_a_context_without_a_thread_runs_on_the_pool() {
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    let construct = connection
        .init()
        .call(CONSTRUCT, |params| {
            params.init_root(construct_struct::SIZE).map(|_| ())
        })
        .unwrap();
    let thread_map = construct
        .capability(construct_struct::THREAD_MAP)
        .unwrap()
        .unwrap();
    thread_map
        .call(MAKE_POOL, |params| {
            let root = params.init_root(make_pool_params::SIZE)?;
            params.set(root, make_pool_params::COUNT, 2)
        })
        .unwrap();
    let echo = connection.init().call(MAKE_ECHO, |params| {
        let root = params.init_root(context_only_params::SIZE)?;
        params
            .init_struct(root, context_only_params::CONTEXT, context::SIZE)
            .map(|_| ())
    });
    assert!(
        echo.unwrap()
            .capability(pointer_result::RESULT)
            .unwrap()
            .is_some()
    );
}

#[test]
fn inverse_the_last_release_frees_the_object() {
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    let echo = connection.make_echo().unwrap();
    assert_eq!(echo.echo("once").unwrap(), "once");
    assert_eq!(server.counters.echoes_dropped.load(Ordering::SeqCst), 0);
    drop(echo);
    let counters = Arc::clone(&server.counters);
    wait_until(move || counters.echoes_dropped.load(Ordering::SeqCst) == 1);
}

/// A client gone in the middle of a call says nothing: the end of its connection cancels the call, and
/// its thread does not wait for ever.
#[test]
fn breaking_a_client_that_leaves_cancels_its_waiting_call() {
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    let mining = connection.make_mining().unwrap();
    let _never_answered = mining.send_wait_tip_changed(&[], None).unwrap();
    // One that has not begun is never made.
    wait_until(|| server.counters.waits_begun.load(Ordering::SeqCst) == 1);

    connection.close();

    let end = server.served.join().unwrap().unwrap();
    assert_eq!(end, ConnectionEnd::ClosedByClient);
    let counters = server.counters;
    wait_until(move || counters.waits_canceled.load(Ordering::SeqCst) == 1);
}

/// The way to each capability from the root of the results: what a call pipelined on one of them
/// follows.
#[test]
fn derived_a_capability_inside_a_struct_is_found_by_its_path() {
    let object = || -> Arc<dyn Capability> { Arc::new(TestTemplate) };
    let mut results = ResultsBuilder::new(begin_return_results(1).unwrap());
    let root = results.init_root(StructSize::new(0, 3)).unwrap();
    let [first, second, third] = [0, 1, 2].map(PointerField::new);
    let child = results
        .init_struct(root, second, StructSize::new(0, 2))
        .unwrap();
    let grandchild = results
        .init_struct(child, first, StructSize::new(0, 1))
        .unwrap();
    results.set_capability(root, third, object()).unwrap();
    results.set_capability(child, second, object()).unwrap();
    results.set_capability(grandchild, first, object()).unwrap();

    let (_message, placed) = results.into_parts().unwrap();

    let paths: Vec<Option<Vec<u16>>> = placed.into_iter().map(|(path, _)| path).collect();
    assert_eq!(
        paths,
        [Some(vec![2]), Some(vec![1, 1]), Some(vec![1, 0, 0])]
    );
}

/// A call pipelined on the root would have been given to an object of the list.
#[test]
fn neutral_a_capability_inside_a_list_has_no_path() {
    let mut results = ResultsBuilder::new(begin_return_results(1).unwrap());
    let root = results.init_root(StructSize::new(0, 1)).unwrap();
    let only = PointerField::new(0);
    let list = results
        .init_struct_list(root, only, 2, StructSize::new(0, 1))
        .unwrap();
    let second = list.element(1).unwrap();
    results
        .set_capability(second, only, Arc::new(TestTemplate))
        .unwrap();

    let (_message, placed) = results.into_parts().unwrap();

    let paths: Vec<Option<Vec<u16>>> = placed.into_iter().map(|(path, _)| path).collect();
    assert_eq!(paths, [None]);
}

#[test]
fn inverse_a_finish_before_the_return_cancels_the_waiting_call() {
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::AwaitingThreads);
    let mining = connection.make_mining().unwrap();
    let waiting = mining.send_wait_tip_changed(&[0; 32], None).unwrap();
    wait_until(|| server.counters.waits_begun.load(Ordering::SeqCst) == 1);
    drop(waiting);
    let counters = Arc::clone(&server.counters);
    wait_until(move || counters.waits_canceled.load(Ordering::SeqCst) == 1);
    assert_eq!(mining.get_tip().unwrap().unwrap().height, TEST_TIP_HEIGHT);
}

#[test]
fn derived_a_call_pipelined_on_a_running_call_waits_for_its_result() {
    let mut server = serve_test(default_settings());
    let connection = server.connect(ConnectStyle::Libmultiprocess);
    let mining = connection.make_mining().unwrap();
    let creating = mining
        .send_create_new_block(CreateOptions::default(), None)
        .unwrap();
    let promised_template = creating.pipelined(&[pointer_result::RESULT.index()]);
    let thread = connection.thread().clone();
    let mut header = promised_template
        .send(GET_BLOCK_HEADER, |params| {
            let root = params.init_root(context_only_params::SIZE)?;
            let context_slot =
                params.init_struct(root, context_only_params::CONTEXT, context::SIZE)?;
            params.set_remote(context_slot, context::THREAD, &thread)?;
            params.set_capability(context_slot, context::CALLBACK_THREAD, CapDescriptor::None)
        })
        .unwrap();
    assert!(header.poll_for(NOT_ANSWERED_WITHIN).unwrap().is_none());
    server.gate.open();
    creating.wait_for(PATIENCE).unwrap();
    let header = header.wait_for(PATIENCE).unwrap();
    let header_bytes = header
        .read(|results| {
            Ok(results
                .pointer(pointer_result::RESULT)
                .data_or_empty()?
                .to_vec())
        })
        .unwrap();
    assert_eq!(header_bytes, TEST_HEADER.to_vec());
}

/// A client that shut its sending side and reads nothing
/// more keeps no thread once its connection is closed, whatever was being written to it.
#[test]
fn breaking_a_write_waiting_for_a_client_that_shut_its_side_ends_when_we_close() {
    use std::io::{Read, Write};
    /// More than the two ends of a socket pair hold for a client that reads nothing.
    const UNREAD_BYTES: usize = 16 << 20;
    let (ours, client) = UnixStream::pair().unwrap();
    let mut writing_end = ours.try_clone().unwrap();
    let (ended, write_end) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let written = writing_end.write_all(&vec![0x55; UNREAD_BYTES]);
        ended.send(written.map_err(|error| error.kind())).unwrap();
    });
    assert_eq!(
        write_end.recv_timeout(NOT_ANSWERED_WITHIN),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    );
    client.shutdown(std::net::Shutdown::Write).unwrap();
    let mut end_of_client = [0_u8; 1];
    assert_eq!((&ours).read(&mut end_of_client).unwrap(), 0);

    shut_down(&ours).unwrap();

    assert_eq!(
        write_end.recv_timeout(PATIENCE).unwrap(),
        Err(std::io::ErrorKind::BrokenPipe)
    );
    drop(client);
}

/// Gives as many bytes of a secret as it is made with, and wants its calls wiped.
struct Secretive {
    answer_bytes: usize,
}

const TELL: Method = Method {
    interface: ECHO,
    ordinal: 40,
    name: "tell",
    execution: Execution::OnEventLoop,
};
const SECRET_BYTE: u8 = 0xc7;
/// Where the first word of a frame of one segment tells how many words follow it.
const SEGMENT_SIZE: std::ops::Range<usize> = 4..8;

/// What the connections of the secretive objects had wiped, as it was before.
static WIPED: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

fn wipe_and_note(bytes: &mut [u8]) {
    WIPED.lock().unwrap().push(bytes.to_vec());
    bytes.fill(0);
}

impl Capability for Secretive {
    fn interface(&self) -> InterfaceId {
        ECHO
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        (ordinal == TELL.ordinal).then_some(TELL)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let results = call.results();
        let root = results.init_root(pointer_result::SIZE).map_err(failed)?;
        let secret = vec![SECRET_BYTE; self.answer_bytes];
        results
            .set_data(root, pointer_result::RESULT, &secret)
            .map_err(failed)
    }

    fn wipe(&self) -> Option<WipeBytes> {
        Some(wipe_and_note)
    }
}

/// The next frame of `stream`, to the byte.
fn next_frame(stream: &mut UnixStream) -> Vec<u8> {
    let mut frame = vec![0; 8];
    std::io::Read::read_exact(stream, &mut frame).unwrap();
    let words = u32::from_le_bytes(frame[SEGMENT_SIZE].try_into().unwrap());
    let mut body = vec![0; usize::try_from(words).unwrap() * 8];
    std::io::Read::read_exact(stream, &mut body).unwrap();
    frame.extend_from_slice(&body);
    frame
}

/// A secretive object is asked its secret with `password`: the client's end, with the answer still to read, the frame of the
/// question, and the end of the connection.
fn ask_a_secret(
    password: &str,
    answer_bytes: usize,
) -> (
    UnixStream,
    Vec<u8>,
    std::thread::JoinHandle<std::io::Result<ConnectionEnd>>,
) {
    let (server_end, mut client_end) = UnixStream::pair().unwrap();
    let served = std::thread::spawn(move || {
        let object = Secretive { answer_bytes };
        serve_connection(server_end, Arc::new(object), default_settings())
    });
    std::io::Write::write_all(&mut client_end, &encode_bootstrap(0).unwrap()).unwrap();
    next_frame(&mut client_end);
    let target = MessageTarget::ImportedCapability(0);
    let mut call = begin_call(1, &target, ECHO, TELL.ordinal).unwrap();
    let params = call
        .builder
        .init_struct(call.payload, payload::CONTENT, echo_params::SIZE)
        .unwrap();
    call.builder
        .set_text(params, echo_params::ECHO, password)
        .unwrap();
    let question = finish_payload(call, &[]).unwrap();
    std::io::Write::write_all(&mut client_end, &question).unwrap();
    (client_end, question, served)
}

#[test]
fn derived_the_question_and_the_answer_are_wiped_to_the_byte() {
    let (mut client_end, question, served) = ask_a_secret("the password of the first", 1_000);

    let answer = next_frame(&mut client_end);
    drop(client_end);
    assert_eq!(
        served.join().unwrap().unwrap(),
        ConnectionEnd::ClosedByClient
    );

    let wiped = WIPED.lock().unwrap();
    // The first word of a question tells its size, and is read apart from what the client wrote.
    assert!(wiped.iter().any(|bytes| *bytes == question[8..]));
    assert!(wiped.contains(&answer));
}

/// The client leaves in the middle of a long answer: its writing stops there, and all of it is wiped.
#[test]
fn breaking_an_answer_whose_writing_stops_midway_is_wiped_whole() {
    const LONG_ANSWER_BYTES: usize = 8_000_000;
    let password = "the password of the second";
    let (mut client_end, question, served) = ask_a_secret(password, LONG_ANSWER_BYTES);

    let mut beginning = [0; 1_000];
    std::io::Read::read_exact(&mut client_end, &mut beginning).unwrap();
    drop(client_end);
    let end = served.join().unwrap().unwrap();

    assert!(matches!(&end, ConnectionEnd::Fault(reason) if reason.starts_with("write: ")));
    let wiped = WIPED.lock().unwrap();
    assert!(wiped.iter().any(|bytes| *bytes == question[8..]));
    let holds_the_whole_secret = |bytes: &Vec<u8>| {
        let secret_bytes = bytes.iter().filter(|byte| **byte == SECRET_BYTE);
        bytes.starts_with(&beginning) && secret_bytes.count() >= LONG_ANSWER_BYTES
    };
    assert!(wiped.iter().any(holds_the_whole_secret));
}
