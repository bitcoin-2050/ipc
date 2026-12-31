// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! An object given to a client is there for as long as the client holds it, and no longer: counted, given back, and found
//! at the place that it was given in.
#![allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]

use std::io::Write;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::{ClientConnection, ClientError, RemoteCapability};
use bitcoin2050_ipc::rpc::protocol::{
    CapDescriptor, MessageTarget, ReturnOutcome, RpcMessage, begin_call, begin_return_results,
    decode_message, encode_bootstrap, encode_finish, encode_release, finish_payload, payload,
};
use bitcoin2050_ipc::rpc::server::{
    Capability, ConnectionEnd, IncomingCall, ServerSettings, serve_connection,
};
use bitcoin2050_ipc::schema::proxy::{MAKE_POOL, context, make_pool_params};
use bitcoin2050_ipc::schema::{CONTEXT_FIRST, Execution, InterfaceId, Method};
use bitcoin2050_ipc::wire::builder::{MessageBuilder, StructSlot};
use bitcoin2050_ipc::wire::reader::MessageReader;
use bitcoin2050_ipc::wire::{
    DataField, PointerField, ReadLimits, StructSize, WireError, read_message,
};

const PAIR: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0077);
/// Two objects, the second in the second place.
const GIVE_TWO: Method = method(0, "give_two");
/// The number of the object asked.
const WHO: Method = method(1, "who");
/// The threads of the connection.
const THREADS: Method = method(2, "threads");
/// Runs on the thread that its `Context` names.
const ON_A_THREAD: Method = Method {
    execution: CONTEXT_FIRST,
    ..method(3, "on_a_thread")
};
const NUMBER: DataField<u64> = DataField::new(0, 0);
const ONE_NUMBER: StructSize = StructSize::new(1, 0);
const PATIENCE: Duration = Duration::from_secs(30);

const fn method(ordinal: u16, name: &'static str) -> Method {
    Method {
        interface: PAIR,
        ordinal,
        name,
        execution: Execution::OnEventLoop,
    }
}

struct Object {
    number: u64,
    dropped: Arc<AtomicUsize>,
}

impl Drop for Object {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

impl Capability for Object {
    fn interface(&self) -> InterfaceId {
        PAIR
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        [GIVE_TWO, WHO, THREADS, ON_A_THREAD]
            .into_iter()
            .find(|method| method.ordinal == ordinal)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        if call.method() == THREADS {
            let threads = call.thread_map();
            let root = call.results().init_root(StructSize::new(0, 1))?;
            call.results()
                .set_capability(root, PointerField::new(0), threads)?;
            return Ok(());
        }
        if [WHO, ON_A_THREAD].contains(&call.method()) {
            let root = call.results().init_root(ONE_NUMBER)?;
            call.results().set(root, NUMBER, self.number)?;
            return Ok(());
        }
        let root = call.results().init_root(StructSize::new(0, 2))?;
        for place in [0, 1] {
            let object = Object {
                number: u64::from(place) + 1,
                dropped: Arc::clone(&self.dropped),
            };
            call.results()
                .set_capability(root, PointerField::new(place), Arc::new(object))?;
        }
        Ok(())
    }
}

struct Served {
    client: UnixStream,
    dropped: Arc<AtomicUsize>,
    end: JoinHandle<ConnectionEnd>,
}

fn served() -> Served {
    let (client, server_end) = UnixStream::pair().unwrap();
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let dropped = Arc::new(AtomicUsize::new(0));
    let first = Object {
        number: 0,
        dropped: Arc::clone(&dropped),
    };
    let end = std::thread::spawn(move || {
        serve_connection(server_end, Arc::new(first), ServerSettings::new("pair")).unwrap()
    });
    Served {
        client,
        dropped,
        end,
    }
}

/// The frame of a call of `method` on the object `export`, its parameters a struct of `size` that `fill` completes, with
/// the objects that it names.
fn call_frame(
    question: u32,
    (export, method): (u32, Method),
    size: StructSize,
    named: &[CapDescriptor],
    fill: impl FnOnce(&mut MessageBuilder, StructSlot) -> Result<(), WireError>,
) -> Vec<u8> {
    let target = MessageTarget::ImportedCapability(export);
    let mut call = begin_call(question, &target, method.interface, method.ordinal).unwrap();
    let slot = call.payload;
    let root = call.builder.init_struct(slot, payload::CONTENT, size);
    fill(&mut call.builder, root.unwrap()).unwrap();
    finish_payload(call, named).unwrap()
}

fn who_frame(question: u32, export: u32) -> Vec<u8> {
    call_frame(question, (export, WHO), ONE_NUMBER, &[], |_, _| Ok(()))
}

/// How `question` ended, or why the connection did.
fn outcome_of(client: &mut UnixStream, question: u32) -> String {
    loop {
        let message = read_message(client, &ReadLimits::REFERENCE).unwrap();
        let Some(message) = message else {
            return "closed".to_owned();
        };
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        let decoded = decode_message(&reader).unwrap();
        if let RpcMessage::Abort(exception) = decoded {
            return exception.reason;
        }
        let RpcMessage::Return(returned) = decoded else {
            continue;
        };
        if returned.answer_id != question {
            continue;
        }
        return match returned.outcome {
            ReturnOutcome::Results(_) => "results".to_owned(),
            ReturnOutcome::Exception(exception) => exception.reason,
            ReturnOutcome::Canceled => "canceled".to_owned(),
            ReturnOutcome::Other(member) => format!("member {member}"),
        };
    }
}

#[test]
fn breaking_more_references_released_than_given_end_the_connection() {
    let mut served = served();
    // At once: the server closes at the second one, and a third would find nobody.
    let frames = [
        encode_bootstrap(0).unwrap(),
        encode_release(0, 2).unwrap(),
        who_frame(1, 0),
    ];
    served.client.write_all(&frames.concat()).unwrap();

    assert_eq!(
        outcome_of(&mut served.client, 1),
        "Tried to drop export's refcount below zero (0)."
    );
    drop(served.client);
    assert_ne!(served.end.join().unwrap(), ConnectionEnd::ClosedByClient);
}

/// `Finish` with `releaseResultCaps`: the object of the answer goes with it. Without, it stays.
#[test]
fn inverse_an_answer_finished_takes_its_object_back_when_it_is_told_to() {
    for (releases, expected) in [
        (true, "Message target is not a current export ID (0)."),
        (false, "results"),
    ] {
        let mut served = served();
        served
            .client
            .write_all(&encode_bootstrap(0).unwrap())
            .unwrap();
        served
            .client
            .write_all(&encode_finish(0, releases).unwrap())
            .unwrap();
        served.client.write_all(&who_frame(1, 0)).unwrap();

        assert_eq!(outcome_of(&mut served.client, 1), expected, "{releases}");
    }
}

/// The same object given twice is held twice: one release leaves it there, the second takes it away.
#[test]
fn derived_an_object_given_twice_is_held_until_both_are_released() {
    let mut served = served();
    for question in [0, 1] {
        let frame = encode_bootstrap(question).unwrap();
        served.client.write_all(&frame).unwrap();
    }
    served
        .client
        .write_all(&encode_release(0, 1).unwrap())
        .unwrap();
    served.client.write_all(&who_frame(2, 0)).unwrap();
    assert_eq!(outcome_of(&mut served.client, 2), "results");

    served
        .client
        .write_all(&encode_release(0, 1).unwrap())
        .unwrap();
    served.client.write_all(&who_frame(3, 0)).unwrap();
    assert_eq!(
        outcome_of(&mut served.client, 3),
        "Message target is not a current export ID (0)."
    );
}

fn client() -> (Arc<ClientConnection>, RemoteCapability, Arc<AtomicUsize>) {
    let served = served();
    served.client.set_read_timeout(None).unwrap();
    let connection = ClientConnection::over(served.client).unwrap();
    let bootstrap = connection.bootstrap().unwrap().wait().unwrap();
    let first = bootstrap.content_capability().unwrap().unwrap();
    (connection, first, served.dropped)
}

fn who(object: &RemoteCapability) -> Result<u64, ClientError> {
    object
        .call(WHO, |params| params.init_root(ONE_NUMBER).map(drop))?
        .read(|results| Ok(results.get(NUMBER)))
}

/// A call on a promised answer goes to the object at the place it names, and to no other.
#[test]
fn breaking_a_call_on_a_promise_reaches_the_object_of_its_place() {
    let (_connection, first, _dropped) = client();
    let two = first
        .send(GIVE_TWO, |params| params.init_root(ONE_NUMBER).map(drop))
        .unwrap();

    assert_eq!(who(&two.pipelined(&[0])).unwrap(), 1);
    assert_eq!(who(&two.pipelined(&[1])).unwrap(), 2);
    let nothing_there = who(&two.pipelined(&[7])).unwrap_err();
    assert_eq!(
        nothing_there.to_string(),
        "remote exception, failed: Called null capability."
    );
}

/// A `Context` that names an object which is no thread is refused, even when a pool could run the call; and a
/// connection has one pool.
#[test]
fn breaking_a_context_that_names_no_thread_does_not_fall_on_the_pool() {
    let (_connection, first, _dropped) = client();
    let threads = first
        .call(THREADS, |params| params.init_root(ONE_NUMBER).map(drop))
        .unwrap();
    let threads = threads.capability(PointerField::new(0)).unwrap().unwrap();
    let make_pool = || {
        threads
            .call(MAKE_POOL, |params| {
                let root = params.init_root(make_pool_params::SIZE)?;
                params.set(root, make_pool_params::COUNT, 1)
            })
            .map(drop)
    };
    make_pool().unwrap();

    let refused = first.call(ON_A_THREAD, |params| {
        let root = params.init_root(StructSize::new(0, 1))?;
        let slot = params.init_struct(root, PointerField::new(0), context::SIZE)?;
        params.set_remote(slot, context::THREAD, &first)
    });

    assert_eq!(
        refused.map(drop).unwrap_err().to_string(),
        "remote exception, failed: invalid thread handle"
    );
    assert_eq!(
        make_pool().unwrap_err().to_string(),
        "remote exception, failed: makePool called on connection with existing pool"
    );
}

/// Nor does a `Context` that names an object of the client, which the server cannot run anything on.
#[test]
fn breaking_a_context_that_names_an_object_of_the_client_does_not_fall_on_the_pool() {
    const THREADS_EXPORT: u32 = 1;
    let threads = call_frame(1, (0, THREADS), ONE_NUMBER, &[], |_, _| Ok(()));
    let pool = (THREADS_EXPORT, MAKE_POOL);
    let pool = call_frame(2, pool, make_pool_params::SIZE, &[], |builder, root| {
        builder.set(root, make_pool_params::COUNT, 1)
    });
    let of_the_client = [CapDescriptor::SenderHosted(9)];
    let asked = call_frame(
        3,
        (0, ON_A_THREAD),
        StructSize::new(0, 1),
        &of_the_client,
        |builder, root| {
            let named = builder.init_struct(root, PointerField::new(0), context::SIZE)?;
            builder.set_capability(named, context::THREAD, 0)
        },
    );
    let mut served = served();
    let frames = [encode_bootstrap(0).unwrap(), threads, pool, asked].concat();
    served.client.write_all(&frames).unwrap();

    assert_eq!(outcome_of(&mut served.client, 2), "results");
    assert_eq!(outcome_of(&mut served.client, 3), "invalid thread handle");
}

fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < PATIENCE, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// An answer that came and that nobody took gives its objects back.
#[test]
fn derived_an_answer_given_up_frees_its_objects() {
    let (_connection, first, dropped) = client();
    let two = first
        .send(GIVE_TWO, |params| params.init_root(ONE_NUMBER).map(drop))
        .unwrap();
    who(&first).unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 0);

    drop(two);

    wait_until("the two objects are still there", || {
        dropped.load(Ordering::SeqCst) == 2
    });
}

/// An object received twice is given back twice, in one message, with the last of its handles.
#[test]
fn neutral_an_object_received_twice_is_given_back_whole() {
    const EXPORT: u32 = 5;
    let (client_end, mut server_end) = UnixStream::pair().unwrap();
    server_end.set_read_timeout(Some(PATIENCE)).unwrap();
    let connection = ClientConnection::over(client_end).unwrap();
    let mut held = Vec::new();
    for question in [0, 1] {
        let asked = connection.bootstrap().unwrap();
        let mut answer = begin_return_results(question).unwrap();
        let slot = answer.payload;
        answer
            .builder
            .set_capability(slot, payload::CONTENT, 0)
            .unwrap();
        let frame = finish_payload(answer, &[CapDescriptor::SenderHosted(EXPORT)]).unwrap();
        server_end.write_all(&frame).unwrap();
        let answered = asked.wait().unwrap();
        held.push(answered.content_capability().unwrap().unwrap());
    }

    drop(held);

    loop {
        let message = read_message(&mut server_end, &ReadLimits::REFERENCE).unwrap();
        let message = message.unwrap();
        let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
        if let RpcMessage::Release {
            capability_id,
            reference_count,
        } = decode_message(&reader).unwrap()
        {
            assert_eq!((capability_id, reference_count), (EXPORT, 2));
            return;
        }
    }
}
