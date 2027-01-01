// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A call that its client gives up before its turn is not made: whoever serves blocks would build one, or send one, that
//! nobody wants any more.
#![allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]

use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::{ClientConnection, PendingCall, RemoteCapability};
use bitcoin2050_ipc::rpc::server::{Capability, IncomingCall, ServerSettings, serve_connection};
use bitcoin2050_ipc::schema::proxy::{MAKE_THREAD, context, make_thread_params};
use bitcoin2050_ipc::schema::{CONTEXT_FIRST, Execution, InterfaceId, Method, context_only_params};
use bitcoin2050_ipc::wire::{PointerField, StructSize};

const SHOP: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0099);
/// Gives an object, once the gate is open. Runs on the thread that its `Context` names.
const OPEN: Method = method(0, "open", CONTEXT_FIRST);
/// Count that they were called, at once or on a thread.
const MARK: Method = method(1, "mark", Execution::OnEventLoop);
const MARK_ON_A_THREAD: Method = method(2, "mark_on_a_thread", CONTEXT_FIRST);
/// Gives what makes threads.
const THREADS: Method = method(3, "threads", Execution::OnEventLoop);
/// Gives more bytes than a socket holds. Runs on the thread that its `Context` names.
const FILL: Method = method(4, "fill", CONTEXT_FIRST);
const LONG_ANSWER_BYTES: usize = 4 << 20;
/// What a client reads of that answer before it stops: more than any other message here.
const START_OF_THE_ANSWER_BYTES: usize = 64 << 10;
const OBJECT: PointerField = PointerField::new(0);
const ONE_OBJECT: StructSize = StructSize::new(0, 1);
/// Longer than anything here takes, on a machine that does much else.
const PATIENCE: Duration = Duration::from_secs(20);

const fn method(ordinal: u16, name: &'static str, execution: Execution) -> Method {
    Method {
        interface: SHOP,
        ordinal,
        name,
        execution,
    }
}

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

    fn pass(&self) {
        let mut is_open = self.is_open.lock().unwrap();
        while !*is_open {
            is_open = self.opened.wait(is_open).unwrap();
        }
    }
}

#[derive(Clone, Default)]
struct Shop {
    gate: Arc<Gate>,
    marks: Arc<AtomicUsize>,
}

impl Shop {
    fn mark_count(&self) -> usize {
        self.marks.load(Ordering::SeqCst)
    }
}

impl Capability for Shop {
    fn interface(&self) -> InterfaceId {
        SHOP
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        [OPEN, MARK, MARK_ON_A_THREAD, THREADS, FILL]
            .into_iter()
            .find(|method| method.ordinal == ordinal)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        if [MARK, MARK_ON_A_THREAD].contains(&call.method()) {
            self.marks.fetch_add(1, Ordering::SeqCst);
            return Ok(());
        }
        if call.method() == FILL {
            let root = call.results().init_root(ONE_OBJECT)?;
            return Ok(call
                .results()
                .set_data(root, OBJECT, &vec![0; LONG_ANSWER_BYTES])?);
        }
        let object: Arc<dyn Capability> = if call.method() == THREADS {
            call.thread_map()
        } else {
            self.gate.pass();
            Arc::new(self.clone())
        };
        let root = call.results().init_root(ONE_OBJECT)?;
        Ok(call.results().set_capability(root, OBJECT, object)?)
    }
}

/// A client of a shop, with a thread there.
struct Client {
    connection: Arc<ClientConnection>,
    /// The end of the server, to break it.
    server_end: UnixStream,
    shop: RemoteCapability,
    thread: RemoteCapability,
}

impl Client {
    /// Asks for `method` on the thread of this client.
    fn send(&self, method: Method) -> PendingCall {
        self.shop
            .send(method, |params| {
                let root = params.init_root(context_only_params::SIZE)?;
                let slot = params.init_struct(root, context_only_params::CONTEXT, context::SIZE)?;
                params.set_remote(slot, context::THREAD, &self.thread)
            })
            .unwrap()
    }

    /// Asks for `method` and waits: the server has then read everything sent before.
    fn call(&self, method: Method) {
        self.shop.call(method, |_| Ok(())).unwrap();
    }
}

fn shop() -> (Shop, Client) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    shop_between(ours, theirs)
}

fn shop_between(ours: UnixStream, theirs: UnixStream) -> (Shop, Client) {
    let shop = Shop::default();
    let served = Arc::new(shop.clone());
    let server_end = theirs.try_clone().unwrap();
    std::thread::spawn(move || serve_connection(theirs, served, ServerSettings::new("shop")).ok());
    let connection = ClientConnection::over(ours).unwrap();
    let bootstrap = connection.bootstrap().unwrap().wait().unwrap();
    let remote = bootstrap.content_capability().unwrap().unwrap();
    let given = remote.call(THREADS, |_| Ok(())).unwrap();
    let threads = given.capability(OBJECT).unwrap().unwrap();
    let made = threads.call(MAKE_THREAD, |params| {
        let root = params.init_root(make_thread_params::SIZE)?;
        params.set_text(root, make_thread_params::NAME, "client")
    });
    let thread = made.unwrap().capability(OBJECT).unwrap().unwrap();
    let client = Client {
        connection,
        server_end,
        shop: remote,
        thread,
    };
    (shop, client)
}

/// Stands between a client and its server, and can stop reading what the server writes. It leaves with the client.
struct Relay {
    is_stopping: Arc<AtomicBool>,
    stopped: mpsc::Receiver<()>,
}

impl Relay {
    /// The relay, with the stream of the client and the one of the server.
    fn new() -> (Self, UnixStream, UnixStream) {
        let (of_client, client_side) = UnixStream::pair().unwrap();
        let (server_side, of_server) = UnixStream::pair().unwrap();
        let is_stopping = Arc::new(AtomicBool::new(false));
        let (stop_sender, stopped) = mpsc::channel();

        let mut from_client = client_side.try_clone().unwrap();
        let mut to_server = server_side.try_clone().unwrap();
        std::thread::spawn(move || std::io::copy(&mut from_client, &mut to_server));

        let must_stop = Arc::clone(&is_stopping);
        std::thread::spawn(move || {
            pass_until_stopped(server_side, client_side, &must_stop);
            stop_sender.send(()).ok();
        });
        let relay = Self {
            is_stopping,
            stopped,
        };
        (relay, of_client, of_server)
    }
}

/// Passes what the server writes, until it must stop and has the start of the long answer.
fn pass_until_stopped(mut server: UnixStream, mut client: UnixStream, must_stop: &AtomicBool) {
    let mut buffer = [0; 4096];
    let mut read_since_stop = 0;
    while read_since_stop < START_OF_THE_ANSWER_BYTES {
        let length = server.read(&mut buffer).unwrap();
        if length == 0 {
            return;
        }
        if must_stop.load(Ordering::SeqCst) {
            read_since_stop += length;
        } else {
            client.write_all(&buffer[..length]).unwrap();
        }
    }
}

/// It waits for the answer that gives its object; that answer comes, and nobody asks for the call any more.
#[test]
fn breaking_a_call_on_a_promise_given_up_before_it_is_kept_is_never_made() {
    let (served, client) = shop();
    let opening = client.send(OPEN);
    let marking = opening
        .pipelined(&[OBJECT.index()])
        .send(MARK, |_| Ok(()))
        .unwrap();
    drop(marking);
    client.call(MARK);
    assert_eq!(served.mark_count(), 1);

    served.gate.open();
    opening.wait().unwrap();
    client.call(MARK);

    assert_eq!(served.mark_count(), 2);
}

/// It waits for its thread, which another call holds.
#[test]
fn breaking_a_call_given_up_in_the_queue_of_its_thread_is_never_made() {
    let (served, client) = shop();
    let opening = client.send(OPEN);
    let marking = client.send(MARK_ON_A_THREAD);
    drop(marking);
    client.call(MARK);

    served.gate.open();
    opening.wait().unwrap();
    client.send(MARK_ON_A_THREAD).wait().unwrap();

    assert_eq!(served.mark_count(), 2);
}

/// The same when the client leaves without a word: nobody is there for what its calls would do.
#[test]
fn derived_the_calls_that_wait_when_their_client_leaves_are_never_made() {
    let (served, client) = shop();
    let opening = client.send(OPEN);
    let marking = client.send(MARK_ON_A_THREAD);
    client.call(MARK);
    let held_by_the_connection = Arc::strong_count(&served.marks);
    assert!(held_by_the_connection > 1);

    client.connection.close();
    assert!(opening.wait().is_err());
    assert!(marking.wait().is_err());
    // The server has seen the end once it lets its objects go, but for the one that still waits.
    let start = Instant::now();
    served.gate.open();
    while Arc::strong_count(&served.marks) > 1 {
        assert!(start.elapsed() < PATIENCE, "the server keeps its objects");
        std::thread::sleep(Duration::from_millis(5));
    }

    assert_eq!(served.mark_count(), 1);
}

/// The server learns it from an answer that it cannot write, before it reads the end of its client.
#[test]
fn breaking_the_calls_that_wait_behind_an_answer_that_cannot_be_written_are_never_made() {
    let (served, client) = shop();
    let opening = client.send(OPEN);
    let marking = client.send(MARK_ON_A_THREAD);
    client.call(MARK);

    client.server_end.shutdown(Shutdown::Write).unwrap();
    served.gate.open();
    assert!(opening.wait().is_err());
    assert!(marking.wait().is_err());
    let start = Instant::now();
    while Arc::strong_count(&served.marks) > 1 {
        assert!(start.elapsed() < PATIENCE, "the server keeps its objects");
        std::thread::sleep(Duration::from_millis(5));
    }

    assert_eq!(served.mark_count(), 1);
}

/// The server has read a call, and waits to make it: an answer that its client does not read is in the way.
#[test]
fn breaking_a_call_read_while_an_answer_cannot_be_written_is_never_made() {
    let (relay, of_client, of_server) = Relay::new();
    let (served, client) = shop_between(of_client, of_server);
    client.call(MARK);

    relay.is_stopping.store(true, Ordering::SeqCst);
    let filling = client.send(FILL);
    relay.stopped.recv_timeout(PATIENCE).unwrap();
    let marking = client.shop.send(MARK, |_| Ok(())).unwrap();
    // Nothing tells that the server has read it. Too short, this wait hides the fault, and never makes one up.
    std::thread::sleep(Duration::from_millis(50));
    client.connection.close();
    assert!(filling.wait().is_err());
    assert!(marking.wait().is_err());
    let start = Instant::now();
    while Arc::strong_count(&served.marks) > 1 {
        assert!(start.elapsed() < PATIENCE, "the server keeps its objects");
        std::thread::sleep(Duration::from_millis(5));
    }

    assert_eq!(served.mark_count(), 1);
}

/// Nobody gave them up: each is made, in its turn.
#[test]
fn neutral_the_calls_that_wait_are_made_in_their_turn() {
    let (served, client) = shop();
    let opening = client.send(OPEN);
    let on_the_promise = opening
        .pipelined(&[OBJECT.index()])
        .send(MARK, |_| Ok(()))
        .unwrap();
    let on_the_thread = client.send(MARK_ON_A_THREAD);
    client.call(MARK);
    assert_eq!(served.mark_count(), 1);

    served.gate.open();
    on_the_promise.wait().unwrap();
    on_the_thread.wait().unwrap();

    assert_eq!(served.mark_count(), 3);
}
