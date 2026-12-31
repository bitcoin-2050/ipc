// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A miner waits for a better block and works on this one at the same time: what waits, and what does not.

mod test_folders;

use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use bitcoin2050_ipc::node_client::{
    BlockTemplateClient, ConnectStyle, CreateOptions, MiningClient, NodeConnection, WaitOptions,
};
use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::ClientError;
use bitcoin2050_ipc::rpc::server::{Capability, IncomingCall, ServerSettings, serve_connection};
use bitcoin2050_ipc::schema::init::{CONSTRUCT, INIT, MAKE_MINING, construct_struct};
use bitcoin2050_ipc::schema::mining::{
    BLOCK_TEMPLATE, CREATE_NEW_BLOCK, GET_BLOCK_HEADER, MINING, WAIT_NEXT,
};
use bitcoin2050_ipc::schema::{InterfaceId, pointer_result};
use bitcoin2050_ipc::wire::WireError;

const HEADER: [u8; 80] = [0x33; 80];
/// How long the node waits for its better block when the test does not bring one.
const LONGEST_WAIT: Duration = Duration::from_secs(5);
/// The time a header takes to come when nothing holds it back, many times over.
const LONG_ENOUGH_TO_ANSWER: Duration = Duration::from_millis(200);

/// A node whose better block comes when the test says so, and that tells what it does.
#[derive(Clone)]
struct PatientNode {
    interface: InterfaceId,
    better_block: Arc<Mutex<Receiver<()>>>,
    events: Sender<&'static str>,
    first_block: FirstBlock,
}

/// When the node gives a block to whoever asks for one.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FirstBlock {
    AtOnce,
    /// With the better block, as a node that is still catching up with the chain, or that is frozen.
    AfterAWait,
}

impl PatientNode {
    fn sibling(&self, interface: InterfaceId) -> Arc<PatientNode> {
        Arc::new(PatientNode {
            interface,
            ..self.clone()
        })
    }

    fn give(call: &mut IncomingCall<'_>, object: Arc<dyn Capability>) -> Result<(), WireError> {
        let root = call.results().init_root(construct_struct::SIZE)?;
        call.results()
            .set_capability(root, pointer_result::RESULT, object)
    }

    fn give_header(&self, call: &mut IncomingCall<'_>) -> Result<(), WireError> {
        self.events.send("header").unwrap();
        let root = call.results().init_root(pointer_result::SIZE)?;
        call.results()
            .set_data(root, pointer_result::RESULT, &HEADER)
    }

    fn wait_for_a_better_block(&self) {
        self.events.send("wait begins").unwrap();
        // Coming too late is what the events show: the test then sees them in another order.
        self.better_block
            .lock()
            .unwrap()
            .recv_timeout(LONGEST_WAIT)
            .ok();
        self.events.send("wait ends").unwrap();
    }

    fn serve(&self, call: &mut IncomingCall<'_>) -> Result<(), WireError> {
        match call.method() {
            CONSTRUCT => {
                let thread_map = call.thread_map();
                PatientNode::give(call, thread_map)
            }
            MAKE_MINING => PatientNode::give(call, self.sibling(MINING)),
            CREATE_NEW_BLOCK => {
                if self.first_block == FirstBlock::AfterAWait {
                    self.wait_for_a_better_block();
                }
                PatientNode::give(call, self.sibling(BLOCK_TEMPLATE))
            }
            GET_BLOCK_HEADER => self.give_header(call),
            WAIT_NEXT => {
                self.wait_for_a_better_block();
                PatientNode::give(call, self.sibling(BLOCK_TEMPLATE))
            }
            _ => Ok(()),
        }
    }
}

impl Capability for PatientNode {
    fn interface(&self) -> InterfaceId {
        self.interface
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        self.serve(call)
            .map_err(|error| ExceptionInfo::failed(error.to_string()))
    }
}

/// The node, listening on a socket of the disk as a real one does.
struct Listening {
    socket: PathBuf,
    bring_better_block: Sender<()>,
    events: Receiver<&'static str>,
    server: JoinHandle<()>,
}

impl Listening {
    /// `name` keeps the sockets of the tests apart.
    fn start(name: &str) -> Listening {
        Listening::start_giving(name, FirstBlock::AtOnce)
    }

    fn start_giving(name: &str, first_block: FirstBlock) -> Listening {
        let socket = test_folders::own_folder().join(format!("{name}-{}.sock", std::process::id()));
        let listener = UnixListener::bind(&socket).unwrap();
        let (bring_better_block, better_block) = channel();
        let (event_sender, events) = channel();
        let init = PatientNode {
            interface: INIT,
            better_block: Arc::new(Mutex::new(better_block)),
            events: event_sender,
            first_block,
        };
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            serve_connection(stream, Arc::new(init), ServerSettings::new("node")).unwrap();
        });
        Listening {
            socket,
            bring_better_block,
            events,
            server,
        }
    }

    fn next_event(&self) -> &'static str {
        self.events.recv_timeout(LONGEST_WAIT * 2).unwrap()
    }

    fn end(self, node: &NodeConnection) {
        node.close();
        self.server.join().unwrap();
        std::fs::remove_file(self.socket).unwrap();
    }
}

fn new_template(mining: &MiningClient) -> BlockTemplateClient {
    let created = mining.create_new_block(CreateOptions::default(), None);
    created.unwrap().unwrap()
}

#[test]
fn passing_a_miner_works_while_another_client_waits() {
    let listening = Listening::start("two-clients");
    let node = NodeConnection::connect(&listening.socket, "miner").unwrap();
    let mined = new_template(&node.make_mining().unwrap());
    let best_so_far = new_template(&node.make_mining().unwrap());

    let watcher = std::thread::spawn(move || best_so_far.wait_next(WaitOptions::default()));
    assert_eq!(listening.next_event(), "wait begins");
    let header = mined.get_block_header().unwrap();
    assert_eq!(listening.next_event(), "header");
    listening.bring_better_block.send(()).unwrap();

    assert_eq!(header, HEADER);
    assert_eq!(listening.next_event(), "wait ends");
    assert!(watcher.join().unwrap().unwrap().is_some());
    listening.end(&node);
}

#[test]
fn neutral_the_calls_of_one_client_keep_their_order() {
    let listening = Listening::start("one-client");
    let node = NodeConnection::connect(&listening.socket, "miner").unwrap();
    let template = new_template(&node.make_mining().unwrap());

    let waiting = template.send_wait_next(WaitOptions::default()).unwrap();
    assert_eq!(listening.next_event(), "wait begins");
    let miner = std::thread::spawn(move || template.get_block_header());
    let answered_early = listening.events.recv_timeout(LONG_ENOUGH_TO_ANSWER);
    listening.bring_better_block.send(()).unwrap();

    assert_eq!(answered_early, Err(RecvTimeoutError::Timeout));
    assert_eq!(listening.next_event(), "wait ends");
    assert_eq!(listening.next_event(), "header");
    assert_eq!(miner.join().unwrap().unwrap(), HEADER);
    waiting.wait().unwrap();
    listening.end(&node);
}

#[test]
fn inverse_a_style_chosen_by_hand_gives_the_same_answers() {
    for style in [ConnectStyle::Libmultiprocess, ConnectStyle::AwaitingThreads] {
        let listening = Listening::start(&format!("{style:?}"));

        let node = NodeConnection::connect_in_style(&listening.socket, "miner", style).unwrap();
        let template = new_template(&node.make_mining().unwrap());

        assert_eq!(template.get_block_header().unwrap(), HEADER, "{style:?}");
        listening.end(&node);
    }
}

#[test]
fn breaking_a_socket_where_nothing_listens_says_so() {
    let nowhere = Path::new("/no/such/folder/node.sock");

    let error = NodeConnection::connect(nowhere, "miner").unwrap_err();

    assert!(matches!(error, ClientError::Socket(_)), "{error:?}");
    assert_eq!(
        error.to_string(),
        "socket: No such file or directory (os error 2)"
    );
}

/// What listens takes the connection and never says a word.
#[test]
fn breaking_a_socket_that_says_nothing_ends_the_patience() {
    let socket = test_folders::own_folder().join(format!("mute-{}.sock", std::process::id()));
    let mute = UnixListener::bind(&socket).unwrap();

    let error =
        NodeConnection::connect_within(&socket, "miner", LONG_ENOUGH_TO_ANSWER).unwrap_err();

    assert!(matches!(error, ClientError::TimedOut), "{error:?}");
    drop(mute);
    std::fs::remove_file(&socket).unwrap();
}

/// The node was told to wait a while, and never came back: the patience is counted from the end of that while.
#[test]
fn breaking_a_node_that_freezes_while_it_waits_is_noticed() {
    let listening = Listening::start("frozen");
    let node =
        NodeConnection::connect_within(&listening.socket, "miner", LONG_ENOUGH_TO_ANSWER).unwrap();
    let template = new_template(&node.make_mining().unwrap());
    let told_to_wait = LONG_ENOUGH_TO_ANSWER * 3;
    let options = WaitOptions {
        timeout_ms: Some(told_to_wait.as_secs_f64() * 1_000.0),
        ..WaitOptions::default()
    };
    let start = Instant::now();

    let error = template.wait_next(options).unwrap_err();

    assert!(matches!(error, ClientError::TimedOut), "{error:?}");
    assert!(start.elapsed() >= told_to_wait + LONG_ENOUGH_TO_ANSWER);
    listening.bring_better_block.send(()).unwrap();
    listening.end(&node);
}

/// A wait without an end is one that the miner asked for: the patience does not cut it.
#[test]
fn neutral_a_wait_without_an_end_outlasts_the_patience() {
    let listening = Listening::start("outlasts");
    let node =
        NodeConnection::connect_within(&listening.socket, "miner", LONG_ENOUGH_TO_ANSWER).unwrap();
    let template = new_template(&node.make_mining().unwrap());

    let watcher = std::thread::spawn(move || template.wait_next(WaitOptions::default()));
    assert_eq!(listening.next_event(), "wait begins");
    std::thread::sleep(LONG_ENOUGH_TO_ANSWER * 2);
    listening.bring_better_block.send(()).unwrap();

    assert!(watcher.join().unwrap().unwrap().is_some());
    listening.end(&node);
}

/// Waiting for a block alone is the default: a miner who wants the fees too says from how much.
#[test]
fn derived_the_default_wait_has_no_end_and_ignores_the_fees() {
    let options = WaitOptions::default();

    assert_eq!(options.timeout_ms, None);
    assert_eq!(options.fee_threshold_sats, None);
}

/// The call that a miner makes most, as the README writes it: the patience holds for it too, whatever the node may wait.
#[test]
fn breaking_a_node_that_freezes_while_it_makes_a_block_is_noticed() {
    for (index, cooldown) in [None, Some(true), Some(false)].into_iter().enumerate() {
        let listening = Listening::start_giving(&format!("fr-{index}"), FirstBlock::AfterAWait);
        let node =
            NodeConnection::connect_within(&listening.socket, "miner", LONG_ENOUGH_TO_ANSWER)
                .unwrap();
        let mining = node.make_mining().unwrap();
        let start = Instant::now();

        let made = mining.create_new_block(CreateOptions::default(), cooldown);

        assert!(matches!(made, Err(ClientError::TimedOut)), "{made:?}");
        assert!(start.elapsed() < LONGEST_WAIT, "{:?}", start.elapsed());
        listening.bring_better_block.send(()).unwrap();
        listening.end(&node);
    }
}

/// Without a patience, the block is waited for, for as long as the node catches up.
#[test]
fn neutral_a_block_that_comes_late_is_waited_for_without_a_patience() {
    let listening = Listening::start_giving("late", FirstBlock::AfterAWait);
    let node = NodeConnection::connect(&listening.socket, "miner").unwrap();
    let mining = node.make_mining().unwrap();

    let miner = std::thread::spawn(move || mining.create_new_block(CreateOptions::default(), None));
    assert_eq!(listening.next_event(), "wait begins");
    std::thread::sleep(LONG_ENOUGH_TO_ANSWER * 2);
    listening.bring_better_block.send(()).unwrap();

    assert!(miner.join().unwrap().unwrap().is_some());
    listening.end(&node);
}

/// What is left until a date that has passed is less than nothing, and what is not a number is no time: neither is a wait
/// without an end.
#[test]
fn breaking_a_wait_below_zero_keeps_the_patience() {
    let listening = Listening::start("below-zero");
    let node =
        NodeConnection::connect_within(&listening.socket, "miner", LONG_ENOUGH_TO_ANSWER).unwrap();
    let template = new_template(&node.make_mining().unwrap());

    for timeout_ms in [-1.0, f64::NEG_INFINITY, f64::NAN] {
        let start = Instant::now();
        let error = template
            .wait_next(WaitOptions {
                timeout_ms: Some(timeout_ms),
                ..WaitOptions::default()
            })
            .unwrap_err();
        assert!(matches!(error, ClientError::TimedOut), "{error:?}");
        assert!(start.elapsed() < LONGEST_WAIT, "{timeout_ms}");
        listening.bring_better_block.send(()).unwrap();
    }
    listening.end(&node);
}
