// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The client of a node, call by call, against a node made by hand: it writes down what each call
//! holds, and gives answers that the client must bring back whole.

use std::fmt::Debug;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use bitcoin2050_ipc::node_client::{
    BlockTemplateClient, CheckOptions, ConnectStyle, CreateOptions, MiningClient, NodeConnection,
    Solution, Verdict, WaitOptions,
};
use bitcoin2050_ipc::rpc::client::ClientError;
use bitcoin2050_ipc::rpc::server::{Capability, IncomingCall, ServerSettings, serve_connection};
use bitcoin2050_ipc::rpc::{ExceptionInfo, ExceptionKind};
use bitcoin2050_ipc::schema::common::block_ref;
use bitcoin2050_ipc::schema::echo::{ECHO, ECHO_METHOD, echo_params};
use bitcoin2050_ipc::schema::init::{
    CONSTRUCT, INIT, MAKE_ECHO, MAKE_MINING, MAKE_MINING_OLD_2, MAKE_MINING_OLD_2_ERROR,
    construct_struct,
};
use bitcoin2050_ipc::schema::mining::{
    BLOCK_TEMPLATE, CHECK_BLOCK, CREATE_NEW_BLOCK, GET_BLOCK, GET_BLOCK_HEADER,
    GET_COINBASE_MERKLE_PATH, GET_COINBASE_TX, GET_TIP, GET_TRANSACTIONS_BY_TXID,
    GET_TRANSACTIONS_BY_WITNESS_ID, GET_TX_FEES, GET_TX_SIGOPS, IS_INITIAL_BLOCK_DOWNLOAD,
    IS_TEST_CHAIN, MINING, SUBMIT_BLOCK, SUBMIT_SOLUTION, SUBMIT_SOLUTION_OLD_7, WAIT_NEXT,
    WAIT_TIP_CHANGED, block_check_options, block_create_options, block_wait_options,
    check_block_params, coinbase_tx, create_new_block_params, get_tip_results,
    get_transactions_params, submit_block_params, submit_solution_params, wait_next_params,
    wait_tip_changed_params,
};
use bitcoin2050_ipc::schema::rpc_interface::{RPC, execute_rpc_params};
use bitcoin2050_ipc::schema::{InterfaceId, bool_result, pointer_result, verdict_results};
use bitcoin2050_ipc::wire::WireError;
use bitcoin2050_ipc::wire::reader::PointerReader;

const TIP_HASH: [u8; 32] = [0x11; 32];
const NEXT_HASH: [u8; 32] = [0x22; 32];
const HEADER: [u8; 80] = [0x33; 80];
const BLOCK: [u8; 5] = [1, 2, 3, 4, 5];
const REASON: &str = "bad-cb-amount";
const DETAIL: &str = "coinbase pays too much";
const STYLES: [ConnectStyle; 2] = [ConnectStyle::Libmultiprocess, ConnectStyle::AwaitingThreads];

/// What the node was asked, call by call.
type Heard = Arc<Mutex<Vec<String>>>;
type Served = Result<(), WireError>;

/// How the node answers from now on: `Yes` is true and an object, `Nothing` is false and none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Yes,
    Nothing,
}

/// The objects of the node, each of the interface it serves.
#[derive(Clone)]
struct HandMade {
    interface: InterfaceId,
    answer: Arc<Mutex<Answer>>,
    heard: Heard,
}

impl HandMade {
    fn sibling(&self, interface: InterfaceId) -> Arc<HandMade> {
        Arc::new(HandMade {
            interface,
            ..self.clone()
        })
    }

    fn is_yes(&self) -> bool {
        *self.answer.lock().unwrap() == Answer::Yes
    }

    fn note(&self, call: &IncomingCall<'_>, params: &dyn Debug) {
        let line = format!("{} {params:?}", call.method().name);
        self.heard.lock().unwrap().push(line);
    }

    fn serve(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let method = call.method();
        let refusal = |reason: &str| Err(ExceptionInfo::failed(reason.to_owned()));
        let served = match self.interface {
            INIT if method == MAKE_MINING_OLD_2 => return refusal(MAKE_MINING_OLD_2_ERROR),
            INIT => self.serve_init(call),
            MINING => self.serve_mining(call),
            BLOCK_TEMPLATE => self.serve_template(call),
            ECHO => self.serve_echo(call),
            RPC => self.serve_rpc(call),
            _ => Ok(()),
        };
        served.map_err(|error| ExceptionInfo::failed(error.to_string()))
    }

    fn serve_init(&self, call: &mut IncomingCall<'_>) -> Served {
        let method = call.method();
        let object: Arc<dyn Capability> = match method {
            CONSTRUCT => call.thread_map(),
            MAKE_MINING => self.sibling(MINING),
            MAKE_ECHO => self.sibling(ECHO),
            _ => self.sibling(RPC),
        };
        let root = call.results().init_root(construct_struct::SIZE)?;
        call.results()
            .set_capability(root, pointer_result::RESULT, object)
    }

    fn serve_mining(&self, call: &mut IncomingCall<'_>) -> Served {
        match call.method() {
            GET_TIP => self.give_tip(call),
            WAIT_TIP_CHANGED => {
                let params = call.params();
                let current_tip = params.pointer(wait_tip_changed_params::CURRENT_TIP);
                let current_tip = current_tip.data_or_empty()?.to_vec();
                let timeout_ms = params.get(wait_tip_changed_params::TIMEOUT_MS);
                self.note(call, &(current_tip, timeout_ms));
                self.give_next_tip(call)
            }
            CREATE_NEW_BLOCK => {
                let params = call.params();
                let options = params
                    .pointer(create_new_block_params::OPTIONS)
                    .struct_value()?;
                let asked = (
                    options.get(block_create_options::USE_MEMPOOL),
                    options.get(block_create_options::BLOCK_RESERVED_WEIGHT),
                    options.get(block_create_options::COINBASE_OUTPUT_MAX_ADDITIONAL_SIGOPS),
                    params.get(create_new_block_params::COOLDOWN),
                );
                self.note(call, &asked);
                self.give_template(call)
            }
            CHECK_BLOCK => {
                let params = call.params();
                let block = params.pointer(check_block_params::BLOCK).data_or_empty()?;
                let options = params.pointer(check_block_params::OPTIONS).struct_value()?;
                let asked = (
                    block.to_vec(),
                    options.get(block_check_options::CHECK_MERKLE_ROOT),
                    options.get(block_check_options::CHECK_POW),
                );
                self.note(call, &asked);
                self.give_verdict(call)
            }
            SUBMIT_BLOCK => {
                let block = call.params().pointer(submit_block_params::BLOCK);
                self.note(call, &block.data_or_empty()?.to_vec());
                self.give_verdict(call)
            }
            GET_TRANSACTIONS_BY_TXID | GET_TRANSACTIONS_BY_WITNESS_ID => {
                let identifiers = call.params().pointer(get_transactions_params::IDENTIFIERS);
                self.note(call, &data_list(&identifiers)?);
                give_data_list(call, &[&[0xaa, 0xbb], &[], &[0xcc]])
            }
            IS_TEST_CHAIN | IS_INITIAL_BLOCK_DOWNLOAD => self.give_bool(call),
            _ => {
                self.note(call, &());
                Ok(())
            }
        }
    }

    fn serve_template(&self, call: &mut IncomingCall<'_>) -> Served {
        match call.method() {
            GET_BLOCK_HEADER => give_data(call, &HEADER),
            GET_BLOCK => give_data(call, &BLOCK),
            GET_TX_FEES => give_numbers(call, &[1_000, -5, i64::MAX]),
            GET_TX_SIGOPS => give_numbers(call, &[4, 0]),
            GET_COINBASE_TX => self.give_coinbase(call),
            GET_COINBASE_MERKLE_PATH => give_data_list(call, &[&TIP_HASH, &NEXT_HASH]),
            SUBMIT_SOLUTION | SUBMIT_SOLUTION_OLD_7 => {
                let params = call.params();
                let coinbase = params.pointer(submit_solution_params::COINBASE);
                let asked = (
                    params.get(submit_solution_params::VERSION),
                    params.get(submit_solution_params::TIMESTAMP),
                    params.get(submit_solution_params::NONCE),
                    coinbase.data_or_empty()?.to_vec(),
                );
                self.note(call, &asked);
                if call.method() == SUBMIT_SOLUTION_OLD_7 {
                    return self.give_bool(call);
                }
                self.give_verdict(call)
            }
            WAIT_NEXT => {
                let options = call
                    .params()
                    .pointer(wait_next_params::OPTIONS)
                    .struct_value()?;
                let asked = (
                    options.get(block_wait_options::TIMEOUT_MS),
                    options.get(block_wait_options::FEE_THRESHOLD_SATS),
                );
                self.note(call, &asked);
                self.give_template(call)
            }
            _ => {
                self.note(call, &());
                Ok(())
            }
        }
    }

    fn serve_echo(&self, call: &mut IncomingCall<'_>) -> Served {
        if call.method() != ECHO_METHOD {
            self.note(call, &());
            return Ok(());
        }
        let text = call.params().pointer(echo_params::ECHO).text()?.to_owned();
        give_text(call, &text)
    }

    fn serve_rpc(&self, call: &mut IncomingCall<'_>) -> Served {
        let params = call.params();
        let asked = [
            execute_rpc_params::REQUEST,
            execute_rpc_params::URI,
            execute_rpc_params::USER,
        ]
        .map(|field| params.pointer(field).text().unwrap().to_owned());
        self.note(call, &asked);
        give_text(call, "{\"result\":1}")
    }

    fn give_bool(&self, call: &mut IncomingCall<'_>) -> Served {
        let root = call.results().init_root(bool_result::SIZE)?;
        call.results().set(root, bool_result::RESULT, self.is_yes())
    }

    fn give_tip(&self, call: &mut IncomingCall<'_>) -> Served {
        let results = call.results();
        let root = results.init_root(get_tip_results::SIZE)?;
        results.set(root, get_tip_results::HAS_RESULT, self.is_yes())?;
        let tip = results.init_struct(root, get_tip_results::RESULT, block_ref::SIZE)?;
        results.set_data(tip, block_ref::HASH, &TIP_HASH)?;
        results.set(tip, block_ref::HEIGHT, 840_000)
    }

    fn give_next_tip(&self, call: &mut IncomingCall<'_>) -> Served {
        let results = call.results();
        let root = results.init_root(pointer_result::SIZE)?;
        if !self.is_yes() {
            return Ok(());
        }
        let tip = results.init_struct(root, pointer_result::RESULT, block_ref::SIZE)?;
        results.set_data(tip, block_ref::HASH, &NEXT_HASH)?;
        results.set(tip, block_ref::HEIGHT, 840_001)
    }

    fn give_template(&self, call: &mut IncomingCall<'_>) -> Served {
        let root = call.results().init_root(pointer_result::SIZE)?;
        if !self.is_yes() {
            return Ok(());
        }
        let template = self.sibling(BLOCK_TEMPLATE);
        call.results()
            .set_capability(root, pointer_result::RESULT, template)
    }

    fn give_verdict(&self, call: &mut IncomingCall<'_>) -> Served {
        let results = call.results();
        let root = results.init_root(verdict_results::SIZE)?;
        results.set(root, verdict_results::RESULT, self.is_yes())?;
        if self.is_yes() {
            return Ok(());
        }
        results.set_text(root, verdict_results::REASON, REASON)?;
        results.set_text(root, verdict_results::DEBUG, DETAIL)
    }

    /// Without a witness when the answer is `Nothing`.
    fn give_coinbase(&self, call: &mut IncomingCall<'_>) -> Served {
        let results = call.results();
        let root = results.init_root(pointer_result::SIZE)?;
        let coinbase = results.init_struct(root, pointer_result::RESULT, coinbase_tx::SIZE)?;
        results.set(coinbase, coinbase_tx::VERSION, 2)?;
        results.set(coinbase, coinbase_tx::SEQUENCE, 0xffff_fffe)?;
        results.set_data(
            coinbase,
            coinbase_tx::SCRIPT_SIG_PREFIX,
            &[3, 0x41, 0xd1, 0x0c],
        )?;
        if self.is_yes() {
            results.set_data(coinbase, coinbase_tx::WITNESS, &[0; 32])?;
        }
        results.set(
            coinbase,
            coinbase_tx::BLOCK_REWARD_REMAINING_SATS,
            312_500_000,
        )?;
        results.set_data_list(coinbase, coinbase_tx::REQUIRED_OUTPUTS, &[[0x6a, 0x24]])?;
        results.set(coinbase, coinbase_tx::LOCK_TIME, 840_000)
    }
}

fn give_data(call: &mut IncomingCall<'_>, bytes: &[u8]) -> Served {
    let root = call.results().init_root(pointer_result::SIZE)?;
    call.results().set_data(root, pointer_result::RESULT, bytes)
}

fn give_text(call: &mut IncomingCall<'_>, text: &str) -> Served {
    let root = call.results().init_root(pointer_result::SIZE)?;
    call.results().set_text(root, pointer_result::RESULT, text)
}

fn give_numbers(call: &mut IncomingCall<'_>, numbers: &[i64]) -> Served {
    let root = call.results().init_root(pointer_result::SIZE)?;
    call.results()
        .set_eight_byte_list(root, pointer_result::RESULT, numbers)
}

fn give_data_list(call: &mut IncomingCall<'_>, items: &[&[u8]]) -> Served {
    let root = call.results().init_root(pointer_result::SIZE)?;
    call.results()
        .set_data_list(root, pointer_result::RESULT, items)
}

fn data_list(pointer: &PointerReader<'_>) -> Result<Vec<Vec<u8>>, WireError> {
    let mut items = Vec::new();
    if let Some(list) = pointer.pointer_list()? {
        for index in 0..list.len() {
            items.push(list.get(index).unwrap().data_or_empty()?.to_vec());
        }
    }
    Ok(items)
}

impl Capability for HandMade {
    fn interface(&self) -> InterfaceId {
        self.interface
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        self.serve(call)
    }
}

/// A client connected to a node made by hand.
struct Session {
    node: NodeConnection,
    answer: Arc<Mutex<Answer>>,
    heard: Heard,
    server: JoinHandle<()>,
}

impl Session {
    fn start(style: ConnectStyle, first_answer: Answer) -> Session {
        let heard = Heard::default();
        let answer = Arc::new(Mutex::new(first_answer));
        let init = HandMade {
            interface: INIT,
            answer: Arc::clone(&answer),
            heard: Arc::clone(&heard),
        };
        let (server_end, client_end) = UnixStream::pair().unwrap();
        let server = std::thread::spawn(move || {
            let settings = ServerSettings::new("node");
            serve_connection(server_end, Arc::new(init), settings).unwrap();
        });
        let node = NodeConnection::over(client_end, "calls", style).unwrap();
        Session {
            node,
            answer,
            heard,
            server,
        }
    }

    fn now_answers(&self, answer: Answer) {
        *self.answer.lock().unwrap() = answer;
    }

    fn mining(&self) -> MiningClient {
        self.node.make_mining().unwrap()
    }

    fn template(&self) -> BlockTemplateClient {
        let created = self
            .mining()
            .create_new_block(CreateOptions::default(), None);
        self.heard.lock().unwrap().clear();
        created.unwrap().unwrap()
    }

    /// What the node was asked since the last time.
    fn heard(&self) -> Vec<String> {
        std::mem::take(&mut *self.heard.lock().unwrap())
    }

    fn end(self) {
        self.node.close();
        self.server.join().unwrap();
    }
}

fn accepted() -> (bool, &'static str, &'static str) {
    (true, "", "")
}

fn refused() -> (bool, &'static str, &'static str) {
    (false, REASON, DETAIL)
}

fn parts(verdict: &Verdict) -> (bool, &str, &str) {
    (verdict.result, &verdict.reason, &verdict.debug)
}

#[test]
fn passing_the_state_of_the_chain_is_brought_back() {
    for style in STYLES {
        let session = Session::start(style, Answer::Yes);
        let mining = session.mining();

        let tip = mining.get_tip().unwrap().unwrap();
        assert_eq!((tip.hash, tip.height), (TIP_HASH.to_vec(), 840_000));
        let next = mining.wait_tip_changed(&TIP_HASH, Some(250.5)).unwrap();
        let next = next.unwrap();
        assert_eq!((next.hash, next.height), (NEXT_HASH.to_vec(), 840_001));
        assert!(mining.is_test_chain().unwrap());
        assert!(mining.is_initial_block_download().unwrap());

        let asked = format!("waitTipChanged ({TIP_HASH:?}, 250.5)");
        assert_eq!(session.heard(), [asked]);
        session.end();
    }
}

/// No tip yet, nothing changed in time, no template: `None`, and not an empty object.
#[test]
fn neutral_what_the_node_does_not_have_is_none() {
    let session = Session::start(ConnectStyle::Libmultiprocess, Answer::Nothing);
    let mining = session.mining();

    assert_eq!(mining.get_tip().unwrap(), None);
    assert_eq!(mining.wait_tip_changed(&TIP_HASH, None).unwrap(), None);
    let created = mining.create_new_block(CreateOptions::default(), None);
    assert!(created.unwrap().is_none());
    assert!(!mining.is_test_chain().unwrap());
    assert!(!mining.is_initial_block_download().unwrap());
    session.end();
}

/// An option left alone takes the default of the schema on the side of the node.
#[test]
fn neutral_an_option_left_alone_keeps_its_default() {
    let session = Session::start(ConnectStyle::AwaitingThreads, Answer::Yes);
    let mining = session.mining();

    mining.wait_tip_changed(&[], None).unwrap();
    let template = mining.create_new_block(CreateOptions::default(), None);
    mining.check_block(&[], CheckOptions::default()).unwrap();
    template
        .unwrap()
        .unwrap()
        .wait_next(WaitOptions::default())
        .unwrap();

    let expected = [
        format!("waitTipChanged ([], {:?})", f64::MAX),
        "createNewBlock (true, 8000, 400, true)".to_owned(),
        "checkBlock ([], true, true)".to_owned(),
        format!("waitNext ({:?}, 2100000000000000)", f64::MAX),
    ];
    assert_eq!(session.heard(), expected);
    session.end();
}

#[test]
fn inverse_every_option_set_reaches_the_node() {
    let session = Session::start(ConnectStyle::Libmultiprocess, Answer::Yes);
    let mining = session.mining();
    let create = CreateOptions {
        use_mempool: Some(false),
        block_reserved_weight: Some(9_000),
        coinbase_output_max_additional_sigops: Some(7),
    };
    let check = CheckOptions {
        check_merkle_root: Some(false),
        check_pow: Some(false),
    };
    let wait = WaitOptions {
        timeout_ms: Some(1.5),
        fee_threshold_sats: Some(-3),
    };

    let template = mining.create_new_block(create, Some(false));
    mining.check_block(&BLOCK, check).unwrap();
    let next = template.unwrap().unwrap().wait_next(wait).unwrap();

    assert_eq!(next.unwrap().get_block().unwrap(), BLOCK);
    let expected = [
        "createNewBlock (false, 9000, 7, false)",
        "checkBlock ([1, 2, 3, 4, 5], false, false)",
        "waitNext (1.5, -3)",
    ];
    assert_eq!(session.heard(), expected);
    session.end();
}

#[test]
fn passing_a_block_checked_or_submitted_gets_its_verdict() {
    for (answer, expected) in [(Answer::Yes, accepted()), (Answer::Nothing, refused())] {
        let session = Session::start(ConnectStyle::AwaitingThreads, answer);
        let mining = session.mining();

        let checked = mining.check_block(&BLOCK, CheckOptions::default()).unwrap();
        let submitted = mining.submit_block(&BLOCK).unwrap();

        assert_eq!(parts(&checked), expected);
        assert_eq!(parts(&submitted), expected);
        assert_eq!(session.heard()[1], "submitBlock [1, 2, 3, 4, 5]");
        session.end();
    }
}

/// One item for each identifier, empty when the node does not have the transaction.
#[test]
fn passing_transactions_are_asked_by_their_identifiers() {
    let session = Session::start(ConnectStyle::AwaitingThreads, Answer::Yes);
    let mining = session.mining();
    let identifiers = [vec![1, 2], vec![3], vec![4, 5]];
    let expected = [vec![0xaa, 0xbb], vec![], vec![0xcc]];

    assert_eq!(
        mining.get_transactions_by_txid(&identifiers).unwrap(),
        expected
    );
    assert_eq!(
        mining.get_transactions_by_witness_id(&identifiers).unwrap(),
        expected
    );

    let heard = session.heard();
    assert_eq!(heard[0], "getTransactionsByTxID [[1, 2], [3], [4, 5]]");
    assert_eq!(heard[1], "getTransactionsByWitnessID [[1, 2], [3], [4, 5]]");
    session.end();
}

#[test]
fn passing_every_part_of_a_template_is_brought_back() {
    let session = Session::start(ConnectStyle::Libmultiprocess, Answer::Yes);
    let template = session.template();

    assert_eq!(template.get_block_header().unwrap(), HEADER);
    assert_eq!(template.get_block().unwrap(), BLOCK);
    assert_eq!(template.get_tx_fees().unwrap(), [1_000, -5, i64::MAX]);
    assert_eq!(template.get_tx_sigops().unwrap(), [4, 0]);
    assert_eq!(
        template.get_coinbase_merkle_path().unwrap(),
        [TIP_HASH, NEXT_HASH]
    );
    let coinbase = template.get_coinbase_tx().unwrap();
    assert_eq!((coinbase.version, coinbase.sequence), (2, 0xffff_fffe));
    assert_eq!(coinbase.script_sig_prefix, [3, 0x41, 0xd1, 0x0c]);
    assert_eq!(coinbase.witness, Some(vec![0; 32]));
    assert_eq!(coinbase.block_reward_remaining_sats, 312_500_000);
    assert_eq!(coinbase.required_outputs, [[0x6a, 0x24]]);
    assert_eq!(coinbase.lock_time, 840_000);
    session.end();
}

/// A coinbase without a witness is not one with an empty witness.
#[test]
fn neutral_a_coinbase_without_a_witness_says_so() {
    let session = Session::start(ConnectStyle::AwaitingThreads, Answer::Yes);
    let template = session.template();
    session.now_answers(Answer::Nothing);

    assert_eq!(template.get_coinbase_tx().unwrap().witness, None);
    assert!(
        template
            .wait_next(WaitOptions::default())
            .unwrap()
            .is_none()
    );
    session.end();
}

/// A solution goes field by field, to the method of today and to that of older clients.
#[test]
fn inverse_a_solution_reaches_the_node_field_by_field() {
    let session = Session::start(ConnectStyle::Libmultiprocess, Answer::Yes);
    let template = session.template();
    let solution = Solution {
        version: 0x2000_0000,
        timestamp: 1_700_000_000,
        nonce: 42,
        coinbase: &[9, 8, 7],
    };
    for (answer, expected) in [(Answer::Yes, accepted()), (Answer::Nothing, refused())] {
        session.now_answers(answer);

        let verdict = template.submit_solution(&solution).unwrap();
        let of_older_clients = template.submit_solution_old_7(&solution).unwrap();

        assert_eq!(parts(&verdict), expected);
        assert_eq!(of_older_clients, expected.0);
        let fields = "(536870912, 1700000000, 42, [9, 8, 7])";
        let asked = ["submitSolution", "submitSolutionOld7"].map(|name| format!("{name} {fields}"));
        assert_eq!(session.heard(), asked);
    }
    session.end();
}

/// The calls that bring nothing back still have to reach the node.
#[test]
fn derived_calls_without_an_answer_are_made() {
    let session = Session::start(ConnectStyle::Libmultiprocess, Answer::Yes);
    let mining = session.mining();
    let template = session.template();
    let echo = session.node.make_echo().unwrap();

    mining.interrupt().unwrap();
    template.interrupt_wait().unwrap();
    template.destroy().unwrap();
    echo.destroy().unwrap();

    let expected = [
        "interrupt ()",
        "interruptWait ()",
        "destroy ()",
        "destroy ()",
    ];
    assert_eq!(session.heard(), expected);
    session.end();
}

#[test]
fn passing_a_request_for_the_rpc_goes_with_its_path_and_its_user() {
    let session = Session::start(ConnectStyle::AwaitingThreads, Answer::Yes);
    let rpc = session.node.make_rpc().unwrap();

    let reply = rpc.execute("{\"method\":\"uptime\"}", "/wallet/a", "miner");

    assert_eq!(reply.unwrap(), "{\"result\":1}");
    let asked = r#"executeRpc ["{\"method\":\"uptime\"}", "/wallet/a", "miner"]"#;
    assert_eq!(session.heard(), [asked]);
    session.end();
}

#[test]
fn breaking_the_old_mining_interface_is_refused_with_the_reason_of_the_node() {
    let session = Session::start(ConnectStyle::Libmultiprocess, Answer::Yes);

    let refusal = session.node.make_mining_old_2().unwrap_err();

    let ClientError::Remote(exception) = refusal else {
        panic!("{refusal:?}");
    };
    assert_eq!(exception.kind, ExceptionKind::Failed);
    assert_eq!(exception.reason, MAKE_MINING_OLD_2_ERROR);
    session.end();
}

/// Each thread has the name it was asked under, and the calls of a client run on the one given.
#[test]
fn neutral_another_thread_changes_no_answer() {
    let session = Session::start(ConnectStyle::AwaitingThreads, Answer::Yes);
    let mining = session.mining();
    let second_thread = session.node.new_thread("second").unwrap();
    let name = session.node.thread_name(&second_thread).unwrap();
    assert!(name.ends_with("(from second)"), "{name}");

    let on_the_second = mining.on_thread(second_thread);

    assert_eq!(on_the_second.get_tip().unwrap(), mining.get_tip().unwrap());
    session.end();
}
