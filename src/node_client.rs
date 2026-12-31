// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A typed client of a node's interfaces (`Init`, `Mining`, `BlockTemplate`, `Echo`, `Rpc`), on
//! the blocking client ([`crate::rpc::client`]).
//!
//! A thread of the node answers its calls one by one: while [`BlockTemplateClient::wait_next`] waits, the
//! other calls of the same [`MiningClient`] wait too. [`NodeConnection::make_mining`] gives each client
//! a thread of its own, so one is asked for to wait, and another to mine.

use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::rpc::client::{
    ClientConnection, ClientError, ParamsBuilder, RemoteCapability, Response,
};
use crate::rpc::protocol::CapDescriptor;
use crate::schema::common::block_ref;
use crate::schema::echo::{DESTROY as ECHO_DESTROY, ECHO_METHOD, echo_params};
use crate::schema::init::{
    CONSTRUCT, MAKE_ECHO, MAKE_MINING, MAKE_MINING_OLD_2, MAKE_RPC, construct_struct,
};
use crate::schema::mining::{
    CHECK_BLOCK, CREATE_NEW_BLOCK, DESTROY, GET_BLOCK, GET_BLOCK_HEADER, GET_COINBASE_MERKLE_PATH,
    GET_COINBASE_TX, GET_TIP, GET_TRANSACTIONS_BY_TXID, GET_TRANSACTIONS_BY_WITNESS_ID,
    GET_TX_FEES, GET_TX_SIGOPS, INTERRUPT, INTERRUPT_WAIT, IS_INITIAL_BLOCK_DOWNLOAD,
    IS_TEST_CHAIN, SUBMIT_BLOCK, SUBMIT_SOLUTION, SUBMIT_SOLUTION_OLD_7, WAIT_NEXT,
    WAIT_TIP_CHANGED, block_check_options, block_create_options, block_wait_options,
    check_block_params, coinbase_tx, create_new_block_params, get_tip_results,
    get_transactions_params, submit_block_params, submit_solution_params, wait_next_params,
    wait_tip_changed_params,
};
use crate::schema::proxy::{GET_NAME, MAKE_THREAD, context, make_thread_params};
use crate::schema::rpc_interface::{EXECUTE_RPC, execute_rpc_params};
use crate::schema::{Method, bool_result, context_only_params, pointer_result, verdict_results};
use crate::wire::builder::StructSlot;
use crate::wire::reader::StructReader;
use crate::wire::{PointerField, StructSize, WireError};

/// How the client sets up its connection. [`NodeConnection::connect`] takes the first; the second is there
/// to try the other path of a server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectStyle {
    /// The C++ clients, built on libmultiprocess: their own `ThreadMap` passed to `construct`,
    /// `makeThread` pipelined into the next call, a `callbackThread` in every `Context`.
    Libmultiprocess,
    /// The Rust client of the Stratum V2 Reference Implementation: `construct` without a
    /// `ThreadMap`, `makeThread` awaited, no `callbackThread`.
    AwaitingThreads,
}

/// A connection to a node, with one server thread for its calls.
#[derive(Clone, Debug)]
pub struct NodeConnection {
    connection: Arc<ClientConnection>,
    init: RemoteCapability,
    thread_map: RemoteCapability,
    thread: RemoteCapability,
    callback_thread: Option<u32>,
}

/// The thread every call carries in its `Context`, and the client's callback thread.
#[derive(Clone, Debug)]
struct CallContext {
    thread: RemoteCapability,
    callback_thread: Option<u32>,
}

impl CallContext {
    fn write(
        &self,
        params: &mut ParamsBuilder,
        slot: StructSlot,
        field: PointerField,
    ) -> Result<(), WireError> {
        let context_slot = params.init_struct(slot, field, context::SIZE)?;
        params.set_remote(context_slot, context::THREAD, &self.thread)?;
        if let Some(callback) = self.callback_thread {
            params.set_capability(
                context_slot,
                context::CALLBACK_THREAD,
                CapDescriptor::SenderHosted(callback),
            )?;
        }
        Ok(())
    }

    /// Parameters made of this `Context` alone.
    fn only(&self, params: &mut ParamsBuilder) -> Result<(), WireError> {
        let root = params.init_root(context_only_params::SIZE)?;
        self.write(params, root, context_only_params::CONTEXT)
    }
}

/// How long what listens on a socket may take to say that it is a node.
const HELLO_PATIENCE: Duration = Duration::from_secs(30);

/// The time that a node was told to wait; `None` when it may wait for ever: it was given no time, or one too long to be
/// counted. A time below zero, what is left until a date that has passed, is none at all, and neither is what is not a
/// number.
fn duration_of(timeout_ms: Option<f64>) -> Option<Duration> {
    let seconds = (timeout_ms? / 1_000.0).max(0.0);
    Duration::try_from_secs_f64(seconds).ok()
}

/// The required capability of `response`'s pointer `field`.
fn required_capability(
    response: &Response,
    field: PointerField,
) -> Result<RemoteCapability, ClientError> {
    response.capability(field)?.ok_or_else(|| {
        let what = "the node gave nothing where an interface was expected: it may be stopping";
        ClientError::Protocol(what.to_owned())
    })
}

impl NodeConnection {
    /// Connects to the socket at `path`. The node calls this client `thread_name` in its log.
    ///
    /// Nothing proves which program answers on a socket: keep it in a folder that only its owner writes in,
    /// as the data folder of the node is.
    ///
    /// # Errors
    ///
    /// [`ClientError::Socket`] when nothing listens at `path`, and any other when what listens is not a node:
    /// [`ClientError::TimedOut`] when it says nothing for half a minute.
    pub fn connect(path: &Path, thread_name: &str) -> Result<NodeConnection, ClientError> {
        NodeConnection::connect_in_style(path, thread_name, ConnectStyle::Libmultiprocess)
    }

    /// [`NodeConnection::connect`], for a node that may freeze: neither this nor any call that follows waits
    /// longer than `patience` for its answer, as [`NodeConnection::set_patience`] says.
    ///
    /// # Errors
    ///
    /// As [`NodeConnection::connect`].
    pub fn connect_within(
        path: &Path,
        thread_name: &str,
        patience: Duration,
    ) -> Result<NodeConnection, ClientError> {
        let connection = ClientConnection::connect_within(path, patience)?;
        NodeConnection::set_up(connection, thread_name, ConnectStyle::Libmultiprocess)
    }

    /// The longest a call waits for its answer, from now on; `None`, the default, for ever. A node that is
    /// frozen says nothing and closes nothing: with this, its calls end in [`ClientError::TimedOut`]. Those that
    /// wait for a block or for better fees wait for what they were given, and this much more.
    pub fn set_patience(&self, patience: Option<Duration>) {
        self.connection.set_patience(patience);
    }

    /// Connects to the socket at `path` in `style`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] at any step.
    pub fn connect_in_style(
        path: &Path,
        thread_name: &str,
        style: ConnectStyle,
    ) -> Result<NodeConnection, ClientError> {
        let connection = ClientConnection::connect(path)?;
        NodeConnection::set_up_soon(connection, thread_name, style)
    }

    /// Sets up a server thread named `thread_name` on the connected `stream`, in `style`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] at any step.
    pub fn over(
        stream: std::os::unix::net::UnixStream,
        thread_name: &str,
        style: ConnectStyle,
    ) -> Result<NodeConnection, ClientError> {
        let connection = ClientConnection::over(stream)?;
        NodeConnection::set_up_soon(connection, thread_name, style)
    }

    /// [`NodeConnection::set_up`] in the time of a hello, then no limit.
    fn set_up_soon(
        connection: Arc<ClientConnection>,
        thread_name: &str,
        style: ConnectStyle,
    ) -> Result<NodeConnection, ClientError> {
        connection.set_patience(Some(HELLO_PATIENCE));
        let node = NodeConnection::set_up(connection, thread_name, style)?;
        node.set_patience(None);
        Ok(node)
    }

    fn set_up(
        connection: Arc<ClientConnection>,
        thread_name: &str,
        style: ConnectStyle,
    ) -> Result<NodeConnection, ClientError> {
        let init = connection
            .bootstrap()?
            .wait()?
            .content_capability()?
            .ok_or_else(|| ClientError::Protocol("a null bootstrap capability".to_owned()))?;
        let own_thread_map = match style {
            ConnectStyle::Libmultiprocess => Some(connection.new_export_id()),
            ConnectStyle::AwaitingThreads => None,
        };
        let construct = init.call(CONSTRUCT, |params| {
            let root = params.init_root(construct_struct::SIZE)?;
            if let Some(thread_map_id) = own_thread_map {
                params.set_capability(
                    root,
                    construct_struct::THREAD_MAP,
                    CapDescriptor::SenderHosted(thread_map_id),
                )?;
            }
            Ok(())
        })?;
        let thread_map = required_capability(&construct, construct_struct::THREAD_MAP)?;
        let callback_thread = own_thread_map.map(|_| connection.new_export_id());
        let thread = make_thread(&thread_map, thread_name)?.wait()?;
        let thread = required_capability(&thread, pointer_result::RESULT)?;
        Ok(NodeConnection {
            connection,
            init,
            thread_map,
            thread,
            callback_thread,
        })
    }

    fn context(&self) -> CallContext {
        CallContext {
            thread: self.thread.clone(),
            callback_thread: self.callback_thread,
        }
    }

    /// A new thread in the node, called `name` in its log.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn new_thread(&self, name: &str) -> Result<RemoteCapability, ClientError> {
        let response = make_thread(&self.thread_map, name)?.wait()?;
        required_capability(&response, pointer_result::RESULT)
    }

    /// The name the server gives `thread` (`Thread.getName`).
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn thread_name(&self, thread: &RemoteCapability) -> Result<String, ClientError> {
        let response = thread.call(GET_NAME, |params| {
            params.init_root(StructSize::new(0, 0)).map(|_| ())
        })?;
        response.read(|results| Ok(results.pointer(pointer_result::RESULT).text()?.to_owned()))
    }

    /// The thread this connection's calls run on.
    #[must_use]
    pub fn thread(&self) -> &RemoteCapability {
        &self.thread
    }

    /// The object that the node gives first, from which every other is asked.
    #[must_use]
    pub fn init(&self) -> &RemoteCapability {
        &self.init
    }

    /// The mining interface of the node, on a new thread there: the calls of two clients made here do not
    /// wait for each other. In [`ConnectStyle::AwaitingThreads`] they share the thread of the connection.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn make_mining(&self) -> Result<MiningClient, ClientError> {
        let context = match self.callback_thread {
            Some(_) => {
                let pending = make_thread(&self.thread_map, "mining")?;
                let promised = CallContext {
                    thread: pending.pipelined(&[pointer_result::RESULT.index()]),
                    callback_thread: self.callback_thread,
                };
                let mining = self
                    .init
                    .call(MAKE_MINING, |params| promised.only(params))?;
                let mining = required_capability(&mining, pointer_result::RESULT)?;
                let thread = required_capability(&pending.wait()?, pointer_result::RESULT)?;
                return Ok(MiningClient {
                    mining,
                    context: CallContext {
                        thread,
                        callback_thread: self.callback_thread,
                    },
                });
            }
            None => self.context(),
        };
        let response = self.init.call(MAKE_MINING, |params| context.only(params))?;
        Ok(MiningClient {
            mining: required_capability(&response, pointer_result::RESULT)?,
            context,
        })
    }

    /// The interface that gives back what it is told, to try a connection.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn make_echo(&self) -> Result<EchoClient, ClientError> {
        let context = self.context();
        let response = self.init.call(MAKE_ECHO, |params| context.only(params))?;
        Ok(EchoClient {
            echo: required_capability(&response, pointer_result::RESULT)?,
            context,
        })
    }

    /// The commands of the node, `getblockcount` and all the others.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn make_rpc(&self) -> Result<RpcClient, ClientError> {
        let context = self.context();
        let response = self.init.call(MAKE_RPC, |params| context.only(params))?;
        Ok(RpcClient {
            rpc: required_capability(&response, pointer_result::RESULT)?,
            context,
        })
    }

    /// The mining interface of older nodes, which today's answer with an error.
    ///
    /// # Errors
    ///
    /// [`ClientError::Remote`] with the node's error.
    pub fn make_mining_old_2(&self) -> Result<(), ClientError> {
        self.init.call(MAKE_MINING_OLD_2, |params| {
            params.init_root(StructSize::new(0, 0)).map(|_| ())
        })?;
        Ok(())
    }

    /// Closes the connection.
    pub fn close(&self) {
        self.connection.close();
    }
}

/// `ThreadMap.makeThread(name)`, sent.
fn make_thread(
    thread_map: &RemoteCapability,
    name: &str,
) -> Result<crate::rpc::client::PendingCall, ClientError> {
    thread_map.send(MAKE_THREAD, |params| {
        let root = params.init_root(make_thread_params::SIZE)?;
        params.set_text(root, make_thread_params::NAME, name)
    })
}

/// The hash and the height of a block.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BlockReference {
    /// The 32 bytes of the hash, in the order of the header of the next block. Explorers show them the other way
    /// round: see [`BlockReference::shown_hash`].
    pub hash: Vec<u8>,
    /// How many blocks come before it.
    pub height: i32,
}

impl BlockReference {
    /// The hash as explorers and the commands of a node show it: 64 hexadecimal digits, the last byte first.
    #[must_use]
    pub fn shown_hash(&self) -> String {
        let mut shown = String::with_capacity(2 * self.hash.len());
        for byte in self.hash.iter().rev() {
            write!(shown, "{byte:02x}").unwrap_or_default();
        }
        shown
    }
}

fn read_block_ref(block: &StructReader<'_>) -> Result<BlockReference, WireError> {
    Ok(BlockReference {
        hash: block.pointer(block_ref::HASH).data_or_empty()?.to_vec(),
        height: block.get(block_ref::HEIGHT),
    })
}

/// What the node says of a block.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Verdict {
    /// Whether it takes the block.
    pub result: bool,
    /// Why not, in a word of BIP 22 such as `high-hash`; empty when the block is taken.
    pub reason: String,
    /// Why not, with more detail.
    pub debug: String,
}

fn read_verdict(results: &StructReader<'_>) -> Result<Verdict, WireError> {
    Ok(Verdict {
        result: results.get(verdict_results::RESULT),
        reason: results.pointer(verdict_results::REASON).text()?.to_owned(),
        debug: results.pointer(verdict_results::DEBUG).text()?.to_owned(),
    })
}

/// What to put in a block. `None` keeps the choice of the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CreateOptions {
    /// Whether the block takes the transactions that wait, which it does by default. `Some(false)` asks for
    /// an empty block, ready sooner.
    pub use_mempool: Option<bool>,
    /// The weight left free for the header, the number of transactions and your coinbase.
    pub block_reserved_weight: Option<u64>,
    /// The signature operations left free for the outputs of your coinbase.
    pub coinbase_output_max_additional_sigops: Option<u64>,
}

/// When [`BlockTemplateClient::wait_next`] comes back. The default waits for a new block, for as long as it
/// takes, and never comes back for fees.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct WaitOptions {
    /// The longest wait, in milliseconds. `None` waits forever.
    pub timeout_ms: Option<f64>,
    /// The new fees worth a new block, in satoshis. `None` never comes back for fees.
    pub fee_threshold_sats: Option<i64>,
}

/// What [`MiningClient::check_block`] looks at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CheckOptions {
    /// Whether the Merkle root must be that of the transactions. `None` keeps the default, which is yes.
    pub check_merkle_root: Option<bool>,
    /// Whether the proof of work must be there. `None` keeps the default, which is yes; `Some(false)` checks a
    /// block before it is mined.
    pub check_pow: Option<bool>,
}

/// What the coinbase you write must hold. Its one input spends nothing: a transaction identifier of zeroes,
/// and the output `0xffff_ffff`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CoinbaseFields {
    /// The version of the transaction.
    pub version: u32,
    /// The sequence of its input.
    pub sequence: u32,
    /// The first bytes of its script, the height of the block among them. Yours follow, up to 100 bytes in all.
    pub script_sig_prefix: Vec<u8>,
    /// The 32 bytes that make the witness of its input, when the block needs one.
    pub witness: Option<Vec<u8>>,
    /// What your outputs share: the subsidy and the fees.
    pub block_reward_remaining_sats: i64,
    /// The outputs to add after yours, each already in bytes: its amount, then its script.
    pub required_outputs: Vec<Vec<u8>>,
    /// The lock time of the transaction.
    pub lock_time: u32,
}

fn read_data_list(
    results: &StructReader<'_>,
    field: PointerField,
) -> Result<Vec<Vec<u8>>, WireError> {
    let Some(list) = results.pointer(field).pointer_list()? else {
        return Ok(Vec::new());
    };
    let mut items = Vec::new();
    for index in 0..list.len() {
        let Some(item) = list.get(index) else {
            break;
        };
        items.push(item.data_or_empty()?.to_vec());
    }
    Ok(items)
}

fn read_coinbase(coinbase: &StructReader<'_>) -> Result<CoinbaseFields, WireError> {
    Ok(CoinbaseFields {
        version: coinbase.get(coinbase_tx::VERSION),
        sequence: coinbase.get(coinbase_tx::SEQUENCE),
        script_sig_prefix: coinbase
            .pointer(coinbase_tx::SCRIPT_SIG_PREFIX)
            .data_or_empty()?
            .to_vec(),
        witness: coinbase
            .pointer(coinbase_tx::WITNESS)
            .data()?
            .map(<[u8]>::to_vec),
        block_reward_remaining_sats: coinbase.get(coinbase_tx::BLOCK_REWARD_REMAINING_SATS),
        required_outputs: read_data_list(coinbase, coinbase_tx::REQUIRED_OUTPUTS)?,
        lock_time: coinbase.get(coinbase_tx::LOCK_TIME),
    })
}

/// The mining interface of the node: where the chain is, a block to work on, a block to check or to send.
#[derive(Clone, Debug)]
pub struct MiningClient {
    mining: RemoteCapability,
    context: CallContext,
}

impl MiningClient {
    /// The same interface, its calls run on `thread` of the node.
    #[must_use]
    pub fn on_thread(&self, thread: RemoteCapability) -> MiningClient {
        MiningClient {
            mining: self.mining.clone(),
            context: CallContext {
                thread,
                callback_thread: self.context.callback_thread,
            },
        }
    }

    fn call_with_context(&self, method: Method) -> Result<Response, ClientError> {
        let context = self.context.clone();
        self.mining.call(method, |params| context.only(params))
    }

    /// Whether the node is on a chain made only for tests.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn is_test_chain(&self) -> Result<bool, ClientError> {
        self.call_with_context(IS_TEST_CHAIN)?
            .read(|results| Ok(results.get(bool_result::RESULT)))
    }

    /// Whether the node is still catching up with the chain.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn is_initial_block_download(&self) -> Result<bool, ClientError> {
        self.call_with_context(IS_INITIAL_BLOCK_DOWNLOAD)?
            .read(|results| Ok(results.get(bool_result::RESULT)))
    }

    /// The last block of the chain, `None` while the node has none yet.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_tip(&self) -> Result<Option<BlockReference>, ClientError> {
        self.call_with_context(GET_TIP)?.read(|results| {
            if !results.get(get_tip_results::HAS_RESULT) {
                return Ok(None);
            }
            let block = results.pointer(get_tip_results::RESULT).struct_value()?;
            read_block_ref(&block).map(Some)
        })
    }

    /// [`MiningClient::wait_tip_changed`], without waiting here: give the answer to
    /// [`MiningClient::read_wait_tip_changed`].
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn send_wait_tip_changed(
        &self,
        current_tip: &[u8],
        timeout_ms: Option<f64>,
    ) -> Result<crate::rpc::client::PendingCall, ClientError> {
        let context = self.context.clone();
        self.mining.send(WAIT_TIP_CHANGED, |params| {
            let root = params.init_root(wait_tip_changed_params::SIZE)?;
            context.write(params, root, wait_tip_changed_params::CONTEXT)?;
            params.set_data(root, wait_tip_changed_params::CURRENT_TIP, current_tip)?;
            if let Some(timeout_ms) = timeout_ms {
                params.set(root, wait_tip_changed_params::TIMEOUT_MS, timeout_ms)?;
            }
            Ok(())
        })
    }

    /// The tip in the answer to [`MiningClient::send_wait_tip_changed`]; `None` when the node stops, or was
    /// interrupted.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn read_wait_tip_changed(
        response: &Response,
    ) -> Result<Option<BlockReference>, ClientError> {
        response.read(|results| {
            let Some(block) = results.pointer(pointer_result::RESULT).optional_struct()? else {
                return Ok(None);
            };
            read_block_ref(&block).map(Some)
        })
    }

    /// Waits inside the node until its last block is no longer `current_tip`, 32 bytes in the order of
    /// [`BlockReference::hash`], or until `timeout_ms` is over; then gives the last block, the same one if nothing
    /// moved. `None` when the node stops, or was interrupted.
    ///
    /// The node counts the time. For a node that may freeze, see [`NodeConnection::set_patience`].
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn wait_tip_changed(
        &self,
        current_tip: &[u8],
        timeout_ms: Option<f64>,
    ) -> Result<Option<BlockReference>, ClientError> {
        let response = self
            .send_wait_tip_changed(current_tip, timeout_ms)?
            .wait_after(duration_of(timeout_ms))?;
        MiningClient::read_wait_tip_changed(&response)
    }

    /// [`MiningClient::create_new_block`], without waiting here: give the answer to
    /// [`MiningClient::read_template`].
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn send_create_new_block(
        &self,
        options: CreateOptions,
        cooldown: Option<bool>,
    ) -> Result<crate::rpc::client::PendingCall, ClientError> {
        let context = self.context.clone();
        self.mining.send(CREATE_NEW_BLOCK, |params| {
            let root = params.init_root(create_new_block_params::SIZE)?;
            context.write(params, root, create_new_block_params::CONTEXT)?;
            let slot = params.init_struct(
                root,
                create_new_block_params::OPTIONS,
                block_create_options::SIZE,
            )?;
            if let Some(use_mempool) = options.use_mempool {
                params.set(slot, block_create_options::USE_MEMPOOL, use_mempool)?;
            }
            if let Some(weight) = options.block_reserved_weight {
                params.set(slot, block_create_options::BLOCK_RESERVED_WEIGHT, weight)?;
            }
            if let Some(sigops) = options.coinbase_output_max_additional_sigops {
                params.set(
                    slot,
                    block_create_options::COINBASE_OUTPUT_MAX_ADDITIONAL_SIGOPS,
                    sigops,
                )?;
            }
            if let Some(cooldown) = cooldown {
                params.set(root, create_new_block_params::COOLDOWN, cooldown)?;
            }
            Ok(())
        })
    }

    /// The block in the answer to [`MiningClient::send_create_new_block`]; `None` when the node stops, or was
    /// interrupted.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn read_template(
        &self,
        response: &Response,
    ) -> Result<Option<BlockTemplateClient>, ClientError> {
        let template = response.capability(pointer_result::RESULT)?;
        Ok(template.map(|template| BlockTemplateClient {
            template,
            context: self.context.clone(),
        }))
    }

    /// A block to mine, or `None` when the node stops. The calls of the template run on the thread of this
    /// client.
    ///
    /// `cooldown` is whether the node, still catching up with the chain, may wait before it answers; `None` keeps
    /// its choice, which is to wait. The patience of [`NodeConnection::set_patience`] covers that wait too, for a node
    /// that waits and one that is frozen look the same: ask again after [`ClientError::TimedOut`], or be told at once
    /// with `Some(false)`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn create_new_block(
        &self,
        options: CreateOptions,
        cooldown: Option<bool>,
    ) -> Result<Option<BlockTemplateClient>, ClientError> {
        let response = self.send_create_new_block(options, cooldown)?.wait()?;
        self.read_template(&response)
    }

    /// Whether `block`, whole and in bytes, would be taken after the last block of the chain. The node neither
    /// keeps it nor sends it.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn check_block(&self, block: &[u8], options: CheckOptions) -> Result<Verdict, ClientError> {
        let context = self.context.clone();
        let response = self.mining.call(CHECK_BLOCK, |params| {
            let root = params.init_root(check_block_params::SIZE)?;
            context.write(params, root, check_block_params::CONTEXT)?;
            params.set_data(root, check_block_params::BLOCK, block)?;
            let slot =
                params.init_struct(root, check_block_params::OPTIONS, block_check_options::SIZE)?;
            if let Some(check_merkle_root) = options.check_merkle_root {
                params.set(
                    slot,
                    block_check_options::CHECK_MERKLE_ROOT,
                    check_merkle_root,
                )?;
            }
            if let Some(check_pow) = options.check_pow {
                params.set(slot, block_check_options::CHECK_POW, check_pow)?;
            }
            Ok(())
        })?;
        response.read(read_verdict)
    }

    /// Ends the waits of [`MiningClient::wait_tip_changed`] and [`MiningClient::create_new_block`], that other
    /// threads of your program are in: they answer `None`. The node takes this call at once, without waiting for
    /// the others.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn interrupt(&self) -> Result<(), ClientError> {
        self.mining.call(INTERRUPT, |params| {
            params.init_root(StructSize::new(0, 0)).map(|_| ())
        })?;
        Ok(())
    }

    /// Gives a whole `block`, in bytes, to the node, which checks it and sends it to the network. The coinbase must
    /// have its witness: the node does not add it. A block that it already has is refused, as `duplicate`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn submit_block(&self, block: &[u8]) -> Result<Verdict, ClientError> {
        let context = self.context.clone();
        let response = self.mining.call(SUBMIT_BLOCK, |params| {
            let root = params.init_root(submit_block_params::SIZE)?;
            context.write(params, root, submit_block_params::CONTEXT)?;
            params.set_data(root, submit_block_params::BLOCK, block)
        })?;
        response.read(read_verdict)
    }

    fn get_transactions(
        &self,
        method: Method,
        identifiers: &[Vec<u8>],
    ) -> Result<Vec<Vec<u8>>, ClientError> {
        let context = self.context.clone();
        let response = self.mining.call(method, |params| {
            let root = params.init_root(get_transactions_params::SIZE)?;
            context.write(params, root, get_transactions_params::CONTEXT)?;
            params.set_data_list(root, get_transactions_params::IDENTIFIERS, identifiers)
        })?;
        response.read(|results| read_data_list(results, pointer_result::RESULT))
    }

    /// The transactions that wait in the node, in bytes, by `txids`: 32 bytes each, in the order that a transaction
    /// writes them, the reverse of what explorers show. One answer for each, in the same order; an empty one for a
    /// transaction that does not wait there.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_transactions_by_txid(&self, txids: &[Vec<u8>]) -> Result<Vec<Vec<u8>>, ClientError> {
        self.get_transactions(GET_TRANSACTIONS_BY_TXID, txids)
    }

    /// [`MiningClient::get_transactions_by_txid`], by the identifiers that cover the witnesses too.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_transactions_by_witness_id(
        &self,
        wtxids: &[Vec<u8>],
    ) -> Result<Vec<Vec<u8>>, ClientError> {
        self.get_transactions(GET_TRANSACTIONS_BY_WITNESS_ID, wtxids)
    }
}

/// A block to mine, kept by the node until this and its copies are dropped.
#[derive(Clone, Debug)]
pub struct BlockTemplateClient {
    template: RemoteCapability,
    context: CallContext,
}

impl BlockTemplateClient {
    fn call_with_context(&self, method: Method) -> Result<Response, ClientError> {
        let context = self.context.clone();
        self.template.call(method, |params| context.only(params))
    }

    fn data_result(&self, method: Method) -> Result<Vec<u8>, ClientError> {
        self.call_with_context(method)?.read(|results| {
            Ok(results
                .pointer(pointer_result::RESULT)
                .data_or_empty()?
                .to_vec())
        })
    }

    fn eight_byte_result(&self, method: Method) -> Result<Vec<i64>, ClientError> {
        self.call_with_context(method)?
            .read(|results| results.pointer(pointer_result::RESULT).eight_byte_list())
    }

    /// Lets the node forget this block at once. Dropping it does the same a little later.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn destroy(&self) -> Result<(), ClientError> {
        self.call_with_context(DESTROY).map(|_| ())
    }

    /// `getBlockHeader`: the 80 bytes of the header, for the miner to complete. Its Merkle root, bytes
    /// 36 to 67, is that of the miner's own coinbase ([`Self::get_coinbase_merkle_path`]), and its
    /// nonce, bytes 76 to 79, is to be found.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_block_header(&self) -> Result<Vec<u8>, ClientError> {
        self.data_result(GET_BLOCK_HEADER)
    }

    /// The whole block, in bytes. Its coinbase is only there to fill the place: put yours, made of
    /// [`Self::get_coinbase_tx`].
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_block(&self) -> Result<Vec<u8>, ClientError> {
        self.data_result(GET_BLOCK)
    }

    /// The fees of each transaction, in satoshis, in the order of the block and without the coinbase.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_tx_fees(&self) -> Result<Vec<i64>, ClientError> {
        self.eight_byte_result(GET_TX_FEES)
    }

    /// The cost in signature operations of each transaction, in the order of the block and without the coinbase.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_tx_sigops(&self) -> Result<Vec<i64>, ClientError> {
        self.eight_byte_result(GET_TX_SIGOPS)
    }

    /// What the coinbase you write must hold.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_coinbase_tx(&self) -> Result<CoinbaseFields, ClientError> {
        self.call_with_context(GET_COINBASE_TX)?.read(|results| {
            let coinbase = results.pointer(pointer_result::RESULT).struct_value()?;
            read_coinbase(&coinbase)
        })
    }

    /// `getCoinbaseMerklePath`: the hashes that lead from the txid of the coinbase to the Merkle root.
    /// Each in turn is hashed after the hash so far, with SHA-256 twice.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn get_coinbase_merkle_path(&self) -> Result<Vec<Vec<u8>>, ClientError> {
        self.call_with_context(GET_COINBASE_MERKLE_PATH)?
            .read(|results| read_data_list(results, pointer_result::RESULT))
    }

    fn write_solution(
        context: &CallContext,
        params: &mut ParamsBuilder,
        solution: &Solution<'_>,
    ) -> Result<(), WireError> {
        let root = params.init_root(submit_solution_params::SIZE)?;
        context.write(params, root, submit_solution_params::CONTEXT)?;
        params.set(root, submit_solution_params::VERSION, solution.version)?;
        params.set(root, submit_solution_params::TIMESTAMP, solution.timestamp)?;
        params.set(root, submit_solution_params::NONCE, solution.nonce)?;
        params.set_data(root, submit_solution_params::COINBASE, solution.coinbase)
    }

    /// Gives the block found to the node, which checks it and sends it to the network. The [`Verdict`] says why
    /// when it is refused.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn submit_solution(&self, solution: &Solution<'_>) -> Result<Verdict, ClientError> {
        let context = self.context.clone();
        let response = self.template.call(SUBMIT_SOLUTION, |params| {
            BlockTemplateClient::write_solution(&context, params, solution)
        })?;
        response.read(read_verdict)
    }

    /// [`Self::submit_solution`] for older nodes, which today's answer with an error.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn submit_solution_old_7(&self, solution: &Solution<'_>) -> Result<bool, ClientError> {
        let context = self.context.clone();
        let response = self.template.call(SUBMIT_SOLUTION_OLD_7, |params| {
            BlockTemplateClient::write_solution(&context, params, solution)
        })?;
        response.read(|results| Ok(results.get(bool_result::RESULT)))
    }

    /// [`BlockTemplateClient::wait_next`], without waiting here: give the answer to
    /// [`BlockTemplateClient::read_next`].
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn send_wait_next(
        &self,
        options: WaitOptions,
    ) -> Result<crate::rpc::client::PendingCall, ClientError> {
        let context = self.context.clone();
        self.template.send(WAIT_NEXT, |params| {
            let root = params.init_root(wait_next_params::SIZE)?;
            context.write(params, root, wait_next_params::CONTEXT)?;
            let slot =
                params.init_struct(root, wait_next_params::OPTIONS, block_wait_options::SIZE)?;
            if let Some(timeout_ms) = options.timeout_ms {
                params.set(slot, block_wait_options::TIMEOUT_MS, timeout_ms)?;
            }
            if let Some(threshold) = options.fee_threshold_sats {
                params.set(slot, block_wait_options::FEE_THRESHOLD_SATS, threshold)?;
            }
            Ok(())
        })
    }

    /// The block in the answer to [`BlockTemplateClient::send_wait_next`]; `None` when the time given is over, or
    /// when the node stops.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn read_next(
        &self,
        response: &Response,
    ) -> Result<Option<BlockTemplateClient>, ClientError> {
        let template = response.capability(pointer_result::RESULT)?;
        Ok(template.map(|template| BlockTemplateClient {
            template,
            context: self.context.clone(),
        }))
    }

    /// Waits inside the node for a better block: the chain moved, or the fees went up enough. `None` when the
    /// time given is over, or when the node stops.
    ///
    /// The other calls of this client wait too: watch with a [`MiningClient`] of its own
    /// ([`NodeConnection::make_mining`]).
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn wait_next(
        &self,
        options: WaitOptions,
    ) -> Result<Option<BlockTemplateClient>, ClientError> {
        let server_wait = duration_of(options.timeout_ms);
        let response = self.send_wait_next(options)?.wait_after(server_wait)?;
        self.read_next(&response)
    }

    /// Ends the [`BlockTemplateClient::wait_next`] of this block, that another thread of your program is in: it
    /// answers `None`. The node takes this call at once, without waiting for the others.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn interrupt_wait(&self) -> Result<(), ClientError> {
        self.template.call(INTERRUPT_WAIT, |params| {
            params.init_root(StructSize::new(0, 0)).map(|_| ())
        })?;
        Ok(())
    }
}

/// The block found, for [`BlockTemplateClient::submit_solution`]: what the miner chose of its header, and its
/// coinbase. The node has the rest.
#[derive(Debug, Clone, Copy)]
pub struct Solution<'coinbase> {
    /// The header's version.
    pub version: u32,
    /// The header's time.
    pub timestamp: u32,
    /// The header's nonce.
    pub nonce: u32,
    /// The whole coinbase transaction, witness included.
    pub coinbase: &'coinbase [u8],
}

/// The interface that gives back what it is told, to try a connection.
#[derive(Clone, Debug)]
pub struct EchoClient {
    echo: RemoteCapability,
    context: CallContext,
}

impl EchoClient {
    /// `text`, sent back by the node.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn echo(&self, text: &str) -> Result<String, ClientError> {
        let context = self.context.clone();
        let response = self.echo.call(ECHO_METHOD, |params| {
            let root = params.init_root(echo_params::SIZE)?;
            context.write(params, root, echo_params::CONTEXT)?;
            params.set_text(root, echo_params::ECHO, text)
        })?;
        response.read(|results| Ok(results.pointer(pointer_result::RESULT).text()?.to_owned()))
    }

    /// Lets the node forget this object at once. Dropping it does the same a little later.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn destroy(&self) -> Result<(), ClientError> {
        let context = self.context.clone();
        self.echo
            .call(ECHO_DESTROY, |params| context.only(params))
            .map(|_| ())
    }
}

/// The commands of the node, as on its HTTP address, without a password.
#[derive(Clone, Debug)]
pub struct RpcClient {
    rpc: RemoteCapability,
    context: CallContext,
}

impl RpcClient {
    /// The answer, in JSON, to `request`, a JSON-RPC command. `uri` is `/`, or `/wallet/<name>` for a wallet;
    /// `user` is the name that the node writes in its log, empty if you have none.
    ///
    /// # Errors
    ///
    /// [`ClientError`] says how the call failed.
    pub fn execute(&self, request: &str, uri: &str, user: &str) -> Result<String, ClientError> {
        let context = self.context.clone();
        let response = self.rpc.call(EXECUTE_RPC, |params| {
            let root = params.init_root(execute_rpc_params::SIZE)?;
            context.write(params, root, execute_rpc_params::CONTEXT)?;
            params.set_text(root, execute_rpc_params::REQUEST, request)?;
            params.set_text(root, execute_rpc_params::URI, uri)?;
            params.set_text(root, execute_rpc_params::USER, user)
        })?;
        response.read(|results| Ok(results.pointer(pointer_result::RESULT).text()?.to_owned()))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]
mod tests {
    use super::*;

    /// The first block of the main chain: its hash ends in zeroes in a header, and starts with them on a screen.
    #[test]
    fn derived_a_hash_is_shown_as_explorers_show_it() {
        const SHOWN: &str = "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f";
        let (digits, _) = SHOWN.as_bytes().as_chunks::<2>();
        let shown_bytes = digits
            .iter()
            .map(|pair| u8::from_str_radix(str::from_utf8(pair).unwrap(), 16).unwrap());
        let first = BlockReference {
            hash: shown_bytes.rev().collect(),
            height: 0,
        };
        assert_eq!(first.shown_hash(), SHOWN);
    }
}
