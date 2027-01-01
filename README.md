# bitcoin2050-ipc

[![tests](https://github.com/bitcoin-2050/ipc/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/bitcoin-2050/ipc/actions/workflows/tests.yml) [![crates.io](https://img.shields.io/crates/v/bitcoin2050-ipc)](https://crates.io/crates/bitcoin2050-ipc) [![docs.rs](https://img.shields.io/docsrs/bitcoin2050-ipc)](https://docs.rs/bitcoin2050-ipc) [![license](https://img.shields.io/badge/license-Apache--2.0-blue)](https://github.com/bitcoin-2050/ipc/blob/main/LICENSE)

![bitcoin2050-ipc asks a Bitcoin node, through a socket of the same machine, for a block to mine, and tells your miner when there is a better one.](https://bitcoin2050.org/pictures/ipc/cover.svg)

Ask a Bitcoin node for a block to mine, through a socket of the same machine, and be told at once when there is a better one. The same calls let two programs of yours talk, on one machine too: one asks, the other answers, in microseconds. The format is that of Cap'n Proto, and the systems are Linux and macOS.

```sh
cargo add bitcoin2050-ipc
```

You need a node that listens on a socket. The first commands of [ours](https://github.com/bitcoin-2050/node) start one with `-regtest`, a network of its own on your machine, and give it 101 blocks: add `-ipcbind=unix` to the one that starts it, and leave it running.

Paste this in `src/main.rs`, then `cargo run --release -- ~/.bitcoin-2050/regtest/node.sock`; on macOS, `node.sock` is [in another folder](#start-the-node):

```rust,no_run
use std::path::Path;

use bitcoin2050_ipc::node_client::{CreateOptions, NodeConnection};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket = std::env::args().nth(1).ok_or("give the socket of the node")?;
    let node = NodeConnection::connect(Path::new(&socket), "miner")?;
    let mining = node.make_mining()?;

    let last = mining.get_tip()?.ok_or("the node has no block")?;
    let template = mining
        .create_new_block(CreateOptions::default(), None)?
        .ok_or("the node gave no block")?;
    let fees = template.get_tx_fees()?;

    println!("a block to mine after block {}", last.height);
    println!("{} transactions, {} satoshis of fees", fees.len(), fees.iter().sum::<i64>());
    println!("its header, to complete: {} bytes", template.get_block_header()?.len());
    Ok(())
}
```

It prints:

```text
a block to mine after block 101
0 transactions, 0 satoshis of fees
its header, to complete: 80 bytes
```

The second line changes as soon as a payment waits in the node: with one, it was `1 transactions, 705 satoshis of fees`.

| You want to | Look at |
| --- | --- |
| know where the socket of a node is | [start the node](#start-the-node) |
| complete the header, and search | [finish the header](#finish-the-header) |
| give the block that you found | [send it](#send-the-block-you-found) |
| stop working on an old block | [be told of a better one](#be-told-when-a-better-block-exists) |
| have something to mine at once after a new block | [an empty block first](#an-empty-block-first) |
| give any other command to the node | [any RPC command](#call-any-rpc-command) |
| notice a node that is frozen, or gone | [frozen](#a-node-that-is-frozen), [not there](#when-the-node-is-not-there) |
| let two programs of yours talk | [an interface of your own](#an-interface-of-your-own) |
| answer many programs, with texts and lists | [many programs](#answer-many-programs), [texts and lists](#send-texts-bytes-and-lists) |
| compare it with the other crate | [its speed](#speed) |

**Want a whole program?** The [cookbook](https://bitcoin2050.org/cookbook/ipc/) has whole programs made with this crate, to run as they are and to take in your project: [recipes](#recipes).

Use it when you write a pool, a solo miner, a Stratum V2 template provider, or any tool that must know at once that the chain moved; or when two programs of yours have much to ask each other. No C++ library, no code generator, no other crate.

## Speed

| | **This crate** | Other | |
| --- | ---: | ---: | ---: |
| Echo call, 32 bytes | **13 µs** | 45.8 µs, `capnp-rpc` | 3.5× faster |
| Echo call, 64 KiB | **106 µs** | 167 µs, `capnp-rpc` | 1.6× faster |
| Write 3,000 transactions | **26.6 µs** | 39.5 µs, `capnp` | 1.5× faster |
| Read 3,000 transactions | **16.6 µs** | 25.7 µs, `capnp` | 1.5× faster |

For a short question, a line of JSON on a socket, written by hand, takes about half the time of a call: here a thread reads the answers, so that ten questions may be on their way at once, and it wakes at each. For 64 KiB it is JSON that is behind.

An echo call is a question that comes back as it went. The messages are written and read on one thread. For the calls, client and server each have their own, on both sides, and both servers answer on it. On a 64-bit ARM processor, `capnp` 0.25.4, `capnp-rpc` 0.25.1. Measure it again: `cargo bench`. Built with `lto = "fat"` and `codegen-units = 1`: put both in the `[profile.release]` of your program to get these times.

<!-- x86-64 -->
The same on an x86-64 processor:

| | **This crate** | Other | |
| --- | ---: | ---: | ---: |
| Echo call, 32 bytes | **28.7 µs** | 34.8 µs, `capnp-rpc` | 1.2× faster |
| Echo call, 64 KiB | 64.4 µs | 61.5 µs, `capnp-rpc` | 1.05× slower |
| Write 3,000 transactions | **55.7 µs** | 113 µs, `capnp` | 2.0× faster |
| Read 3,000 transactions | **48.9 µs** | 67.4 µs, `capnp` | 1.4× faster |

A long text takes a little longer there: the client of this crate reads its answers on a thread of its own, so that several threads may call at once, and one more thread has to wake; the text is also checked to be UTF-8 at both ends, and not at one.

<!-- end of x86-64 -->

## Start the node

The node must listen on a socket: start it with `-ipcbind=unix`. The socket is then `node.sock`, in its data folder; on a test network, in the folder of that network inside it. With our node on regtest:

| System | Socket |
| --- | --- |
| Linux | `~/.bitcoin-2050/regtest/node.sock` |
| macOS | `~/Library/Application Support/Bitcoin-2050/regtest/node.sock`, between quotes in a terminal |

On the main network, it is the same without `regtest/`. `-ipcbind=unix:/a/short/path` puts it elsewhere.

When another node refuses this option, look in the same download for another program that takes it:

```sh
bitcoin -m node -ipcbind=unix
```

Nothing proves who answers on a socket. Leave it in the folder of the node rather than in `/tmp`, where another user of the machine could put one of their own.

## Finish the header

![Your coinbase, with the template of the node, gives the Merkle root that the header lacks.](https://bitcoin2050.org/pictures/ipc/header.svg)

`template.get_block_header()` gives the 80 bytes of the header, which lack the Merkle root: it depends on the coinbase that you write, the transaction that pays you. To finish it:

1. build your coinbase from `get_coinbase_tx`: the first bytes of its script (`script_sig_prefix`), what your outputs share (`block_reward_remaining_sats`), and the outputs to add after yours (`required_outputs`, already in bytes: copy them as they are). `version`, `sequence`, `lock_time` and `witness` go in as they are too. Take its txid;
2. for each hash of `get_coinbase_merkle_path`, in order, put your hash before it and hash the 64 bytes with SHA-256, twice: that is your new hash;
3. write the last one in bytes 36 to 67 of the header, then search the nonce, bytes 76 to 79.

A whole miner, coinbase included, which you can try on `-regtest` in a minute, is in the [cookbook](https://bitcoin2050.org/cookbook/ipc/).

## Send the block you found

Once the hash of the header is low enough, give it back with your coinbase. The node puts them together with the transactions, checks the whole block and sends it:

```rust,no_run
use bitcoin2050_ipc::node_client::{BlockTemplateClient, Solution};
use bitcoin2050_ipc::rpc::client::ClientError;

/// `header` is complete, and `coinbase` is the whole transaction, witness included.
fn submit(
    template: &BlockTemplateClient,
    header: &[u8; 80],
    coinbase: &[u8],
) -> Result<(), ClientError> {
    let number_at = |start: usize| {
        u32::from_le_bytes([header[start], header[start + 1], header[start + 2], header[start + 3]])
    };
    let verdict = template.submit_solution(&Solution {
        version: number_at(0),
        timestamp: number_at(68),
        nonce: number_at(76),
        coinbase,
    })?;
    if verdict.result {
        println!("the node took the block");
    } else {
        println!("refused: {}", verdict.reason);
    }
    Ok(())
}
```

## Be told when a better block exists

![One client waits for a better block while the other one mines and sends its own.](https://bitcoin2050.org/pictures/ipc/two-clients.svg)

`wait_next` waits inside the node, and comes back when the chain moved or when the fees went up enough. The other calls of the same client wait with it. So take two: one waits, the other mines and sends its block.

```rust,no_run
use std::error::Error;
use std::path::Path;
use std::sync::mpsc::{Sender, channel};

use bitcoin2050_ipc::node_client::{
    BlockTemplateClient, CreateOptions, MiningClient, NodeConnection, WaitOptions,
};

fn new_template(mining: &MiningClient) -> Result<BlockTemplateClient, Box<dyn Error>> {
    let template = mining.create_new_block(CreateOptions::default(), None)?;
    Ok(template.ok_or("the node gave no block")?)
}

/// Sends a word each time the block being mined is no longer the best one.
fn watch(mut template: BlockTemplateClient, better_block: &Sender<()>) {
    let options = WaitOptions {
        timeout_ms: None,                 // as long as it takes
        fee_threshold_sats: Some(10_000), // without it, only a new tip counts
    };
    while let Ok(Some(better)) = template.wait_next(options) {
        template = better;
        if better_block.send(()).is_err() {
            return;
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let node = NodeConnection::connect(Path::new("/home/me/.bitcoin/node.sock"), "miner")?;
    let mining = node.make_mining()?;
    let watched = new_template(&node.make_mining()?)?;
    let (sender, better_block) = channel();
    std::thread::spawn(move || watch(watched, &sender));

    loop {
        let template = new_template(&mining)?;
        println!("mining {:02x?}", template.get_block_header()?);
        // Search nonces here, and look at `better_block.try_recv()` from time to time.
        better_block.recv()?;
    }
}
```

**The block that you sent wakes the watcher too**: the chain moved. That is no lost work, since the next template is built on it.

`recv` fails when the watcher stops: the node is gone. Connect again, once a second for instance: throw away the template and what the watcher sent, then make both clients and the watcher anew. While the node stops, a call can fail in several ways: take any error for that, and connect again.

Bytes 4 to 35 of the header are the block before yours: when they are the same, only the fees changed.

## An empty block first

![After a new block you mine on an empty one at once, then on the full one when it comes.](https://bitcoin2050.org/pictures/ipc/empty-first.svg)

After a new block, an empty one is ready sooner than a full one: mine on it until the full one comes. `mining` is what `node.make_mining()` gives:

```rust,no_run
use bitcoin2050_ipc::node_client::{BlockTemplateClient, CreateOptions, MiningClient};
use bitcoin2050_ipc::rpc::client::ClientError;

fn empty_block(mining: &MiningClient) -> Result<Option<BlockTemplateClient>, ClientError> {
    let mut options = CreateOptions::default();
    options.use_mempool = Some(false);
    mining.create_new_block(options, Some(false))
}
```

The last argument is whether the node, when it is still catching up with the chain, may wait before it answers.

## Call any RPC command

The commands of the node, those of `bitcoin2050-cli help` for ours, go through the same socket, without a password:

```rust,no_run
use bitcoin2050_ipc::node_client::NodeConnection;
use bitcoin2050_ipc::rpc::client::ClientError;

fn block_count(node: &NodeConnection) -> Result<String, ClientError> {
    let request = r#"{"jsonrpc":"2.0","id":1,"method":"getblockcount","params":[]}"#;
    node.make_rpc()?.execute(request, "/", "")
}
```

It gives the answer as it is, in JSON:

```text
{"jsonrpc":"2.0","result":101,"id":1}
```

For a command of a wallet, the second argument is `/wallet/` and its name.

## An interface of your own

Nothing in the calls belongs to Bitcoin: a program of yours can answer the others of the same machine. A method that panics is an error for its caller, and nothing for the others, unless you build with `panic = "abort"`. You choose the number of the interface and those of its methods, and where each value goes: `StructSize::new(1, 0)` is a message with room for one number and no text, and `DataField::new(0, 0)` its first number. Here a server counts what it is told:

```rust
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::ClientConnection;
use bitcoin2050_ipc::rpc::server::{Capability, IncomingCall, ServerSettings, serve_connection};
use bitcoin2050_ipc::schema::{Execution, InterfaceId, Method};
use bitcoin2050_ipc::wire::{DataField, StructSize};

const COUNTER: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0001);
const ADD: Method =
    Method { interface: COUNTER, ordinal: 0, name: "add", execution: Execution::OnEventLoop };
/// One word of numbers and no text: what `add` takes, and what it answers.
const ONE_NUMBER: StructSize = StructSize::new(1, 0);
const NUMBER: DataField<u64> = DataField::new(0, 0);

struct Counter(AtomicU64);

impl Capability for Counter {
    fn interface(&self) -> InterfaceId {
        COUNTER
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        (ordinal == ADD.ordinal).then_some(ADD)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let added = call.params().get(NUMBER);
        let total = self.0.fetch_add(added, Ordering::Relaxed) + added;
        let answer = call.results().init_root(ONE_NUMBER)?;
        Ok(call.results().set(answer, NUMBER, total)?)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Two ends of a socket, to hold in one example: in yours, a `UnixListener` accepts, one thread for each client,
    // and `ClientConnection::connect` calls.
    let (client_end, server_end) = UnixStream::pair()?;
    let counter = Arc::new(Counter(AtomicU64::new(0)));
    std::thread::spawn(move || serve_connection(server_end, counter, ServerSettings::new("counter")));

    let connection = ClientConnection::over(client_end)?;
    let counter = connection.bootstrap()?.wait()?.content_capability()?.ok_or("no counter")?;
    for number in [40, 2] {
        let answer = counter.call(ADD, |params| {
            let root = params.init_root(ONE_NUMBER)?;
            params.set(root, NUMBER, number)
        })?;
        println!("{}", answer.read(|results| Ok(results.get(NUMBER)))?);
    }
    Ok(())
}
```

It prints `40`, then `42`. A program that has the matching Cap'n Proto schema, in any language, calls it too.

What the parts are:

- `ordinal` is the number of the method in its interface: 0, 1, 2. Never give the number of an old one to a new one.
- A question and an answer are each a small table: numbers first, then texts, bytes and lists. `StructSize::new(2, 1)` has room for two numbers of 64 bits and one text, or one list. [Here](#send-texts-bytes-and-lists) is how to write and read each of them.
- `DataField::<u64>::new(1, 0)` is the second number; `PointerField::new(0)` the first text. Both sides use the same. A smaller number counts in its own size: `DataField::<u32>::new(1, 0)` is the second half of the first 64 bits, and not what comes after them.
- **A number that the other side did not write is read as zero**, without an error: that is how Cap'n Proto lets an old program and a new one talk. Where a zero would pass for a result, put a version in the first field of the answer, 1 and not 0, and look at it first.
- `execution` says where the method runs. `OnEventLoop` is for one that answers at once: while it runs, its client is not heard. One that waits, or takes long, says `OnItsOwnThread`: other calls go on meanwhile, and `call.cancellation()` tells it when its client gives up or leaves. A connection has 1,024 such threads at most, and the next call is refused: `max_threads_per_connection`, in `ServerSettings`, changes that.

## Send texts, bytes and lists

What is not a number has a `PointerField`, in a question as in an answer:

| | Write it with | Read it, on `results.pointer(field)`, with |
| --- | --- | --- |
| a text | `set_text` | `text` |
| bytes | `set_data` | `data` |
| a list of texts | `set_text_list` | `pointer_list`, then `text` on each |
| a list of bytes | `set_data_list` | `pointer_list`, then `data` on each |
| a list of numbers of 64 bits | `set_eight_byte_list` | `eight_byte_list` |
| a list of tables | `init_struct_list` | `struct_list` |

A list is read item by item:

```rust
use bitcoin2050_ipc::wire::WireError;
use bitcoin2050_ipc::wire::reader::PointerReader;

/// The items of a list, each as the bytes that it holds.
fn items_of(pointer: &PointerReader<'_>) -> Result<Vec<Vec<u8>>, WireError> {
    let mut items = Vec::new();
    // `None` when the other side wrote no list. An empty one is a list.
    if let Some(list) = pointer.pointer_list()? {
        for item in (0..list.len()).filter_map(|place| list.get(place)) {
            items.push(item.data()?.unwrap_or_default().to_vec());
        }
    }
    Ok(items)
}
```

## Answer many programs

A `UnixListener` accepts the callers, and each one has a thread:

```rust
use std::os::unix::net::UnixListener;
use std::sync::Arc;

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::ClientConnection;
use bitcoin2050_ipc::rpc::server::{Capability, IncomingCall, ServerSettings, serve_connection};
use bitcoin2050_ipc::schema::{Execution, InterfaceId, Method};
use bitcoin2050_ipc::wire::{PointerField, StructSize};

const GREETER: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0002);
const GREET: Method =
    Method { interface: GREETER, ordinal: 0, name: "greet", execution: Execution::OnEventLoop };
/// No number and one text: a name, or the answer.
const ONE_TEXT: StructSize = StructSize::new(0, 1);
const TEXT: PointerField = PointerField::new(0);

struct Greeter;

impl Capability for Greeter {
    fn interface(&self) -> InterfaceId {
        GREETER
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        (ordinal == GREET.ordinal).then_some(GREET)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let greeting = format!("hello {}", call.params().pointer(TEXT).text()?);
        let answer = call.results().init_root(ONE_TEXT)?;
        Ok(call.results().set_text(answer, TEXT, &greeting)?)
    }
}

/// What the other programs run.
fn greet(socket: &std::path::Path, name: &str) -> Result<String, Box<dyn std::error::Error>> {
    let connection = ClientConnection::connect(socket)?;
    let greeter = connection.bootstrap()?.wait()?.content_capability()?.ok_or("nothing there")?;
    let answer = greeter.call(GREET, |params| {
        let root = params.init_root(ONE_TEXT)?;
        params.set_text(root, TEXT, name)
    })?;
    Ok(answer.read(|results| Ok(results.pointer(TEXT).text()?.to_owned()))?)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket = std::env::temp_dir().join(format!("greeter-{}.sock", std::process::id()));
    let listener = UnixListener::bind(&socket)?;
    std::thread::spawn(move || {
        for caller in listener.incoming().flatten() {
            let settings = ServerSettings::new("greeter");
            std::thread::spawn(move || serve_connection(caller, Arc::new(Greeter), settings));
        }
    });
    assert_eq!(greet(&socket, "Ana")?, "hello Ana");
    assert_eq!(greet(&socket, "Ben")?, "hello Ben");
    std::fs::remove_file(&socket)?;
    Ok(())
}
```

A real service puts its socket in a folder where nobody else can write, and refuses to start twice: `socket.rs`, in the [cookbook](https://bitcoin2050.org/cookbook/ipc/), does it, to copy.

Six things to know:

- **A message has 64 MiB at most**, with what goes around its contents: keep a text or bytes 4 KiB under it. A larger one is refused where it is made, and the connection goes on. Send large contents piece by piece.
- **`call` waits for the answer; `send` does not.** It gives a `PendingCall`: keep it, and `wait` for it before your program ends, or `wait_for` it a certain time. A `PendingCall` that you drop is a call that you give up.
- **You need not wait for an object to use it.** `pending.pipelined(&[0])` is the first object of an answer to come: call it, or give it back in a question, at once. As long as you hold it, the server keeps that answer, and the call is not given up.
- **An object belongs to the connection that gave it.** An answer may hold an object of the server, an account that was opened for instance, and you give it back in a later question. On another connection it is refused.
- **A client takes two open files and two threads of the server** until it leaves. A program may have 256 files open in a terminal of macOS, and 1,024 in a service of Linux: a hundred clients, or five hundred. For more, `ulimit -n 4096`, or `LimitNOFILE=4096` in the service.
- A server answers, and never calls its clients. For news, have a method that waits, and call it again each time.

## A node that is frozen

It closes nothing and says nothing. `connect` gives up after half a minute, but the calls that follow wait for ever. Say how long an answer may take:

```rust,no_run
use std::path::Path;
use std::time::Duration;

use bitcoin2050_ipc::node_client::{NodeConnection, WaitOptions};
use bitcoin2050_ipc::rpc::client::ClientError;

fn connect() -> Result<NodeConnection, ClientError> {
    let socket = Path::new("/home/me/.bitcoin/node.sock");
    NodeConnection::connect_within(socket, "miner", Duration::from_secs(10))
}

/// Comes back every minute, so that a node that froze in the middle of a wait is noticed.
const A_MINUTE_AT_MOST: WaitOptions =
    WaitOptions { timeout_ms: Some(60_000.0), fee_threshold_sats: Some(10_000) };
```

A call then ends in `ClientError::TimedOut`. `wait_next` is given its minute, and the ten seconds more. With `timeout_ms: None` it still waits for ever.

`create_new_block` is given the ten seconds and no more. A node that is still catching up with the chain keeps you waiting too, unless its last argument is `Some(false)`, and looks the same from here: ask again after `TimedOut`, or look at `is_initial_block_download` first.

## When the node is not there

The error says what the system says. A node that has left without cleaning up gives `Connection refused` instead: nobody listens on its socket any more.

```rust
use std::path::Path;

use bitcoin2050_ipc::node_client::NodeConnection;

let error = NodeConnection::connect(Path::new("/no/node/here.sock"), "miner").unwrap_err();
assert_eq!(error.to_string(), "socket: No such file or directory (os error 2)");
```

## Recipes

Whole programs made with this crate, to run as they are and to take in your project: `cookbook play ask-table` shows the first one at work, once you have [the command](https://bitcoin2050.org/cookbook/#play-one).

| You want to | Take |
| --- | --- |
| read a large file once, for all your scripts | [ask-table](https://bitcoin2050.org/cookbook/ipc/ask-table/) |
| run many tasks, three of them at a time and no more | [few-at-a-time](https://bitcoin2050.org/cookbook/ipc/few-at-a-time/) |
| know at once when there is a better block to mine | [follow-work](https://bitcoin2050.org/cookbook/ipc/follow-work/) |
| give any command to a node | [node-command](https://bitcoin2050.org/cookbook/ipc/node-command/) |
| know that your node is well | [node-health](https://bitcoin2050.org/cookbook/ipc/node-health/) |
| run a command at each new block | [run-on-block](https://bitcoin2050.org/cookbook/ipc/run-on-block/) |
| share settings between programs | [settings-daemon](https://bitcoin2050.org/cookbook/ipc/settings-daemon/) |
| mine on the blocks that a node prepares | [solo-miner](https://bitcoin2050.org/cookbook/ipc/solo-miner/) |

[Every recipe](https://bitcoin2050.org/cookbook/all/) of the book, by trade or by a word.

## Check it yourself

```sh
git clone https://github.com/bitcoin-2050/ipc
cd ipc
```

| Command | What it does |
| --- | --- |
| `cargo test` | every test, in a few seconds |
| `cargo run --example probe -- <socket>` | prints what your node answers to each method that only reads |
| `(cd fuzz && cargo +nightly fuzz run --fuzz-dir . message_decoder)` | tries bytes of its own for as long as you like, once you have `cargo install cargo-fuzz` and a nightly Rust |

What the tests look at:

- This crate and `capnp` with `capnp-rpc`, the Rust implementation of the protocol: each reads what the other writes, and each calls the other.
- Messages made to harm: pointers out of bounds, structures that hold themselves, sizes that lie. Each is refused with its exact error, before any memory is taken for it.
- A client that never reads, that leaves, or that chains calls without end: the server goes on, and gives its threads back.
- A miner that waits for a better block and sends its own at the same time.
- The calls of a connection are taken in the order they were sent.

To read the code, start with `src/node_client.rs`, what you call, then `src/wire`, the bytes, and `src/rpc`, the calls.

## Limits

It was tried with `bitcoin` 32.1; an older or a newer node may serve another interface. It does not read Cap'n Proto schemas: for an interface of your own, you write its numbers by hand, as above.

Rust 1.89 or later, on Linux and macOS: nodes offer this interface on a Unix socket, which they do not have on Windows.

## License

Copyright 2026 Mounir R'Quiba. Apache License 2.0: keep the LICENSE and NOTICE files if you reuse this code.

To report a bug or send a change, read [CONTRIBUTING.md](CONTRIBUTING.md) first. Part of [Bitcoin 2050](https://bitcoin2050.org).
