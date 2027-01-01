# Changelog

Versions follow [semantic versioning](https://semver.org).

## Unreleased

- A server makes no waiting call of a client once it has seen that client leave, or could not write to it. Before, one could still begin in the instant that followed.

## 1.0.0

First version. Talks to a Bitcoin node through its Unix socket, to mine above all, and lets two programs of yours on one machine call each other in the format of Cap'n Proto.

### Mining with a node

- Connect to the socket of a node, `NodeConnection::connect`, or give up after a time that you choose, `NodeConnection::connect_within`.
- Ask for a block to mine, full or empty, with the room you want for your coinbase: `MiningClient::create_new_block`, `CreateOptions`.
- Read its header, its bytes, and the fees and signature operations of each transaction: `get_block_header`, `get_block`, `get_tx_fees`, `get_tx_sigops`.
- Learn what your coinbase must hold, and the hashes that lead from it to the Merkle root: `get_coinbase_tx`, `get_coinbase_merkle_path`.
- Wait inside the node for a better block, after a new tip or when the fees went up enough: `BlockTemplateClient::wait_next`, `WaitOptions`.
- Send the block that you found, and read why when it is refused: `submit_solution`, `Solution`, `Verdict`.
- Check a whole block without sending it, or send one that you built yourself: `check_block`, `CheckOptions`, `submit_block`.
- End from another thread a wait that is going on in the node: `interrupt`, `interrupt_wait`.
- Let the node forget a block at once: `BlockTemplateClient::destroy`.

### Asking a node

- Know the last block and wait until it changes: `get_tip`, `wait_tip_changed`, `BlockReference`.
- Know whether the node is on a test chain, and whether it is still catching up: `is_test_chain`, `is_initial_block_download`.
- Fetch transactions that wait in the node, by either identifier: `get_transactions_by_txid`, `get_transactions_by_witness_id`.
- Run any RPC command of the node without a password: `NodeConnection::make_rpc`, `RpcClient::execute`.
- Try a connection with a text that comes back: `NodeConnection::make_echo`, `EchoClient::echo`.
- Run calls side by side, each on a thread of the node that you name: `make_mining`, `new_thread`, `on_thread`.
- Send a call and take its answer later: `send_create_new_block`, `send_wait_next`, `send_wait_tip_changed`.
- Set how long a call waits for its answer, so that a frozen node is noticed: `set_patience`, `ClientError::TimedOut`.
- Print what a node answers to each method that only reads, with the example program `probe`.

### An interface of your own

- Describe an interface with numbers alone, without a schema or a code generator: `InterfaceId`, `Method`, `StructSize`, `DataField`, `PointerField`.
- Answer the calls of other programs with your own type: `Capability`, `IncomingCall`, `serve_connection`.
- Run a method at once, or on a thread of its own when it waits or takes long: `Execution`.
- Tell a call that waits that its client gave up or left: `Cancellation`.
- Limit the threads of a connection, and close one from elsewhere: `ServerSettings`, `ConnectionHandle`.
- Call the methods of a server, from several threads if you like, and wait for each answer: `ClientConnection`, `RemoteCapability::call`.
- Send a question and wait for it later, for a certain time, or give it up: `RemoteCapability::send`, `PendingCall`.
- Use an object that an answer will hold before the answer has come: `PendingCall::pipelined`.
- Pass objects of the server in questions and answers: `set_remote`, `set_capability`, `Response::capability`.
- Send and read numbers, texts, bytes, tables and lists of them: `ParamsBuilder`, `ResultsBuilder`, `StructReader`, `PointerReader`.
- Write and read single messages without a connection: `MessageBuilder`, `read_message`, `MessageReader`, `ReadLimits`.
- Wipe the memory of a call and its answer when they carry a secret: `Capability::wipe`.
- Play the side of a node, with the numbers of its interfaces: `schema::init`, `schema::mining`, `schema::echo`, `schema::rpc_interface`.

### Limits

- A message has 64 MiB at most: a larger one is refused where it is made, and the connection goes on.
- A server answers and never calls its clients: for news, have a method that waits.
- Rust 1.89 or later, on Linux and macOS, without `unsafe` code.
