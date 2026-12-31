// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Connects to the socket of a node, the one its option `-ipcbind=unix:<path>` names, and
//! prints what each read-only method answers: `cargo run --example probe -- <path>`.

use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use bitcoin2050_ipc::node_client::{ConnectStyle, CreateOptions, NodeConnection};
use bitcoin2050_ipc::rpc::client::ClientError;

fn probe(path: &Path, style: ConnectStyle) -> Result<(), ClientError> {
    let connection = NodeConnection::connect_in_style(path, "probe", style)?;
    println!(
        "thread name: {}",
        connection.thread_name(connection.thread())?
    );
    let echo = connection.make_echo()?;
    println!("echo: {}", echo.echo("hello from the probe")?);
    let mining = connection.make_mining()?;
    println!("isTestChain: {}", mining.is_test_chain()?);
    println!(
        "isInitialBlockDownload: {}",
        mining.is_initial_block_download()?
    );
    let tip = mining.get_tip()?;
    println!("getTip: {tip:?}");
    let template = mining.create_new_block(CreateOptions::default(), Some(false))?;
    let Some(template) = template else {
        println!("createNewBlock: null");
        return Ok(());
    };
    println!("header: {}", hex(&template.get_block_header()?));
    println!("block: {} bytes", template.get_block()?.len());
    println!("fees: {:?}", template.get_tx_fees()?);
    println!("sigops: {:?}", template.get_tx_sigops()?);
    println!("coinbase: {:?}", template.get_coinbase_tx()?);
    println!("merkle path: {:?}", template.get_coinbase_merkle_path()?);
    let rpc = connection.make_rpc()?;
    let reply = rpc.execute(
        r#"{"jsonrpc":"2.0","id":0,"method":"getblockcount","params":[]}"#,
        "/",
        "",
    )?;
    println!("executeRpc: {reply}");
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        // Writing into a `String` cannot fail.
        write!(text, "{byte:02x}").ok();
    }
    text
}

fn main() -> ExitCode {
    let Some(path) = std::env::args().nth(1).map(PathBuf::from) else {
        eprintln!("usage: probe <socket path>");
        return ExitCode::FAILURE;
    };
    for style in [ConnectStyle::Libmultiprocess, ConnectStyle::AwaitingThreads] {
        println!("== {style:?}");
        if let Err(error) = probe(&path, style) {
            eprintln!("failed: {error}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}
