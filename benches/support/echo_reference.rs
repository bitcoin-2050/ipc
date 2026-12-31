// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A server and a client of the `Echo` interface with `capnp-rpc`.

#![allow(
    clippy::unused_async_trait_impl,
    reason = "the servers of `capnp-rpc` are asynchronous, whatever they do"
)]

use std::os::unix::net::UnixStream;
use std::rc::Rc;
use std::thread::JoinHandle;

use capnp_rpc::rpc_twoparty_capnp::Side;
use capnp_rpc::{RpcSystem, new_client, twoparty};
use futures::AsyncReadExt;
use tokio::runtime::Runtime;
use tokio::task::LocalSet;
use tokio_util::compat::TokioAsyncReadCompatExt;

use crate::echo_capnp::{echo, init, thread, thread_map};

struct EchoInit;

struct Echo;

struct ThreadMap;

struct NamedThread {
    name: String,
}

impl init::Server for EchoInit {
    async fn construct(
        self: Rc<Self>,
        _params: init::ConstructParams,
        mut results: init::ConstructResults,
    ) -> Result<(), capnp::Error> {
        results.get().set_thread_map(new_client(ThreadMap));
        Ok(())
    }

    async fn make_echo(
        self: Rc<Self>,
        _params: init::MakeEchoParams,
        mut results: init::MakeEchoResults,
    ) -> Result<(), capnp::Error> {
        results.get().set_result(new_client(Echo));
        Ok(())
    }
}

impl thread_map::Server for ThreadMap {
    async fn make_thread(
        self: Rc<Self>,
        params: thread_map::MakeThreadParams,
        mut results: thread_map::MakeThreadResults,
    ) -> Result<(), capnp::Error> {
        let name = params.get()?.get_name()?.to_string()?;
        results.get().set_result(new_client(NamedThread { name }));
        Ok(())
    }
}

impl thread::Server for NamedThread {
    async fn get_name(
        self: Rc<Self>,
        _params: thread::GetNameParams,
        mut results: thread::GetNameResults,
    ) -> Result<(), capnp::Error> {
        results.get().set_result(&self.name);
        Ok(())
    }
}

impl echo::Server for Echo {
    async fn destroy(
        self: Rc<Self>,
        _params: echo::DestroyParams,
        _results: echo::DestroyResults,
    ) -> Result<(), capnp::Error> {
        Ok(())
    }

    async fn echo(
        self: Rc<Self>,
        params: echo::EchoParams,
        mut results: echo::EchoResults,
    ) -> Result<(), capnp::Error> {
        results.get().set_result(params.get()?.get_echo()?);
        Ok(())
    }
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap()
}

/// The two halves of `stream`, as `capnp-rpc` takes them.
fn network(
    stream: UnixStream,
    side: Side,
) -> twoparty::VatNetwork<impl futures::AsyncRead + Unpin> {
    stream.set_nonblocking(true).unwrap();
    let (reader, writer) = tokio::net::UnixStream::from_std(stream)
        .unwrap()
        .compat()
        .split();
    let options = capnp::message::ReaderOptions::new();
    twoparty::VatNetwork::new(reader, writer, side, options)
}

/// Serves `stream` on a thread, until its client leaves.
pub(crate) fn serve(stream: UnixStream) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let tasks = LocalSet::new();
        tasks.block_on(&runtime(), async {
            let bootstrap: init::Client = new_client(EchoInit);
            let rpc = RpcSystem::new(
                Box::new(network(stream, Side::Server)),
                Some(bootstrap.client),
            );
            rpc.await.unwrap();
        });
    })
}

/// A client past `construct` and `makeEcho`, with a thread of the server for its calls, as the
/// clients of a node have.
pub(crate) struct EchoClient {
    runtime: Runtime,
    tasks: LocalSet,
    echo: echo::Client,
    thread: thread::Client,
}

impl EchoClient {
    pub(crate) fn over(stream: UnixStream) -> EchoClient {
        let runtime = runtime();
        let tasks = LocalSet::new();
        let (echo, thread) = tasks.block_on(&runtime, async {
            let mut rpc = RpcSystem::new(Box::new(network(stream, Side::Client)), None);
            let init: init::Client = rpc.bootstrap(Side::Server);
            tokio::task::spawn_local(rpc);

            let constructed = init.construct_request().send().promise.await.unwrap();
            let thread_map = constructed.get().unwrap().get_thread_map().unwrap();
            let mut make_thread = thread_map.make_thread_request();
            make_thread.get().set_name("client");
            let made = make_thread.send().promise.await.unwrap();
            let thread = made.get().unwrap().get_result().unwrap();

            let mut make_echo = init.make_echo_request();
            let mut context = make_echo.get().init_context();
            context.set_thread(thread.clone());
            let echo = make_echo.send().promise.await.unwrap();
            (echo.get().unwrap().get_result().unwrap(), thread)
        });
        EchoClient {
            runtime,
            tasks,
            echo,
            thread,
        }
    }

    pub(crate) fn echo(&self, text: &str) -> String {
        let mut request = self.echo.echo_request();
        request.get().init_context().set_thread(self.thread.clone());
        request.get().set_echo(text);
        self.tasks.block_on(&self.runtime, async {
            let response = request.send().promise.await.unwrap();
            let echoed = response.get().unwrap().get_result().unwrap();
            echoed.to_string().unwrap()
        })
    }
}
