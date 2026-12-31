// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A server and a client with an interface of their own, and a client in front of something that says nothing.

#![allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]

mod test_folders;

use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitcoin2050_ipc::rpc::client::{ClientConnection, ClientError, RemoteCapability};
use bitcoin2050_ipc::rpc::server::{Capability, IncomingCall, ServerSettings, serve_connection};
use bitcoin2050_ipc::rpc::{ExceptionInfo, ExceptionKind};
use bitcoin2050_ipc::schema::{Execution, InterfaceId, Method};
use bitcoin2050_ipc::wire::{DataField, StructSize};

const COUNTER: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0001);
const ADD: Method = method(0, "add");
const FREEZE: Method = method(1, "freeze");
/// A method that the client knows and the server does not.
const LATER: Method = method(2, "later");
const ONE_NUMBER: StructSize = StructSize::new(1, 0);
const NUMBER: DataField<u64> = DataField::new(0, 0);
/// What a frozen server takes, longer than any patience here.
const FROZEN: Duration = Duration::from_millis(600);

const fn method(ordinal: u16, name: &'static str) -> Method {
    Method {
        interface: COUNTER,
        ordinal,
        name,
        execution: Execution::OnEventLoop,
    }
}

/// Adds one to what it is given.
struct Counter;

impl Capability for Counter {
    fn interface(&self) -> InterfaceId {
        COUNTER
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        [ADD, FREEZE]
            .into_iter()
            .find(|method| method.ordinal == ordinal)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        if call.method() == FREEZE {
            std::thread::sleep(FROZEN);
        }
        let given = call.params().get(NUMBER);
        let root = call.results().init_root(ONE_NUMBER)?;
        call.results().set(root, NUMBER, given + 1)?;
        Ok(())
    }
}

fn counter() -> (Arc<ClientConnection>, RemoteCapability) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    std::thread::spawn(move || {
        serve_connection(theirs, Arc::new(Counter), ServerSettings::new("counter")).ok()
    });
    let connection = ClientConnection::over(ours).unwrap();
    let bootstrap = connection.bootstrap().unwrap().wait().unwrap();
    let counter = bootstrap.content_capability().unwrap().unwrap();
    (connection, counter)
}

fn ask(counter: &RemoteCapability, method: Method, number: u64) -> Result<u64, ClientError> {
    let response = counter.call(method, |params| {
        let root = params.init_root(ONE_NUMBER)?;
        params.set(root, NUMBER, number)
    })?;
    response.read(|results| Ok(results.get(NUMBER)))
}

/// The server took its methods from the list of a node, and answered that none was implemented.
#[test]
fn passing_a_server_answers_the_calls_of_its_own_interface() {
    let (_connection, counter) = counter();
    assert_eq!(ask(&counter, ADD, 41).unwrap(), 42);
}

#[test]
fn breaking_a_method_that_the_server_does_not_name_is_refused() {
    let (_connection, counter) = counter();
    let refusal = ask(&counter, LATER, 1).unwrap_err();
    let ClientError::Remote(exception) = &refusal else {
        unreachable!("{refusal}");
    };
    assert_eq!(exception.kind, ExceptionKind::Unimplemented);
}

/// Without a word from the server, a call ends when the patience does, and the connection goes on.
#[test]
fn breaking_a_server_that_is_frozen_ends_the_patience_of_the_client() {
    let (connection, counter) = counter();
    connection.set_patience(Some(FROZEN / 4));
    let start = Instant::now();
    assert!(matches!(
        ask(&counter, FREEZE, 1),
        Err(ClientError::TimedOut)
    ));
    assert!(start.elapsed() < FROZEN, "{:?}", start.elapsed());
    connection.set_patience(None);
    assert_eq!(ask(&counter, ADD, 1).unwrap(), 2);
}

/// By default a call waits as long as it takes.
#[test]
fn neutral_without_a_patience_a_slow_answer_is_waited_for() {
    let (_connection, counter) = counter();
    assert_eq!(ask(&counter, FREEZE, 1).unwrap(), 2);
}

/// What listens takes the connection and never says a word: the first question ends too.
#[test]
fn derived_a_connection_to_something_silent_ends() {
    let path = test_folders::own_folder().join(format!("silent-{}.sock", std::process::id()));
    let listener = UnixListener::bind(&path).unwrap();
    let connection = ClientConnection::connect(&path).unwrap();
    connection.set_patience(Some(Duration::from_millis(100)));
    let answer = connection.bootstrap().unwrap().wait();
    assert!(matches!(answer, Err(ClientError::TimedOut)));
    drop(listener);
    std::fs::remove_file(&path).unwrap();
}
