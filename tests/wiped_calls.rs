// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! An object whose calls carry a password, and whose answers a private key: what held them is wiped, by the function that
//! the object gives, once the client has its answer or wants none any more.
#![allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]

use std::os::unix::net::UnixStream;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::client::{ClientConnection, PendingCall, RemoteCapability};
use bitcoin2050_ipc::rpc::server::{
    Capability, IncomingCall, ServerSettings, WipeBytes, serve_connection,
};
use bitcoin2050_ipc::schema::{Execution, InterfaceId, Method};
use bitcoin2050_ipc::wire::{PointerField, StructSize};

const VAULT: InterfaceId = InterfaceId(0xd1a6_5e77_1465_0777);
/// Gives the key that a password opens, once the vault is allowed to answer.
const OPEN: Method = Method {
    interface: VAULT,
    ordinal: 0,
    name: "open",
    execution: Execution::OnItsOwnThread,
};
const ONE_TEXT: StructSize = StructSize::new(0, 1);
const TEXT: PointerField = PointerField::new(0);
/// Longer than anything here takes, on a machine that does much else.
const PATIENCE: Duration = Duration::from_secs(20);
const BETWEEN_TWO_LOOKS: Duration = Duration::from_millis(5);

/// What the connections of this program had wiped, as it was before.
static WIPED: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

fn wipe_and_note(bytes: &mut [u8]) {
    WIPED.lock().unwrap().push(bytes.to_vec());
    bytes.fill(0);
}

/// Whether what held `secret` was wiped, in the time that a slow machine takes.
fn is_wiped_in_time(secret: &str) -> bool {
    let deadline = Instant::now() + PATIENCE;
    while Instant::now() < deadline {
        let holds_it = |bytes: &Vec<u8>| {
            bytes
                .windows(secret.len())
                .any(|part| part == secret.as_bytes())
        };
        if WIPED.lock().unwrap().iter().any(holds_it) {
            return true;
        }
        std::thread::sleep(BETWEEN_TWO_LOOKS);
    }
    false
}

/// Where the call of a vault stands.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    NotBegun,
    Begun,
    MayAnswer,
}

/// Holds a vault before its answer, and tells when it is there.
struct Gate {
    stage: Mutex<Stage>,
    moved: Condvar,
}

impl Gate {
    fn new() -> Gate {
        Gate {
            stage: Mutex::new(Stage::NotBegun),
            moved: Condvar::new(),
        }
    }

    fn move_to(&self, stage: Stage) {
        let mut current = self.stage.lock().unwrap();
        *current = stage.max(*current);
        self.moved.notify_all();
    }

    fn wait_for(&self, wanted: Stage) {
        let is_too_early = |current: &mut Stage| *current < wanted;
        let guard = self.stage.lock().unwrap();
        drop(self.moved.wait_while(guard, is_too_early).unwrap());
    }
}

struct Vault {
    key: &'static str,
    gate: Arc<Gate>,
}

impl Capability for Vault {
    fn interface(&self) -> InterfaceId {
        VAULT
    }

    fn method(&self, ordinal: u16) -> Option<Method> {
        (ordinal == OPEN.ordinal).then_some(OPEN)
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        self.gate.move_to(Stage::Begun);
        self.gate.wait_for(Stage::MayAnswer);
        let root = call.results().init_root(ONE_TEXT)?;
        call.results().set_text(root, TEXT, self.key)?;
        Ok(())
    }

    fn wipe(&self) -> Option<WipeBytes> {
        Some(wipe_and_note)
    }
}

/// A client of a vault that keeps `key`, and what lets the vault answer.
fn vault_with(key: &'static str) -> (Arc<ClientConnection>, RemoteCapability, Arc<Gate>) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let gate = Arc::new(Gate::new());
    let served = Vault {
        key,
        gate: Arc::clone(&gate),
    };
    std::thread::spawn(move || {
        serve_connection(theirs, Arc::new(served), ServerSettings::new("vault")).ok()
    });
    let connection = ClientConnection::over(ours).unwrap();
    let bootstrap = connection.bootstrap().unwrap().wait().unwrap();
    let vault = bootstrap.content_capability().unwrap().unwrap();
    (connection, vault, gate)
}

fn begin_to_open(vault: &RemoteCapability, password: &str) -> PendingCall {
    let sent = vault.send(OPEN, |params| {
        let root = params.init_root(ONE_TEXT)?;
        params.set_text(root, TEXT, password)
    });
    sent.unwrap()
}

#[test]
fn breaking_a_password_and_the_key_it_opens_are_wiped_once_answered() {
    const PASSWORD: &str = "the password of the first vault";
    const KEY: &str = "the key of the first vault";
    let (_connection, vault, gate) = vault_with(KEY);
    gate.move_to(Stage::MayAnswer);

    let response = begin_to_open(&vault, PASSWORD).wait().unwrap();

    let answered = response
        .read(|results| Ok(results.pointer(TEXT).text()?.to_owned()))
        .unwrap();
    assert_eq!(answered, KEY);
    assert!(is_wiped_in_time(PASSWORD));
    assert!(is_wiped_in_time(KEY));
}

/// The client left before the answer: the answer is made all the same, sent to nobody, and wiped too.
#[test]
fn breaking_an_answer_that_nobody_wants_any_more_is_wiped_too() {
    const PASSWORD: &str = "the password of the second vault";
    const KEY: &str = "the key of the second vault";
    let (connection, vault, gate) = vault_with(KEY);

    let given_up = begin_to_open(&vault, PASSWORD);
    gate.wait_for(Stage::Begun);
    drop(given_up);
    // Its `Finish` has arrived once a question asked after it is answered.
    connection.bootstrap().unwrap().wait().unwrap();
    gate.move_to(Stage::MayAnswer);

    assert!(is_wiped_in_time(PASSWORD));
    assert!(is_wiped_in_time(KEY));
}
