// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A connection served to a client, as libmultiprocess serves it:
//!
//! - one reader per connection decodes the messages in order, answers a bootstrap with
//!   the application's capability, and runs at once the calls without `Context`
//!   (`interrupt`, `interruptWait`, `makeThread`…);
//! - a call with a `Context` runs on the server thread it names, which the client made
//!   with `ThreadMap.makeThread`; calls on one thread run one after the other, calls on
//!   different threads run side by side;
//! - a call addressed to the result of a call still running waits for it (promise
//!   pipelining), and so does a call whose parameters name such a result;
//! - every capability returned is exported with a reference count the client lowers by
//!   `Release`; the last reference dropped frees it.
//!
//! The application supplies its capabilities through [`Capability`].
//!
//! For a service of your own, leave `Context`, `ThreadMap` and libmultiprocess aside: they are how a node says on
//! which of its threads a call runs. Yours says it with [`Execution`](crate::schema::Execution).

mod call;
mod connection;
mod threads;

pub use call::{IncomingCall, ParamCapability, ResultsBuilder};
pub(crate) use connection::shut_down;
pub use connection::{ConnectionEnd, ConnectionHandle, serve_connection};

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::rpc::protocol::ExceptionInfo;
use crate::schema::{InterfaceId, Method, find_method};

/// The reason Cap'n Proto's C++ implementation gives a call to a method it does not serve
/// (`capnproto/capnproto@373e61ec c++/src/capnp/capability.c++`
/// `Capability::Server::internalUnimplemented`): some clients tell the version of a node by it.
pub const METHOD_NOT_IMPLEMENTED: &str = "Method not implemented.";

/// The reason of a call to a method `method_id` the interface `interface` does not have, as
/// Cap'n Proto's C++ implementation words it (`KJ_UNIMPLEMENTED("Method not implemented.",
/// interfaceName, typeId, methodId)`), observed on a node: "Method not implemented.;
/// interfaceName = capnp/init.capnp:Init; typeId = 9815814193794562661; methodId = 9".
#[must_use]
pub fn method_not_implemented(interface: InterfaceId, method_id: u16) -> String {
    let Some(name) = crate::schema::interface_name(interface) else {
        return METHOD_NOT_IMPLEMENTED.to_owned();
    };
    format!(
        "{METHOD_NOT_IMPLEMENTED}; interfaceName = {name}; typeId = {}; methodId = {method_id}",
        interface.0
    )
}

/// An object served to the client.
pub trait Capability: Any + Send + Sync {
    /// The interface it serves.
    fn interface(&self) -> InterfaceId;

    /// The method that a call names by its `ordinal`; `None` for one that is not served, which the client is
    /// told. By default, those of the interfaces of a node: give yours here to serve an interface of your own.
    fn method(&self, ordinal: u16) -> Option<Method> {
        find_method(self.interface(), ordinal)
    }

    /// Serves one call of the interface's method `call.method()`, writing its results
    /// through `call`.
    ///
    /// # Errors
    ///
    /// The exception the client receives instead of results.
    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo>;

    /// What wipes the memory that held a call and its answer, once the client has the answer: give it when they may carry a
    /// password or a private key. The function is yours, such as that of the `zeroize` crate, since a loop that writes zeros
    /// in memory about to be given back may be left out by the compiler. By default nothing is wiped, which spares the time
    /// that a block of four megabytes takes.
    fn wipe(&self) -> Option<WipeBytes> {
        None
    }
}

/// Writes over bytes that nobody will read again, in a way that the compiler keeps.
pub type WipeBytes = fn(&mut [u8]);

/// What wakes a call that waits, once it is canceled.
pub type Waker = Arc<dyn Fn() + Send + Sync>;

/// The cancellation of one call: set when the client sends `Finish` before the call
/// returned, or when the connection closes. A call that waits checks it and registers a
/// waker, so that the wait ends at once.
#[derive(Default)]
pub struct Cancellation {
    is_canceled: AtomicBool,
    wakers: Mutex<Vec<Waker>>,
}

impl std::fmt::Debug for Cancellation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Cancellation")
            .field("is_canceled", &self.is_canceled())
            .finish_non_exhaustive()
    }
}

impl Cancellation {
    /// Whether the call was canceled.
    #[must_use]
    pub fn is_canceled(&self) -> bool {
        self.is_canceled.load(Ordering::Acquire)
    }

    /// Cancels the call and runs its wakers.
    pub fn cancel(&self) {
        self.is_canceled.store(true, Ordering::Release);
        let wakers = self
            .wakers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for waker in wakers {
            waker();
        }
    }

    /// Runs `waker` when the call is canceled. A waiter registers its waker, then checks
    /// [`Cancellation::is_canceled`] under the lock its waker takes, so no cancellation
    /// is missed.
    pub fn add_waker(&self, waker: Waker) {
        self.wakers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(waker);
    }
}

/// How a server presents itself and what it allows each connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerSettings {
    /// The executable's name, the start of every server thread's name (libmultiprocess's
    /// `ThreadName`: `<executable>-<pid>/…`).
    pub executable_name: String,
    /// Server threads a connection may have at once. libmultiprocess has no bound; each
    /// thread is an operating system thread, so this server has one.
    pub max_threads_per_connection: usize,
}

/// Server threads a connection may have at once: far more than a template provider asks
/// (one per downstream connection and a few of its own).
pub const DEFAULT_MAX_THREADS_PER_CONNECTION: usize = 1_024;

impl ServerSettings {
    /// The settings of a server run by `executable_name`, with the default bound.
    #[must_use]
    pub fn new(executable_name: &str) -> ServerSettings {
        ServerSettings {
            executable_name: executable_name.to_owned(),
            max_threads_per_connection: DEFAULT_MAX_THREADS_PER_CONNECTION,
        }
    }
}

#[cfg(test)]
mod tests;
