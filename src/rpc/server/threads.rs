// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The server threads of a connection, as libmultiprocess makes them: each `Thread` is an
//! operating system thread that runs the calls posted to it one after the other, in the order
//! they came.

use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use super::{Capability, IncomingCall, ServerSettings};
use crate::rpc::protocol::ExceptionInfo;
use crate::schema::proxy::{
    GET_NAME, MAKE_POOL, MAKE_THREAD, THREAD, THREAD_MAP, make_pool_params, make_thread_params,
};
use crate::schema::{InterfaceId, pointer_result};

/// A call to run on a server thread.
pub(super) type Job = Box<dyn FnOnce() + Send>;

/// The error libmultiprocess raises for a second pool, word for word.
const SECOND_POOL_ERROR: &str = "makePool called on connection with existing pool";

/// One server thread: its name and the queue of the calls posted to it.
pub(super) struct ThreadServer {
    name: String,
    /// `None` once closed. The thread ends when the sender goes: here, or with the server.
    jobs: Mutex<Option<Sender<Job>>>,
    /// The thread's place among those the connection may have, held by the client's
    /// handle and by every call posted: a thread released with a call still running keeps
    /// its place until that call ends.
    place: Arc<ThreadPlace>,
}

/// See [`ThreadServer::place`].
struct ThreadPlace;

impl ThreadServer {
    /// Starts a thread named `name` (and `system_name` for the operating system).
    fn start(name: String, system_name: String) -> std::io::Result<Arc<ThreadServer>> {
        let (sender, receiver) = mpsc::channel::<Job>();
        std::thread::Builder::new()
            .name(system_name)
            .spawn(move || {
                // Ends when the last sender is dropped: the thread released, or the
                // connection closed.
                for job in receiver {
                    job();
                }
            })?;
        Ok(Arc::new(ThreadServer {
            name,
            jobs: Mutex::new(Some(sender)),
            place: Arc::new(ThreadPlace),
        }))
    }

    fn lock_jobs(&self) -> MutexGuard<'_, Option<Sender<Job>>> {
        // A poisoned lock still holds a valid sender or none.
        self.jobs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues `job` behind the calls already posted; gives it back when the thread is
    /// closed.
    pub(super) fn post(&self, job: Job) -> Result<(), Job> {
        let jobs = self.lock_jobs();
        let Some(sender) = jobs.as_ref() else {
            return Err(job);
        };
        let place = Arc::clone(&self.place);
        let job_in_its_place: Job = Box::new(move || {
            job();
            drop(place);
        });
        sender.send(job_in_its_place).map_err(|refused| refused.0)
    }

    /// Lets the thread end once the calls posted are done.
    pub(super) fn close(&self) {
        self.lock_jobs().take();
    }
}

impl Capability for ThreadServer {
    fn interface(&self) -> InterfaceId {
        THREAD
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        if call.method() != GET_NAME {
            return Err(ExceptionInfo::unimplemented(super::METHOD_NOT_IMPLEMENTED));
        }
        let results = call.results();
        let root = results
            .init_root(pointer_result::SIZE)
            .map_err(build_failure)?;
        results
            .set_text(root, pointer_result::RESULT, &self.name)
            .map_err(build_failure)
    }
}

/// The threads a connection made, and its pool.
pub(super) struct ThreadRegistry {
    settings: ServerSettings,
    state: Mutex<RegistryState>,
}

/// A thread the connection made, for as long as it has it.
struct MadeThread {
    server: Weak<ThreadServer>,
    place: Weak<ThreadPlace>,
}

#[derive(Default)]
struct RegistryState {
    /// How many threads it made in all: each one's number, in its name.
    made: usize,
    /// Those it still has.
    threads: Vec<MadeThread>,
    pool: Vec<Arc<ThreadServer>>,
    next_in_pool: usize,
    is_closed: bool,
}

impl ThreadRegistry {
    /// The registry of a connection served under `settings`.
    pub(super) fn new(settings: ServerSettings) -> ThreadRegistry {
        ThreadRegistry {
            settings,
            state: Mutex::new(RegistryState::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, RegistryState> {
        // A poisoned lock still holds consistent counts and handles.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A new thread for a client that calls it `client_name`, named as libmultiprocess
    /// names it (`<executable>-<pid>/<thread> (from <client name>)`).
    fn make(&self, client_name: &str) -> Result<Arc<ThreadServer>, ExceptionInfo> {
        let mut state = self.lock();
        if state.is_closed {
            return Err(ExceptionInfo::failed("the connection is closed"));
        }
        state
            .threads
            .retain(|thread| thread.place.strong_count() > 0);
        if state.threads.len() >= self.settings.max_threads_per_connection {
            return Err(ExceptionInfo::failed(format!(
                "too many threads on this connection (at most {})",
                self.settings.max_threads_per_connection
            )));
        }
        let number = state.made;
        let system_name = format!("ipc-{number}");
        let name = format!(
            "{}-{}/{system_name} (from {client_name})",
            self.settings.executable_name,
            std::process::id()
        );
        let thread = ThreadServer::start(name, system_name)
            .map_err(|error| ExceptionInfo::failed(format!("cannot start a thread: {error}")))?;
        state.made += 1;
        state.threads.push(MadeThread {
            server: Arc::downgrade(&thread),
            place: Arc::downgrade(&thread.place),
        });
        Ok(thread)
    }

    /// A thread for one call of `method_name`: it ends with the call, once the caller has let go of it.
    pub(super) fn make_for_one_call(
        &self,
        method_name: &str,
    ) -> Result<Arc<ThreadServer>, ExceptionInfo> {
        self.make(method_name)
    }

    /// The next thread of the pool, when a pool was made.
    pub(super) fn next_pool_thread(&self) -> Option<Arc<ThreadServer>> {
        let mut state = self.lock();
        let count = state.pool.len();
        if count == 0 {
            return None;
        }
        let index = state.next_in_pool % count;
        state.next_in_pool = state.next_in_pool.wrapping_add(1);
        state.pool.get(index).cloned()
    }

    /// Closes every thread: each ends once the calls posted to it are done.
    pub(super) fn close_all(&self) {
        let (threads, pool) = {
            let mut state = self.lock();
            state.is_closed = true;
            (
                std::mem::take(&mut state.threads),
                std::mem::take(&mut state.pool),
            )
        };
        for thread in threads {
            if let Some(server) = thread.server.upgrade() {
                server.close();
            }
        }
        drop(pool);
    }

    fn make_pool(&self, count: u32) -> Result<(), ExceptionInfo> {
        if !self.lock().pool.is_empty() {
            return Err(ExceptionInfo::failed(SECOND_POOL_ERROR));
        }
        let mut pool = Vec::new();
        for index in 0..count {
            pool.push(self.make(&format!("pool/{index}"))?);
        }
        self.lock().pool = pool;
        Ok(())
    }
}

/// A connection's `ThreadMap`.
pub(super) struct ThreadMapServer {
    registry: Arc<ThreadRegistry>,
}

impl ThreadMapServer {
    /// The `ThreadMap` making threads in `registry`.
    pub(super) fn new(registry: Arc<ThreadRegistry>) -> ThreadMapServer {
        ThreadMapServer { registry }
    }

    fn make_thread(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let params = call.params();
        let client_name = params
            .pointer(make_thread_params::NAME)
            .text_bytes()
            .map_err(build_failure)?
            .unwrap_or_default();
        let client_name = String::from_utf8_lossy(client_name).into_owned();
        let thread = self.registry.make(&client_name)?;
        let results = call.results();
        let root = results
            .init_root(pointer_result::SIZE)
            .map_err(build_failure)?;
        results
            .set_capability(root, pointer_result::RESULT, thread)
            .map_err(build_failure)
    }
}

impl Capability for ThreadMapServer {
    fn interface(&self) -> InterfaceId {
        THREAD_MAP
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let method = call.method();
        if method == MAKE_THREAD {
            return self.make_thread(call);
        }
        if method == MAKE_POOL {
            let count = call.params().get(make_pool_params::COUNT);
            return self.registry.make_pool(count);
        }
        Err(ExceptionInfo::unimplemented(super::METHOD_NOT_IMPLEMENTED))
    }
}

/// The exception for results that could not be written.
fn build_failure(error: crate::wire::WireError) -> ExceptionInfo {
    ExceptionInfo::failed(format!("the results could not be written: {error}"))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]
mod tests {
    use std::sync::mpsc;

    use super::{Job, ServerSettings, ThreadRegistry};
    use crate::rpc::protocol::ExceptionInfo;

    /// Closed, a thread does the calls it already has, and takes no other: whoever posts one keeps it, to
    /// say that the connection has ended.
    #[test]
    fn breaking_a_closed_thread_takes_no_more_call() {
        let registry = ThreadRegistry::new(ServerSettings::new("test"));
        let thread = registry.make("worker").unwrap();
        let (sender, done) = mpsc::channel();
        let of_a_call = |number: u32| -> Job {
            let sender = sender.clone();
            Box::new(move || sender.send(number).unwrap())
        };

        assert!(thread.post(of_a_call(1)).is_ok());
        registry.close_all();
        let refused = thread.post(of_a_call(2));

        assert_eq!(done.recv().unwrap(), 1);
        let kept = refused.err().unwrap();
        kept();
        assert_eq!(done.recv().unwrap(), 2);
    }

    /// The threads of a pool take the calls in turn, and each thread has a number of its own.
    #[test]
    fn passing_the_threads_of_a_pool_take_turns() {
        let registry = ThreadRegistry::new(ServerSettings::new("test"));
        assert!(registry.next_pool_thread().is_none());
        registry.make_pool(3).unwrap();

        let turns: Vec<String> = (0..5)
            .map(|_| registry.next_pool_thread().unwrap().name.clone())
            .collect();

        let process = std::process::id();
        let expected = [0, 1, 2, 0, 1]
            .map(|number| format!("test-{process}/ipc-{number} (from pool/{number})"));
        assert_eq!(turns, expected);
    }

    /// Let go by everyone, a thread ends without being closed.
    #[test]
    fn derived_a_thread_let_go_ends_by_itself() {
        let registry = ThreadRegistry::new(ServerSettings::new("test"));
        let thread = registry.make("worker").unwrap();
        let (kept_by_the_thread, ended) = mpsc::channel::<()>();
        let holding: Job = Box::new(move || drop(kept_by_the_thread));
        assert!(thread.post(holding).is_ok());

        drop(thread);

        assert_eq!(ended.recv(), Err(mpsc::RecvError));
        assert!(registry.make("another").is_ok());
    }

    /// A call that asks for a thread may still run while its connection ends: a thread made then would
    /// be closed by nobody.
    #[test]
    fn breaking_a_closed_connection_makes_no_more_thread() {
        let registry = ThreadRegistry::new(ServerSettings::new("test"));
        drop(registry.make("before").unwrap());
        registry.close_all();
        assert_eq!(
            registry.make("after").err(),
            Some(ExceptionInfo::failed("the connection is closed"))
        );
    }
}
