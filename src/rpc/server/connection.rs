// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! One connection: its reader, its tables (exports, answers), and the way a call goes from
//! its message to its `Return`, with the meaning the reference implementation gives them
//! (`capnproto/capnproto@373e61ec c++/src/capnp/rpc.c++`).
//!
//! The tables are shared with the server threads under one lock, which is never held while
//! a capability runs or while a message is written.
//!
//! The messages of the client, and the calls that waited for an answer, are taken one at a
//! time, by the thread that has the [`Turn`]: what the single event loop of libmultiprocess
//! gives it. A call then never passes one sent before it, and an answer stays while the
//! calls queued on it are taken, however soon the client sends its `Finish`.
//! The calls that run on a server thread run out of the turn.

use std::collections::HashMap;
use std::io;
use std::io::Write;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use super::call::{
    CallEnvironment, IncomingCall, ParamCapability, PlacedCapability, ResultsBuilder,
};
use super::threads::{Job, ThreadMapServer, ThreadRegistry, ThreadServer};
use super::{Cancellation, Capability, ServerSettings, WipeBytes, method_not_implemented};
use crate::rpc::protocol::{
    CallMessage, CapDescriptor, ExceptionInfo, MessageTarget, OutgoingPayload, PromisedAnswer,
    Resolution, RpcMessage, begin_return_results, decode_message, encode_abort, encode_release,
    encode_return_canceled, encode_return_exception, encode_unimplemented, finish_payload, payload,
};
use crate::rpc::socket::SocketReader;
use crate::schema::proxy::context;
use crate::schema::{Execution, Method};
use crate::wire::frame::{FrameError, OwnedMessage, read_message};
use crate::wire::reader::{MessageReader, StructReader};
use crate::wire::{ReadLimits, WireError};

/// A handle on a connection being served, to close it from elsewhere (at shutdown).
#[derive(Debug)]
pub struct ConnectionHandle {
    stream: UnixStream,
}

impl ConnectionHandle {
    /// A handle on the connection of `stream`.
    ///
    /// # Errors
    ///
    /// The error of duplicating the socket.
    pub fn for_stream(stream: &UnixStream) -> io::Result<ConnectionHandle> {
        Ok(ConnectionHandle {
            stream: stream.try_clone()?,
        })
    }

    /// Closes the connection: its reader ends, its calls are canceled, its threads end.
    ///
    /// # Errors
    ///
    /// The error of shutting the socket down.
    pub fn close(&self) -> io::Result<()> {
        shut_down(&self.stream)
    }
}

/// Closes both sides of `stream`, or its sending side alone when the system refuses: macOS
/// does so once the peer has shut its own side (`NotConnected`), and would leave a write
/// that waits for that peer waiting for ever. A socket already closed is no fault.
pub(crate) fn shut_down(stream: &UnixStream) -> io::Result<()> {
    match stream.shutdown(Shutdown::Both) {
        Err(error) if error.kind() == io::ErrorKind::NotConnected => {}
        other => return other,
    }
    match stream.shutdown(Shutdown::Write) {
        Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(()),
        other => other,
    }
}

/// Why a connection was closed by the server.
#[derive(Debug)]
enum ConnectionFault {
    /// The stream failed, or a frame was refused.
    Frame(FrameError),
    /// A message was not well formed.
    Wire(WireError),
    /// The client broke the protocol.
    Protocol(String),
    /// The client aborted: its reason, kept for the server's log.
    Aborted(ExceptionInfo),
    /// A message could not be written: the error, kept for the server's log.
    Write(io::Error),
}

impl From<WireError> for ConnectionFault {
    fn from(error: WireError) -> ConnectionFault {
        ConnectionFault::Wire(error)
    }
}

impl ConnectionFault {
    /// The reason sent in an `Abort` before closing, when one is sent.
    fn abort_reason(&self) -> Option<String> {
        match self {
            ConnectionFault::Wire(error) | ConnectionFault::Frame(FrameError::Wire(error)) => {
                Some(format!("Peer sent invalid message: {error}"))
            }
            ConnectionFault::Protocol(reason) => Some(reason.clone()),
            ConnectionFault::Frame(FrameError::Stream(_))
            | ConnectionFault::Aborted(_)
            | ConnectionFault::Write(_) => None,
        }
    }

    /// Why the connection ended, for the server's log.
    fn describe(&self) -> String {
        match self {
            ConnectionFault::Frame(error) => format!("frame: {error}"),
            ConnectionFault::Wire(error) => format!("invalid message: {error}"),
            ConnectionFault::Protocol(reason) => format!("protocol: {reason}"),
            ConnectionFault::Aborted(exception) => {
                format!("the client aborted: {}", exception.reason)
            }
            ConnectionFault::Write(error) => format!("write: {error}"),
        }
    }
}

/// How a connection ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionEnd {
    /// The client closed it between two messages.
    ClosedByClient,
    /// It was closed on a fault: why.
    Fault(String),
}

/// A capability exported to the client, and the references the client holds.
struct Export {
    capability: Arc<dyn Capability>,
    reference_count: u32,
}

/// Where an answer stands.
enum AnswerState {
    /// The call runs; the calls that need its results wait here.
    Running { waiting: Vec<PendingCall> },
    /// The call returned these capabilities, exported under these ids.
    Returned {
        capabilities: Vec<PlacedCapability>,
        export_ids: Vec<u32>,
    },
    /// The call failed.
    Failed(ExceptionInfo),
}

/// A message of the client. Once its call is known to be for an object that wants its calls wiped, the last one who holds
/// the message wipes it.
struct KeptMessage {
    message: OwnedMessage,
    wipe: OnceLock<WipeBytes>,
}

impl KeptMessage {
    fn new(message: OwnedMessage) -> KeptMessage {
        KeptMessage {
            message,
            wipe: OnceLock::new(),
        }
    }

    fn reader(&self) -> MessageReader<'_> {
        MessageReader::new(&self.message, &ReadLimits::REFERENCE)
    }
}

impl Drop for KeptMessage {
    fn drop(&mut self) {
        if let Some(wipe) = self.wipe.get() {
            wipe(self.message.bytes_mut());
        }
    }
}

/// One question of the client, from this side.
struct Answer {
    state: AnswerState,
    /// Whether the client sent `Finish` while the call still ran.
    is_finished: bool,
    cancellation: Arc<Cancellation>,
    /// What wipes the answer once it is sent, when the object called asks for it.
    wipe: Option<WipeBytes>,
}

#[derive(Default)]
struct ConnectionState {
    /// Nobody is there for an answer any more: set at once, before the calls are canceled one by one.
    is_over: bool,
    exports: HashMap<u32, Export>,
    export_ids_by_object: HashMap<usize, u32>,
    next_export_id: u32,
    answers: HashMap<u32, Answer>,
}

/// A call not run yet: its message, and the capabilities it names that are known so far.
///
/// Each is kept from the moment it is known: the client may release its target, or send
/// `Finish` for an answer it names, while another of them is still awaited.
struct PendingCall {
    message: Arc<KeptMessage>,
    target: Option<Arc<dyn Capability>>,
    /// Those of its parameters, in the order of the message.
    params: Vec<Option<ParamCapability>>,
}

/// A call whose capabilities are all known.
struct ResolvedCall {
    message: Arc<KeptMessage>,
    target: Arc<dyn Capability>,
    params: Vec<ParamCapability>,
}

/// Where a call stands once what can be resolved is.
enum CallStanding {
    Ready(ResolvedCall),
    /// It waits for the answer to this question.
    WaitsFor(u32, PendingCall),
}

impl PendingCall {
    fn new(message: &Arc<KeptMessage>) -> PendingCall {
        PendingCall {
            message: Arc::clone(message),
            target: None,
            params: Vec::new(),
        }
    }

    /// Resolves every capability that `call`, the call of this message, names and that is
    /// not known yet.
    fn resolve(
        mut self,
        state: &ConnectionState,
        call: &CallMessage<'_>,
    ) -> Result<CallStanding, TargetFault> {
        let target = match self.target {
            Some(known) => Resolved::Ready(known),
            None => resolve_target(state, &call.target)?,
        };
        let descriptors = &call.params.capabilities;
        let mut params = Vec::with_capacity(descriptors.len());
        let mut awaited_by_a_param = None;
        for (position, descriptor) in descriptors.iter().enumerate() {
            let known = self.params.get_mut(position).and_then(Option::take);
            match known.map_or_else(|| resolve_param(state, descriptor), Resolved::Ready) {
                Resolved::Ready(param) => params.push(Some(param)),
                Resolved::WaitsFor(awaited) => {
                    awaited_by_a_param.get_or_insert(awaited);
                    params.push(None);
                }
            }
        }
        let message = self.message;
        let (known_target, awaited) = match (target, awaited_by_a_param) {
            (Resolved::Ready(target), None) => {
                return Ok(CallStanding::Ready(ResolvedCall {
                    message,
                    target,
                    params: params.into_iter().flatten().collect(),
                }));
            }
            (Resolved::Ready(target), Some(awaited)) => (Some(target), awaited),
            (Resolved::WaitsFor(awaited), _) => (None, awaited),
        };
        let still_pending = PendingCall {
            message,
            target: known_target,
            params,
        };
        Ok(CallStanding::WaitsFor(awaited, still_pending))
    }
}

/// The right to take the messages of the connection and the calls that waited: one thread
/// has it at a time. It is asked for before the lock of the tables and the writer's, never
/// after.
struct Turn;

/// What every thread of the connection shares.
struct Shared {
    turn: Mutex<Turn>,
    writer: Mutex<UnixStream>,
    state: Mutex<ConnectionState>,
    bootstrap: Arc<dyn Capability>,
    thread_map: Arc<dyn Capability>,
    threads: Arc<ThreadRegistry>,
}

/// A call ready to run: everything it needs once its message is decoded again.
struct Dispatch {
    message: Arc<KeptMessage>,
    question_id: u32,
    method: Method,
    capability: Arc<dyn Capability>,
    params: Vec<ParamCapability>,
    cancellation: Arc<Cancellation>,
}

/// What a capability reference resolves to, now.
enum Resolved<Value> {
    Ready(Value),
    /// The answer it needs is still running.
    WaitsFor(u32),
}

/// The identity of an object, to export it once however often it is returned.
fn object_identity(capability: &Arc<dyn Capability>) -> usize {
    Arc::as_ptr(capability).cast::<()>().addr()
}

/// Serves `stream` until the client closes it or breaks the protocol: the bootstrap
/// capability is `bootstrap`. Says how the connection ended.
///
/// # Errors
///
/// The error of duplicating the socket for writing.
pub fn serve_connection(
    stream: UnixStream,
    bootstrap: Arc<dyn Capability>,
    settings: ServerSettings,
) -> io::Result<ConnectionEnd> {
    let threads = Arc::new(ThreadRegistry::new(settings));
    let thread_map: Arc<dyn Capability> = Arc::new(ThreadMapServer::new(Arc::clone(&threads)));
    let shared = Arc::new(Shared {
        turn: Mutex::new(Turn),
        writer: Mutex::new(stream.try_clone()?),
        state: Mutex::new(ConnectionState::default()),
        bootstrap,
        thread_map,
        threads,
    });
    let mut reader = SocketReader::new(stream);
    let fault = read_until_closed(&shared, &mut reader).err();
    if let Some(reason) = fault.as_ref().and_then(ConnectionFault::abort_reason) {
        // The client may already be gone; the connection closes either way.
        shared
            .send_frame(encode_abort(&ExceptionInfo::failed(reason)))
            .ok();
    }
    shared.close();
    shut_down(reader.socket())?;
    Ok(match fault {
        None => ConnectionEnd::ClosedByClient,
        Some(fault) => ConnectionEnd::Fault(fault.describe()),
    })
}

fn read_until_closed(
    shared: &Arc<Shared>,
    reader: &mut SocketReader,
) -> Result<(), ConnectionFault> {
    loop {
        let Some(message) =
            read_message(reader, &ReadLimits::REFERENCE).map_err(ConnectionFault::Frame)?
        else {
            return Ok(());
        };
        let turn = shared.take_turn();
        shared.handle_message(&Arc::new(KeptMessage::new(message)))?;
        drop(turn);
    }
}

impl Shared {
    fn take_turn(&self) -> MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock(&self) -> MutexGuard<'_, ConnectionState> {
        // The tables are updated in whole steps; a thread that panicked leaves them usable.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Writes one message, whole.
    fn send(&self, frame: &[u8]) -> Result<(), ConnectionFault> {
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        writer.write_all(frame).map_err(ConnectionFault::Write)
    }

    fn send_frame(&self, frame: Result<Vec<u8>, WireError>) -> Result<(), ConnectionFault> {
        self.send(&frame?)
    }

    fn close(&self) {
        let cancellations: Vec<Arc<Cancellation>> = {
            let mut state = self.lock();
            state.is_over = true;
            state.exports.clear();
            state.export_ids_by_object.clear();
            let answers = std::mem::take(&mut state.answers);
            answers
                .into_values()
                .map(|answer| answer.cancellation)
                .collect()
        };
        for cancellation in cancellations {
            cancellation.cancel();
        }
        self.threads.close_all();
    }

    /// Takes one message of the client, in the caller's turn.
    fn handle_message(self: &Arc<Self>, message: &Arc<KeptMessage>) -> Result<(), ConnectionFault> {
        let reader = message.reader();
        match decode_message(&reader)? {
            RpcMessage::Bootstrap { question_id } => self.answer_bootstrap(question_id),
            RpcMessage::Call(call) => {
                Shared::register_answer(&mut self.lock(), call.question_id)?;
                let released = self.take_call(PendingCall::new(message), &call)?;
                self.take_released(released)
            }
            RpcMessage::Finish {
                question_id,
                releases_result_caps,
            } => self.take_finish(question_id, releases_result_caps),
            RpcMessage::Release {
                capability_id,
                reference_count,
            } => self.release_export(capability_id, reference_count),
            RpcMessage::Resolve { resolution, .. } => self.take_resolve(&resolution),
            RpcMessage::Disembargo { .. } | RpcMessage::Unsupported { .. } => {
                self.send_frame(encode_unimplemented(&reader))
            }
            // The client did not understand a message of ours: nothing to undo.
            RpcMessage::Unimplemented => Ok(()),
            RpcMessage::Abort(exception) => Err(ConnectionFault::Aborted(exception)),
            RpcMessage::Return(_) => Err(ConnectionFault::Protocol(
                "Return for a question this server never asked".to_owned(),
            )),
        }
    }

    /// Exports `capability` once more: its id, its count raised.
    fn export(
        state: &mut ConnectionState,
        capability: Arc<dyn Capability>,
    ) -> Result<u32, ConnectionFault> {
        let identity = object_identity(&capability);
        if let Some(capability_id) = state.export_ids_by_object.get(&identity).copied()
            && let Some(export) = state.exports.get_mut(&capability_id)
        {
            export.reference_count = export.reference_count.saturating_add(1);
            return Ok(capability_id);
        }
        let capability_id = state.next_export_id;
        state.next_export_id = capability_id
            .checked_add(1)
            .ok_or_else(|| ConnectionFault::Protocol("export ids exhausted".to_owned()))?;
        state.exports.insert(
            capability_id,
            Export {
                capability,
                reference_count: 1,
            },
        );
        state.export_ids_by_object.insert(identity, capability_id);
        Ok(capability_id)
    }

    fn register_answer(
        state: &mut ConnectionState,
        question_id: u32,
    ) -> Result<(), ConnectionFault> {
        if state.answers.contains_key(&question_id) {
            return Err(ConnectionFault::Protocol(format!(
                "question {question_id} is already in use"
            )));
        }
        state.answers.insert(
            question_id,
            Answer {
                state: AnswerState::Running {
                    waiting: Vec::new(),
                },
                is_finished: false,
                cancellation: Arc::new(Cancellation::default()),
                wipe: None,
            },
        );
        Ok(())
    }

    /// The bootstrap capability, as the results of `question_id`: a capability pointer at
    /// index 0 (`rpc.capnp`, `Return.results`).
    fn answer_bootstrap(&self, question_id: u32) -> Result<(), ConnectionFault> {
        let frame = {
            let mut state = self.lock();
            Shared::register_answer(&mut state, question_id)?;
            let capability_id = Shared::export(&mut state, Arc::clone(&self.bootstrap))?;
            if let Some(answer) = state.answers.get_mut(&question_id) {
                answer.state = AnswerState::Returned {
                    capabilities: vec![(Some(Vec::new()), Arc::clone(&self.bootstrap))],
                    export_ids: vec![capability_id],
                };
            }
            let mut outgoing = begin_return_results(question_id)?;
            let payload_slot = outgoing.payload;
            outgoing
                .builder
                .set_capability(payload_slot, payload::CONTENT, 0)?;
            finish_payload(outgoing, &[CapDescriptor::SenderHosted(capability_id)])?
        };
        self.send(&frame)
    }

    fn take_finish(
        &self,
        question_id: u32,
        releases_result_caps: bool,
    ) -> Result<(), ConnectionFault> {
        let mut state = self.lock();
        let Some(answer) = state.answers.get_mut(&question_id) else {
            return Err(ConnectionFault::Protocol(format!(
                "'Finish' for invalid question ID {question_id}."
            )));
        };
        if let AnswerState::Running { .. } = answer.state {
            answer.is_finished = true;
            let cancellation = Arc::clone(&answer.cancellation);
            drop(state);
            cancellation.cancel();
            return Ok(());
        }
        let Some(finished) = state.answers.remove(&question_id) else {
            return Ok(());
        };
        if let AnswerState::Returned { export_ids, .. } = finished.state
            && releases_result_caps
        {
            for capability_id in export_ids {
                Shared::release_in(&mut state, capability_id, 1)?;
            }
        }
        Ok(())
    }

    fn release_export(
        &self,
        capability_id: u32,
        reference_count: u32,
    ) -> Result<(), ConnectionFault> {
        let mut state = self.lock();
        Shared::release_in(&mut state, capability_id, reference_count)
    }

    fn release_in(
        state: &mut ConnectionState,
        capability_id: u32,
        reference_count: u32,
    ) -> Result<(), ConnectionFault> {
        let Some(export) = state.exports.get_mut(&capability_id) else {
            return Err(ConnectionFault::Protocol(format!(
                "Tried to release invalid export ID {capability_id}."
            )));
        };
        let Some(left) = export.reference_count.checked_sub(reference_count) else {
            return Err(ConnectionFault::Protocol(format!(
                "Tried to drop export's refcount below zero ({capability_id})."
            )));
        };
        export.reference_count = left;
        if left == 0
            && let Some(released) = state.exports.remove(&capability_id)
        {
            state
                .export_ids_by_object
                .remove(&object_identity(&released.capability));
        }
        Ok(())
    }

    /// A promise of the client resolved: this side keeps no client capability beyond a
    /// call, so the reference the resolution carries is released at once.
    fn take_resolve(&self, resolution: &Resolution) -> Result<(), ConnectionFault> {
        match resolution {
            Resolution::Capability(
                CapDescriptor::SenderHosted(capability_id)
                | CapDescriptor::SenderPromise(capability_id),
            ) => self.send_frame(encode_release(*capability_id, 1)),
            Resolution::Capability(_) | Resolution::Exception(_) => Ok(()),
        }
    }
}

/// How the answer a call waited for ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AwaitedEnd {
    Answered,
    Canceled,
}

/// The calls that waited for an answer, in the order they came, now that it is in.
///
/// What ends a call gives these back instead of taking them: [`Shared::take_released`]
/// alone takes them, one after the other. A client may address each call to the result of
/// the one before, as many times as it likes; taken from within one another, 100 000 of
/// them would overflow the stack and end the process.
#[must_use]
struct ReleasedCalls {
    calls: Vec<PendingCall>,
    awaited_end: AwaitedEnd,
}

impl ReleasedCalls {
    /// No call waited.
    const fn none() -> ReleasedCalls {
        ReleasedCalls {
            calls: Vec::new(),
            awaited_end: AwaitedEnd::Answered,
        }
    }
}

impl Shared {
    /// Takes `pending`, whose message holds `call` and whose answer is registered: run, or
    /// queued behind the answer it needs. Gives back the calls it released.
    fn take_call(
        self: &Arc<Self>,
        pending: PendingCall,
        call: &CallMessage<'_>,
    ) -> Result<ReleasedCalls, ConnectionFault> {
        let question_id = call.question_id;
        if !call.sends_results_to_caller {
            let refusal =
                ExceptionInfo::unimplemented("results sent elsewhere (level 3) are not served");
            return self.end_call(question_id, Err(refusal));
        }
        let mut state = self.lock();
        let Some(answer) = state.answers.get(&question_id) else {
            return Ok(ReleasedCalls::none());
        };
        let cancellation = Arc::clone(&answer.cancellation);
        if state.is_over || cancellation.is_canceled() {
            drop(state);
            return self.end_call(question_id, Err(given_up_before_its_turn()));
        }
        let resolved = match pending.resolve(&state, call) {
            Ok(CallStanding::Ready(resolved)) => resolved,
            Ok(CallStanding::WaitsFor(awaited, still_pending)) => {
                Shared::wait_behind(&mut state, awaited, still_pending);
                return Ok(ReleasedCalls::none());
            }
            Err(TargetFault::Protocol(reason)) => return Err(ConnectionFault::Protocol(reason)),
            Err(TargetFault::Broken(exception)) => {
                drop(state);
                return self.end_call(question_id, Err(exception));
            }
        };
        if let Some(wipe) = resolved.target.wipe() {
            resolved.message.wipe.get_or_init(|| wipe);
            if let Some(kept) = state.answers.get_mut(&question_id) {
                kept.wipe = Some(wipe);
            }
        }
        drop(state);
        let dispatch = Dispatch {
            message: resolved.message,
            question_id,
            method: Method {
                interface: call.interface,
                ordinal: call.method_id,
                name: "",
                execution: Execution::OnEventLoop,
            },
            capability: resolved.target,
            params: resolved.params,
            cancellation,
        };
        self.route(dispatch, call)
    }

    /// Queues `pending` behind the running answer `awaited`.
    fn wait_behind(state: &mut ConnectionState, awaited: u32, pending: PendingCall) {
        if let Some(Answer {
            state: AnswerState::Running { waiting },
            ..
        }) = state.answers.get_mut(&awaited)
        {
            waiting.push(pending);
        }
    }

    /// Runs the call where its method says: at once, on a thread of its own, or on the thread its
    /// `Context` names, or one of the pool. Gives back the calls it released.
    fn route(
        self: &Arc<Self>,
        mut dispatch: Dispatch,
        call: &CallMessage<'_>,
    ) -> Result<ReleasedCalls, ConnectionFault> {
        let question_id = dispatch.question_id;
        let is_same_interface = dispatch.capability.interface() == call.interface;
        let method = is_same_interface.then(|| dispatch.capability.method(call.method_id));
        let Some(method) = method.flatten() else {
            let refusal = method_not_implemented(call.interface, call.method_id);
            return self.end_call(question_id, Err(ExceptionInfo::unimplemented(refusal)));
        };
        dispatch.method = method;
        let thread = match method.execution {
            Execution::OnEventLoop => {
                let outcome = self.serve(&dispatch);
                return self.end_call(question_id, outcome);
            }
            Execution::OnItsOwnThread => self.threads.make_for_one_call(method.name),
            Execution::OnContextThread { context } => call
                .params
                .content
                .struct_value()
                .map_err(unreadable_call)
                .and_then(|params| self.context_thread(&params, context, &dispatch.params)),
        };
        let thread = match thread {
            Ok(thread) => thread,
            Err(refusal) => return self.end_call(question_id, Err(refusal)),
        };
        let shared = Arc::clone(self);
        let job: Job = Box::new(move || shared.run(&dispatch));
        if thread.post(job).is_err() {
            return self.end_call(
                question_id,
                Err(ExceptionInfo::failed("the thread is closed")),
            );
        }
        Ok(ReleasedCalls::none())
    }

    /// The server thread named by the `Context` of `params`, as libmultiprocess finds it
    /// (`type-context.h:200-260`): one of the pool when none is named and a pool exists.
    fn context_thread(
        &self,
        params: &StructReader<'_>,
        context_pointer: crate::wire::PointerField,
        capabilities: &[ParamCapability],
    ) -> Result<Arc<ThreadServer>, ExceptionInfo> {
        let invalid = || ExceptionInfo::failed("invalid thread handle");
        let context_struct = params
            .pointer(context_pointer)
            .struct_value()
            .map_err(|_unreadable| invalid())?;
        let thread_index = context_struct
            .pointer(context::THREAD)
            .capability_index()
            .map_err(|_not_a_capability| invalid())?;
        let Some(thread_index) = thread_index else {
            return self.threads.next_pool_thread().ok_or_else(|| {
                ExceptionInfo::failed("no thread specified and no pool configured")
            });
        };
        let entry = usize::try_from(thread_index)
            .ok()
            .and_then(|position| capabilities.get(position));
        let Some(ParamCapability::Local(capability)) = entry else {
            return Err(invalid());
        };
        let shared_capability: Arc<dyn Capability> = Arc::clone(capability);
        let as_any: Arc<dyn std::any::Any + Send + Sync> = shared_capability;
        let Ok(thread) = as_any.downcast::<ThreadServer>() else {
            return Err(invalid());
        };
        Ok(thread)
    }

    /// Runs one call on its thread, then, in its turn, sends its `Return` and takes the
    /// calls that waited for it; a failure to write closes the connection.
    fn run(self: &Arc<Self>, dispatch: &Dispatch) {
        // It may have waited long for its thread, and its client may have left since: the reference does not make a call
        // canceled before it could be executed either (`mp/type-context.h`).
        let outcome = if dispatch.cancellation.is_canceled() || self.lock().is_over {
            Err(given_up_before_its_turn())
        } else {
            self.serve(dispatch)
        };
        let turn = self.take_turn();
        let taken = self
            .end_call(dispatch.question_id, outcome)
            .and_then(|released| self.take_released(released));
        if taken.is_err() {
            // The next call of this thread may begin before the reader sees the connection end.
            self.lock().is_over = true;
            if let Ok(writer) = self.writer.lock() {
                // The reader then sees the connection end and closes it; a socket already
                // shut is no further fault.
                shut_down(&writer).ok();
            }
        }
        drop(turn);
    }

    fn serve(&self, dispatch: &Dispatch) -> Result<ResultsBuilder, ExceptionInfo> {
        let reader = dispatch.message.reader();
        let RpcMessage::Call(call) = decode_message(&reader).map_err(unreadable_call)? else {
            return Err(ExceptionInfo::failed(
                "the call's message is no longer a call",
            ));
        };
        let params = call
            .params
            .content
            .struct_value()
            .map_err(unreadable_call)?;
        let results = ResultsBuilder::new(
            begin_return_results(dispatch.question_id).map_err(unreadable_call)?,
        );
        let mut incoming = IncomingCall::new(
            dispatch.method,
            params,
            &dispatch.params,
            results,
            CallEnvironment {
                cancellation: Arc::clone(&dispatch.cancellation),
                thread_map: Arc::clone(&self.thread_map),
            },
        );
        // A panic would end the thread without an answer, and its caller would wait for ever.
        let called = catch_unwind(AssertUnwindSafe(|| dispatch.capability.call(&mut incoming)));
        called.map_err(|_panic| {
            let name = dispatch.method.name;
            ExceptionInfo::failed(format!(
                "the method {name} stopped before its answer: it panicked"
            ))
        })??;
        Ok(incoming.into_results())
    }

    /// Ends the call `question_id` with `outcome`: its capabilities exported, its `Return`
    /// sent. Gives back the calls that waited for it.
    fn end_call(
        &self,
        question_id: u32,
        outcome: Result<ResultsBuilder, ExceptionInfo>,
    ) -> Result<ReleasedCalls, ConnectionFault> {
        let (mut frame, wipe, released) = {
            let mut state = self.lock();
            let Some(answer) = state.answers.get_mut(&question_id) else {
                return Ok(ReleasedCalls::none());
            };
            let calls = match &mut answer.state {
                AnswerState::Running { waiting } => std::mem::take(waiting),
                AnswerState::Returned { .. } | AnswerState::Failed(_) => Vec::new(),
            };
            let wipe = answer.wipe;
            let (frame, awaited_end) = if answer.is_finished {
                state.answers.remove(&question_id);
                if let (Some(wipe), Ok(unwanted)) = (wipe, outcome) {
                    unwanted.wipe_with(wipe);
                }
                (encode_return_canceled(question_id)?, AwaitedEnd::Canceled)
            } else {
                let frame = Shared::returned(&mut state, question_id, outcome)?;
                (frame, AwaitedEnd::Answered)
            };
            let released = ReleasedCalls { calls, awaited_end };
            (frame, wipe, released)
        };
        let sent = self.send(&frame);
        if let Some(wipe) = wipe {
            wipe(&mut frame);
        }
        sent.map(|()| released)
    }

    /// Takes `released`, and every call they release in turn, those before the next one.
    fn take_released(self: &Arc<Self>, released: ReleasedCalls) -> Result<(), ConnectionFault> {
        let mut to_take = Vec::new();
        push_in_reverse(&mut to_take, released);
        while let Some((pending, awaited_end)) = to_take.pop() {
            let message = Arc::clone(&pending.message);
            let reader = message.reader();
            let RpcMessage::Call(call) = decode_message(&reader)? else {
                continue;
            };
            let released_in_turn = match awaited_end {
                AwaitedEnd::Answered => self.take_call(pending, &call)?,
                AwaitedEnd::Canceled => {
                    let refusal =
                        ExceptionInfo::failed("the call it was pipelined on was canceled");
                    self.end_call(call.question_id, Err(refusal))?
                }
            };
            push_in_reverse(&mut to_take, released_in_turn);
        }
        Ok(())
    }

    /// The `Return` of `outcome`, the answer's state updated.
    fn returned(
        state: &mut ConnectionState,
        question_id: u32,
        outcome: Result<ResultsBuilder, ExceptionInfo>,
    ) -> Result<Vec<u8>, ConnectionFault> {
        let (outgoing, placed) = match outcome.and_then(parts_that_fit) {
            Ok(parts) => parts,
            Err(exception) => {
                let frame = encode_return_exception(question_id, &exception)?;
                if let Some(answer) = state.answers.get_mut(&question_id) {
                    answer.state = AnswerState::Failed(exception);
                }
                return Ok(frame);
            }
        };
        let mut descriptors = Vec::with_capacity(placed.len());
        let mut export_ids = Vec::with_capacity(placed.len());
        for (_, capability) in &placed {
            let capability_id = Shared::export(state, Arc::clone(capability))?;
            descriptors.push(CapDescriptor::SenderHosted(capability_id));
            export_ids.push(capability_id);
        }
        let frame = finish_payload(outgoing, &descriptors)?;
        if let Some(answer) = state.answers.get_mut(&question_id) {
            answer.state = AnswerState::Returned {
                capabilities: placed,
                export_ids,
            };
        }
        Ok(frame)
    }
}

/// What the answer is made of, once it is known to have the room for its last part, the table of its capabilities.
/// Found out later, that would be the end of the connection, and not of this call alone.
fn parts_that_fit(
    results: ResultsBuilder,
) -> Result<(OutgoingPayload, Vec<PlacedCapability>), ExceptionInfo> {
    let (outgoing, placed) = results.into_parts()?;
    outgoing.check_room_for_table(placed.len())?;
    Ok((outgoing, placed))
}

/// The end of a call whose client gave it up while it waited: its method is not called, for nobody wants what it would do.
fn given_up_before_its_turn() -> ExceptionInfo {
    ExceptionInfo::failed("the call was given up before its turn")
}

/// The failure of a call whose message or parameters cannot be read: that call's alone, the
/// connection stays.
fn unreadable_call(error: WireError) -> ExceptionInfo {
    ExceptionInfo::failed(format!("the call's message: {error}"))
}

/// Puts `released` on the stack `to_take`, the first of them on top.
fn push_in_reverse(to_take: &mut Vec<(PendingCall, AwaitedEnd)>, released: ReleasedCalls) {
    let awaited_end = released.awaited_end;
    for pending in released.calls.into_iter().rev() {
        to_take.push((pending, awaited_end));
    }
}

/// Why a call's target cannot be used.
enum TargetFault {
    /// The client named an export or question that does not exist: Cap'n Proto's C++
    /// implementation aborts the connection.
    Protocol(String),
    /// The target is a failed answer, or holds no capability there.
    Broken(ExceptionInfo),
}

fn resolve_target(
    state: &ConnectionState,
    target: &MessageTarget,
) -> Result<Resolved<Arc<dyn Capability>>, TargetFault> {
    match target {
        MessageTarget::ImportedCapability(capability_id) => {
            match state.exports.get(capability_id) {
                Some(export) => Ok(Resolved::Ready(Arc::clone(&export.capability))),
                None => Err(TargetFault::Protocol(format!(
                    "Message target is not a current export ID ({capability_id})."
                ))),
            }
        }
        MessageTarget::PromisedAnswer(promised) => match resolve_promised(state, promised) {
            PromisedResolution::Capability(capability) => Ok(Resolved::Ready(capability)),
            PromisedResolution::Running => Ok(Resolved::WaitsFor(promised.question_id)),
            PromisedResolution::Missing => Err(TargetFault::Protocol(format!(
                "PromisedAnswer.questionId {} is not a current question.",
                promised.question_id
            ))),
            PromisedResolution::Broken(exception) => Err(TargetFault::Broken(exception)),
        },
    }
}

/// What a promised answer leads to now.
enum PromisedResolution {
    Capability(Arc<dyn Capability>),
    Running,
    Missing,
    Broken(ExceptionInfo),
}

fn resolve_promised(state: &ConnectionState, promised: &PromisedAnswer) -> PromisedResolution {
    let Some(answer) = state.answers.get(&promised.question_id) else {
        return PromisedResolution::Missing;
    };
    match &answer.state {
        AnswerState::Running { .. } => PromisedResolution::Running,
        AnswerState::Failed(exception) => PromisedResolution::Broken(exception.clone()),
        AnswerState::Returned { capabilities, .. } => {
            let found = capabilities
                .iter()
                .find(|(path, _)| path.as_ref() == Some(&promised.transform))
                .map(|(_, capability)| Arc::clone(capability));
            match found {
                Some(capability) => PromisedResolution::Capability(capability),
                None => {
                    PromisedResolution::Broken(ExceptionInfo::failed("Called null capability."))
                }
            }
        }
    }
}

fn resolve_param(state: &ConnectionState, descriptor: &CapDescriptor) -> Resolved<ParamCapability> {
    let param = match descriptor {
        CapDescriptor::None => ParamCapability::Null,
        CapDescriptor::SenderHosted(capability_id)
        | CapDescriptor::SenderPromise(capability_id) => ParamCapability::Remote {
            import_id: *capability_id,
        },
        CapDescriptor::ReceiverHosted(capability_id) => match state.exports.get(capability_id) {
            Some(export) => ParamCapability::Local(Arc::clone(&export.capability)),
            None => ParamCapability::Broken(format!(
                "invalid 'receiverHosted' export ID {capability_id}"
            )),
        },
        CapDescriptor::ReceiverAnswer(promised) => match resolve_promised(state, promised) {
            PromisedResolution::Capability(capability) => ParamCapability::Local(capability),
            PromisedResolution::Running => return Resolved::WaitsFor(promised.question_id),
            PromisedResolution::Missing => {
                ParamCapability::Broken("invalid 'receiverAnswer'".to_owned())
            }
            PromisedResolution::Broken(exception) => ParamCapability::Broken(exception.reason),
        },
        CapDescriptor::ThirdPartyHosted | CapDescriptor::Unknown(_) => {
            ParamCapability::Broken("third-party capabilities are not served".to_owned())
        }
    };
    Resolved::Ready(param)
}
