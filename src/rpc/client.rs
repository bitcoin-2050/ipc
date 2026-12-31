// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A blocking client of a Cap'n Proto RPC server over a Unix socket: one reader thread
//! hands each `Return` to the caller waiting for it, so that several threads may call at
//! once, and a call may be addressed to the result of a call not yet returned
//! (pipelining), as libmultiprocess's client does for `makeThread`.
//!
//! A question is finished (`Finish`) when its response is taken, and canceled when its
//! pending call is dropped unanswered, once nobody holds an object promised in its answer
//! either; a capability received is released (`Release`) when its last handle is dropped. A
//! call holds what it names until it has left: the server never hears of an object, or of an
//! answer, that it was told to forget. The `Finish` of a short answer that gives no object
//! leaves with the next message: alone, it would wake the server for nothing.

use std::collections::HashMap;
use std::io;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use crate::rpc::busy_door::{self, TIME_FOR_A_PLACE};
use crate::rpc::protocol::{
    CapDescriptor, ExceptionInfo, MessageTarget, OutgoingPayload, PromisedAnswer, ReturnOutcome,
    RpcMessage, begin_call, decode_message, encode_bootstrap, encode_finish, encode_release,
    encode_return_exception, finish_payload, payload,
};
use crate::rpc::server::shut_down;
use crate::rpc::socket::{SocketReader, SocketWriter, is_other_end_closed, is_out_of_time};
use crate::schema::Method;
use crate::wire::builder::{StructListSlot, StructSlot};
use crate::wire::frame::{FrameError, OwnedMessage, read_message};
use crate::wire::reader::{MessageReader, PointerReader, StructReader};
use crate::wire::{DataField, PointerField, ReadLimits, StructSize, WireError, WireValue};

/// Why a call did not give results.
#[derive(Debug)]
pub enum ClientError {
    /// The server answered with an exception.
    Remote(ExceptionInfo),
    /// The connection is closed, or closed before the answer.
    Disconnected(String),
    /// A message could not be read or written.
    Wire(WireError),
    /// The socket failed.
    Socket(io::Error),
    /// The server's answer does not follow the protocol.
    Protocol(String),
    /// No answer came in time.
    TimedOut,
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Remote(exception) => {
                write!(formatter, "remote exception, {exception}")
            }
            ClientError::Disconnected(reason) => write!(formatter, "disconnected: {reason}"),
            ClientError::Wire(error) => write!(formatter, "message: {error}"),
            ClientError::Socket(error) => write!(formatter, "socket: {error}"),
            ClientError::Protocol(reason) => write!(formatter, "protocol: {reason}"),
            ClientError::TimedOut => formatter.write_str("no answer in time"),
        }
    }
}

impl std::error::Error for ClientError {}

impl From<WireError> for ClientError {
    fn from(error: WireError) -> ClientError {
        ClientError::Wire(error)
    }
}

/// What the reader hands to the caller of a question.
type Answered = Result<OwnedMessage, ClientError>;

#[derive(Default)]
struct ClientState {
    next_question_id: u32,
    waiting: HashMap<u32, Sender<Answered>>,
    /// Each import's references received, and its shared handle while alive.
    imports: HashMap<u32, (u32, Weak<ImportHandle>)>,
    next_export_id: u32,
    /// The `Finish` messages that wait for the next message, one after the other.
    waiting_finishes: Vec<u8>,
    closed_because: Option<String>,
}

/// A connection to a server.
pub struct ClientConnection {
    /// The socket, until [`ClientConnection::close`] gives it up.
    writer: Mutex<Option<SocketWriter>>,
    state: Mutex<ClientState>,
    /// The longest a call waits for its answer.
    patience: Mutex<Option<Duration>>,
}

impl std::fmt::Debug for ClientConnection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClientConnection")
            .finish_non_exhaustive()
    }
}

impl Drop for ClientConnection {
    fn drop(&mut self) {
        // The reader holds its own handle on the socket: shutting the socket down ends
        // it, and tells the server the client is gone.
        self.close();
    }
}

/// A reference to a capability the server exported: released when the last handle goes.
struct ImportHandle {
    connection: Weak<ClientConnection>,
    capability_id: u32,
}

impl Drop for ImportHandle {
    fn drop(&mut self) {
        let Some(connection) = self.connection.upgrade() else {
            return;
        };
        let count = {
            let mut state = connection.lock();
            match state.imports.get(&self.capability_id) {
                Some((count, handle)) if handle.strong_count() == 0 => {
                    let count = *count;
                    state.imports.remove(&self.capability_id);
                    count
                }
                Some(_) | None => return,
            }
        };
        // A connection closing drops every reference anyway.
        connection
            .send(encode_release(self.capability_id, count))
            .ok();
    }
}

/// A capability of the server, as the client addresses it.
#[derive(Clone)]
pub struct RemoteCapability {
    connection: Arc<ClientConnection>,
    reference: Reference,
}

#[derive(Clone)]
enum Reference {
    Imported(Arc<ImportHandle>),
    /// What the answer to `question` gives at `transform`.
    Promised {
        question: Arc<OpenQuestion>,
        transform: Vec<u16>,
    },
    /// What an answer would have given, asked for once the server was told to forget it.
    Forgotten,
}

/// What the server keeps for an answer once it was taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AnswerWeight {
    /// No object, and few bytes.
    Light,
    Heavy,
}

/// A question whose answer the server keeps: for the call, until its answer is taken, and for the objects promised in
/// that answer. With the last of them, the server is told that it may forget it.
struct OpenQuestion {
    connection: Arc<ClientConnection>,
    question_id: u32,
    /// Set once the answer was taken.
    taken_answer: OnceLock<AnswerWeight>,
}

impl Drop for OpenQuestion {
    fn drop(&mut self) {
        if let Some(weight) = self.taken_answer.get() {
            self.connection.finish(self.question_id, *weight);
            return;
        }
        self.connection.lock().waiting.remove(&self.question_id);
        // Canceled: the server releases whatever it returns. A closed connection needs no
        // `Finish`.
        self.connection
            .send(encode_finish(self.question_id, true))
            .ok();
    }
}

impl OpenQuestion {
    fn promise(&self, transform: &[u16]) -> PromisedAnswer {
        PromisedAnswer {
            question_id: self.question_id,
            transform: transform.to_vec(),
        }
    }
}

impl std::fmt::Debug for RemoteCapability {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.reference {
            Reference::Imported(handle) => {
                write!(
                    formatter,
                    "RemoteCapability(import {})",
                    handle.capability_id
                )
            }
            Reference::Promised {
                question,
                transform,
            } => {
                let promised = question.promise(transform);
                write!(formatter, "RemoteCapability(promised {promised:?})")
            }
            Reference::Forgotten => {
                formatter.write_str("RemoteCapability(promised in an answer already taken)")
            }
        }
    }
}

impl ClientConnection {
    /// Connects to the server listening on `path`, and waits for a place when others have taken them all.
    ///
    /// # Errors
    ///
    /// The socket's error. Where the system refuses a caller for want of a place, macOS for one, a server that is gone is
    /// told after two seconds.
    pub fn connect(path: &Path) -> Result<Arc<ClientConnection>, ClientError> {
        let stream = busy_door::connect(path, TIME_FOR_A_PLACE).map_err(ClientError::Socket)?;
        ClientConnection::over(stream)
    }

    /// [`ClientConnection::connect`], for a server that may be gone or freeze: neither this nor any call that follows waits
    /// longer than `patience`.
    ///
    /// # Errors
    ///
    /// The socket's error.
    pub fn connect_within(
        path: &Path,
        patience: Duration,
    ) -> Result<Arc<ClientConnection>, ClientError> {
        let stream = busy_door::connect(path, patience).map_err(ClientError::Socket)?;
        let connection = ClientConnection::over(stream)?;
        connection.set_patience(Some(patience));
        Ok(connection)
    }

    /// A client over the connected `stream`.
    ///
    /// # Errors
    ///
    /// The error of duplicating the socket or starting the reader.
    pub fn over(stream: UnixStream) -> Result<Arc<ClientConnection>, ClientError> {
        let reader = SocketReader::new(stream.try_clone().map_err(ClientError::Socket)?);
        let connection = Arc::new(ClientConnection {
            writer: Mutex::new(Some(SocketWriter::new(stream))),
            state: Mutex::new(ClientState::default()),
            patience: Mutex::new(None),
        });
        let for_reader = Arc::downgrade(&connection);
        std::thread::Builder::new()
            .name("ipc-client".to_owned())
            .spawn(move || read_answers(&for_reader, reader))
            .map_err(ClientError::Socket)?;
        Ok(connection)
    }

    /// The longest a call waits for its answer, from now on; `None`, the default, for ever. A server that is
    /// frozen says nothing and closes nothing: only this tells. Calls that wait for something on the server, for a
    /// block for example, wait that much more.
    ///
    /// A server that stops reading in the middle of a question has that time to go on. After it the connection is closed,
    /// for half a question cannot be taken back.
    pub fn set_patience(&self, patience: Option<Duration>) {
        *self.patience.lock().unwrap_or_else(PoisonError::into_inner) = patience;
    }

    fn patience(&self) -> Option<Duration> {
        *self.patience.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock(&self) -> MutexGuard<'_, ClientState> {
        // The tables are updated in whole steps.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn send(&self, frame: Result<Vec<u8>, WireError>) -> Result<(), ClientError> {
        let frame = frame?;
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(socket) = writer.as_mut() else {
            return Err(self.disconnected(CLOSED_ON_THIS_SIDE));
        };
        let finishes = std::mem::take(&mut self.lock().waiting_finishes);
        let Err(error) = socket.write_all_within(self.patience(), [&finishes, &frame]) else {
            return Ok(());
        };
        if is_other_end_closed(&error) {
            return Err(self.disconnected(CLOSED_BY_THE_SERVER));
        }
        // A part of the message may have left, and the rest never will: whatever came next would be read as that rest.
        let (reason, failure) = if is_out_of_time(&error) {
            (NOT_READ_IN_TIME.to_owned(), ClientError::TimedOut)
        } else {
            let reason = format!("a message could not be written: {error}");
            (reason, ClientError::Socket(error))
        };
        self.lock().closed_because.get_or_insert(reason);
        socket.shut_down();
        *writer = None;
        Err(failure)
    }

    /// Tells the server that the answer to `question_id` was taken: with the next message when the server keeps little for
    /// it until then, at once otherwise.
    fn finish(&self, question_id: u32, weight: AnswerWeight) {
        let finish = encode_finish(question_id, false);
        if weight == AnswerWeight::Light
            && let Ok(finish) = finish
        {
            self.lock().waiting_finishes.extend(finish);
        } else {
            // The answer is there: a server that left since has nothing to finish, and the next call will say it.
            self.send(encode_finish(question_id, false)).ok();
        }
    }

    /// The connection is over: for the reason that was seen first, or for `reason`. The write and the reader both see the
    /// end, one before the other, and it is told in the same words.
    fn disconnected(&self, reason: &str) -> ClientError {
        let first_reason = self.lock().closed_because.clone();
        ClientError::Disconnected(first_reason.unwrap_or_else(|| reason.to_owned()))
    }

    /// Closes the connection: every call waiting gets [`ClientError::Disconnected`]. The
    /// socket is shut down, then its descriptor released: on macOS, a shutdown alone was
    /// seen not to end the server's read of a socket pair whose client end stayed open,
    /// and the release ends it in every case.
    pub fn close(&self) {
        // Said before the socket is shut: the reader then sees the end, and would lay it on the server.
        self.lock()
            .closed_because
            .get_or_insert_with(|| CLOSED_ON_THIS_SIDE.to_owned());
        let socket = self
            .writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(socket) = socket {
            socket.shut_down();
        }
    }

    /// A new question id, and where its answer will be handed.
    fn open_question(&self) -> Result<(u32, Receiver<Answered>), ClientError> {
        let mut state = self.lock();
        if let Some(reason) = &state.closed_because {
            return Err(ClientError::Disconnected(reason.clone()));
        }
        let question_id = state.next_question_id;
        state.next_question_id = question_id.wrapping_add(1);
        let (sender, receiver) = mpsc::channel();
        state.waiting.insert(question_id, sender);
        Ok((question_id, receiver))
    }

    /// Asks for the server's bootstrap capability.
    ///
    /// # Errors
    ///
    /// [`ClientError`] when the question cannot be sent.
    pub fn bootstrap(self: &Arc<Self>) -> Result<PendingCall, ClientError> {
        self.ask(|question_id| {
            Ok(Question {
                frame: encode_bootstrap(question_id)?,
                named: Vec::new(),
            })
        })
    }

    /// Sends the question that `write_question` makes from its id. One that cannot be made or sent is forgotten:
    /// the server has never heard of it, and would take a word about it for a fault.
    fn ask(
        self: &Arc<Self>,
        write_question: impl FnOnce(u32) -> Result<Question, WireError>,
    ) -> Result<PendingCall, ClientError> {
        let (question_id, receiver) = self.open_question()?;
        let sent = match write_question(question_id) {
            Ok(Question { frame, named }) => {
                let sent = self.send(Ok(frame));
                drop(named);
                sent
            }
            Err(unwritten) => Err(ClientError::Wire(unwritten)),
        };
        if let Err(failure) = sent {
            self.lock().waiting.remove(&question_id);
            return Err(failure);
        }
        let question = Arc::new(OpenQuestion {
            connection: Arc::clone(self),
            question_id,
            taken_answer: OnceLock::new(),
        });
        let waiting = Some(WaitingCall { question, receiver });
        Ok(PendingCall {
            connection: Arc::clone(self),
            question_id,
            waiting,
        })
    }

    /// A capability id of this client, to name a client-side object in a parameter (a
    /// libmultiprocess client passes its own `ThreadMap` and `Thread`). The server never
    /// calls them; a call it makes is answered by an exception.
    #[must_use]
    pub(crate) fn new_export_id(&self) -> u32 {
        let mut state = self.lock();
        let capability_id = state.next_export_id;
        state.next_export_id = capability_id.wrapping_add(1);
        capability_id
    }

    /// The handle of import `id`, its count raised by one reference received.
    fn import(self: &Arc<Self>, capability_id: u32) -> Arc<ImportHandle> {
        let mut state = self.lock();
        let entry = state
            .imports
            .entry(capability_id)
            .or_insert((0, Weak::new()));
        entry.0 = entry.0.saturating_add(1);
        if let Some(handle) = entry.1.upgrade() {
            return handle;
        }
        let handle = Arc::new(ImportHandle {
            connection: Arc::downgrade(self),
            capability_id,
        });
        entry.1 = Arc::downgrade(&handle);
        handle
    }
}

/// A question ready to leave.
struct Question {
    frame: Vec<u8>,
    /// The objects that it names, held until it has left.
    named: Vec<RemoteCapability>,
}

/// Why a call has no answer once [`ClientConnection::close`] was called.
const CLOSED_ON_THIS_SIDE: &str = "the connection was closed on this side";
/// Why the calls that follow a question the server stopped reading have no answer.
const NOT_READ_IN_TIME: &str = "the server stopped reading in the middle of a question";
/// Why a call has no answer once the server left.
const CLOSED_BY_THE_SERVER: &str = "the server closed the connection";

/// The reader: hands each `Return` to its question, answers the server's own calls with
/// an exception, and tells every waiting question when the connection ends.
fn read_answers(connection: &Weak<ClientConnection>, mut reader: SocketReader) {
    let reason = loop {
        let message = match read_message(&mut reader, &ReadLimits::REFERENCE) {
            Ok(Some(message)) => message,
            Ok(None) => break CLOSED_BY_THE_SERVER.to_owned(),
            Err(FrameError::Stream(error)) => break format!("the stream: {error}"),
            Err(FrameError::Wire(error)) => break format!("an invalid message: {error}"),
        };
        let Some(connection) = connection.upgrade() else {
            return;
        };
        if let Err(reason) = connection.take_message(message) {
            break reason;
        }
    };
    let Some(connection) = connection.upgrade() else {
        return;
    };
    let (reason, waiting) = {
        let mut state = connection.lock();
        let first_reason = state.closed_because.get_or_insert(reason).clone();
        (first_reason, std::mem::take(&mut state.waiting))
    };
    // Nothing more is read here: a server left with an open socket would keep its threads and its objects for this
    // client. Shut before the writer is asked for, which a question that this server does not read may hold; and after
    // the reason is written, which that question then gives.
    shut_down(reader.socket()).ok();
    for (_, sender) in waiting {
        // A caller gone needs no answer.
        sender
            .send(Err(ClientError::Disconnected(reason.clone())))
            .ok();
    }
    connection.close();
}

impl ClientConnection {
    fn take_message(&self, message: OwnedMessage) -> Result<(), String> {
        match ClientConnection::incoming_of(&message)? {
            Incoming::Answer { question_id } => {
                let sender = self.lock().waiting.remove(&question_id);
                if let Some(sender) = sender {
                    // A caller that gave up needs no answer; its `Finish` was sent.
                    sender.send(Ok(message)).ok();
                }
                Ok(())
            }
            Incoming::ServerCall { question_id } => {
                let refusal =
                    ExceptionInfo::unimplemented(crate::rpc::server::METHOD_NOT_IMPLEMENTED);
                self.send(encode_return_exception(question_id, &refusal))
                    .map_err(|error| error.to_string())
            }
            Incoming::Abort { reason } => Err(format!("the server aborted: {reason}")),
            Incoming::Nothing => Ok(()),
        }
    }

    /// What a received message asks of the client.
    fn incoming_of(message: &OwnedMessage) -> Result<Incoming, String> {
        let reader = MessageReader::new(message, &ReadLimits::REFERENCE);
        let decoded =
            decode_message(&reader).map_err(|error| format!("an invalid message: {error}"))?;
        Ok(match decoded {
            RpcMessage::Return(returned) => Incoming::Answer {
                question_id: returned.answer_id,
            },
            RpcMessage::Call(call) => Incoming::ServerCall {
                question_id: call.question_id,
            },
            RpcMessage::Abort(exception) => Incoming::Abort {
                reason: exception.reason,
            },
            RpcMessage::Bootstrap { .. }
            | RpcMessage::Finish { .. }
            | RpcMessage::Release { .. }
            | RpcMessage::Resolve { .. }
            | RpcMessage::Disembargo { .. }
            | RpcMessage::Unimplemented
            | RpcMessage::Unsupported { .. } => Incoming::Nothing,
        })
    }
}

/// What a received message asks of the client.
enum Incoming {
    /// The answer to a question.
    Answer { question_id: u32 },
    /// A call of the server to an object of the client, which the client does not serve.
    ServerCall { question_id: u32 },
    /// The server aborts the connection.
    Abort { reason: String },
    /// Nothing to do.
    Nothing,
}

/// A call sent, its answer not yet taken. Dropped, it is given up, unless an object promised in its answer
/// ([`PendingCall::pipelined`]) is still held.
pub struct PendingCall {
    connection: Arc<ClientConnection>,
    question_id: u32,
    /// `None` once the answer was taken.
    waiting: Option<WaitingCall>,
}

/// A question, and where its answer comes.
struct WaitingCall {
    question: Arc<OpenQuestion>,
    receiver: Receiver<Answered>,
}

impl std::fmt::Debug for PendingCall {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "PendingCall({})", self.question_id)
    }
}

impl PendingCall {
    /// The capability at `transform` (pointer indices from the results struct) in the
    /// results to come, usable at once (pipelining). The server keeps the answer for as long as this is held: once the
    /// answer is there, take the object from it, and let this go. Asked for after the answer was taken, it is refused where
    /// it is used ([`WireError::CapabilityOfForgottenAnswer`]).
    #[must_use]
    pub fn pipelined(&self, transform: &[u16]) -> RemoteCapability {
        let reference = match &self.waiting {
            Some(waiting) => Reference::Promised {
                question: Arc::clone(&waiting.question),
                transform: transform.to_vec(),
            },
            None => Reference::Forgotten,
        };
        RemoteCapability {
            connection: Arc::clone(&self.connection),
            reference,
        }
    }

    /// Waits for the answer, as long as [`ClientConnection::set_patience`] allows: for ever by default.
    ///
    /// # Errors
    ///
    /// [`ClientError::Remote`] for an exception, [`ClientError::Disconnected`] when the
    /// connection ends first, [`ClientError::TimedOut`].
    pub fn wait(self) -> Result<Response, ClientError> {
        self.wait_after(Some(Duration::ZERO))
    }

    /// [`PendingCall::wait`], for a call that the server itself answers only after `server_wait`, or when it
    /// likes: the patience starts there.
    pub(crate) fn wait_after(
        mut self,
        server_wait: Option<Duration>,
    ) -> Result<Response, ClientError> {
        let patience = self.connection.patience();
        let longest = patience
            .zip(server_wait)
            .map(|(patience, server_wait)| patience.saturating_add(server_wait));
        self.receive(longest)?.ok_or(ClientError::TimedOut)
    }

    /// Waits for the answer at most `timeout`; the call is canceled when none comes.
    ///
    /// # Errors
    ///
    /// As [`PendingCall::wait`], and [`ClientError::TimedOut`].
    pub fn wait_for(mut self, timeout: Duration) -> Result<Response, ClientError> {
        self.receive(Some(timeout))?.ok_or(ClientError::TimedOut)
    }

    /// The answer if it comes within `timeout`; `None` leaves the call pending.
    ///
    /// # Errors
    ///
    /// As [`PendingCall::wait`].
    pub fn poll_for(&mut self, timeout: Duration) -> Result<Option<Response>, ClientError> {
        self.receive(Some(timeout))
    }

    fn receive(&mut self, timeout: Option<Duration>) -> Result<Option<Response>, ClientError> {
        let Some(waiting) = self.waiting.take() else {
            return Err(ClientError::Protocol(
                "the answer was already taken".to_owned(),
            ));
        };
        let stopped = || ClientError::Disconnected("the reader stopped".to_owned());
        let answered = match timeout {
            None => waiting.receiver.recv().map_err(|_reader_gone| stopped())?,
            Some(timeout) => match waiting.receiver.recv_timeout(timeout) {
                Ok(answered) => answered,
                Err(RecvTimeoutError::Timeout) => {
                    self.waiting = Some(waiting);
                    return Ok(None);
                }
                Err(RecvTimeoutError::Disconnected) => return Err(stopped()),
            },
        };
        let response = Response::from_return(&self.connection, answered?);
        let weight = response
            .as_ref()
            .map_or(AnswerWeight::Heavy, Response::weight);
        waiting.question.taken_answer.get_or_init(|| weight);
        response.map(Some)
    }
}

/// The parameters of a call being written.
pub struct ParamsBuilder {
    /// Where the call goes: the objects that it names must have come from there.
    connection: Arc<ClientConnection>,
    outgoing: OutgoingPayload,
    capabilities: Vec<CapDescriptor>,
    /// The objects of the server among them, held until the call has left: the server would forget one that nobody holds
    /// any more, then be asked about it.
    named: Vec<RemoteCapability>,
}

impl std::fmt::Debug for ParamsBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ParamsBuilder")
            .finish_non_exhaustive()
    }
}

impl ParamsBuilder {
    /// The parameters struct, of `size`. A second struct takes the place of the first.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the message grows too large.
    pub fn init_root(&mut self, size: StructSize) -> Result<StructSlot, WireError> {
        let payload_slot = self.outgoing.payload;
        self.outgoing
            .builder
            .init_struct(payload_slot, payload::CONTENT, size)
    }

    /// Writes `value` into `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn set<Value: WireValue>(
        &mut self,
        slot: StructSlot,
        field: DataField<Value>,
        value: Value,
    ) -> Result<(), WireError> {
        self.outgoing.builder.set(slot, field, value)
    }

    /// Writes `bytes` as the `Data` of `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn set_data(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        bytes: &[u8],
    ) -> Result<(), WireError> {
        self.outgoing.builder.set_data(slot, field, bytes)
    }

    /// Writes `text` as the `Text` of `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn set_text(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        text: &str,
    ) -> Result<(), WireError> {
        self.outgoing.builder.set_text(slot, field, text)
    }

    /// Writes `items` as the `List(Data)` of `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn set_data_list<Item: AsRef<[u8]>>(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        items: &[Item],
    ) -> Result<(), WireError> {
        self.outgoing.builder.set_data_list(slot, field, items)
    }

    /// Writes `texts` as the `List(Text)` of `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn set_text_list<Item: AsRef<str>>(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        texts: &[Item],
    ) -> Result<(), WireError> {
        self.outgoing.builder.set_text_list(slot, field, texts)
    }

    /// Writes `values` as a list of numbers of 64 bits in `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn set_eight_byte_list<Value: WireValue>(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        values: &[Value],
    ) -> Result<(), WireError> {
        self.outgoing
            .builder
            .set_eight_byte_list(slot, field, values)
    }

    /// A list of `element_count` structs of `size` in `field` of `slot`: fill each one through
    /// [`StructListSlot::element`].
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn init_struct_list(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        element_count: u32,
        size: StructSize,
    ) -> Result<StructListSlot, WireError> {
        self.outgoing
            .builder
            .init_struct_list(slot, field, element_count, size)
    }

    /// A struct of `size` in `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn init_struct(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        size: StructSize,
    ) -> Result<StructSlot, WireError> {
        self.outgoing.builder.init_struct(slot, field, size)
    }

    /// Names the capability `descriptor` in `field` of `slot`.
    pub(crate) fn set_capability(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        descriptor: CapDescriptor,
    ) -> Result<(), WireError> {
        let index = u32::try_from(self.capabilities.len())
            .map_err(|_too_many| WireError::MessageTooLargeToWrite)?;
        self.outgoing.builder.set_capability(slot, field, index)?;
        self.capabilities.push(descriptor);
        Ok(())
    }

    /// Names the server's capability `capability` in `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError::CapabilityOfAnotherConnection`] when the call goes on another connection than the one that gave
    /// the capability; [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn set_remote(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        capability: &RemoteCapability,
    ) -> Result<(), WireError> {
        // An object is a number on its connection: on another one, it would name another object.
        if !Arc::ptr_eq(&self.connection, &capability.connection) {
            return Err(WireError::CapabilityOfAnotherConnection);
        }
        self.set_capability(slot, field, capability.descriptor()?)?;
        self.named.push(capability.clone());
        Ok(())
    }
}

impl RemoteCapability {
    /// How a parameter names this capability back to its server.
    pub(crate) fn descriptor(&self) -> Result<CapDescriptor, WireError> {
        Ok(match &self.reference {
            Reference::Imported(handle) => CapDescriptor::ReceiverHosted(handle.capability_id),
            Reference::Promised {
                question,
                transform,
            } => CapDescriptor::ReceiverAnswer(question.promise(transform)),
            Reference::Forgotten => return Err(WireError::CapabilityOfForgottenAnswer),
        })
    }

    fn target(&self) -> Result<MessageTarget, WireError> {
        Ok(match &self.reference {
            Reference::Imported(handle) => MessageTarget::ImportedCapability(handle.capability_id),
            Reference::Promised {
                question,
                transform,
            } => MessageTarget::PromisedAnswer(question.promise(transform)),
            Reference::Forgotten => return Err(WireError::CapabilityOfForgottenAnswer),
        })
    }

    /// Sends a call of `method`, its parameters written by `write_params`, without
    /// waiting.
    ///
    /// # Errors
    ///
    /// [`ClientError`] when the call cannot be written or sent.
    pub fn send(
        &self,
        method: Method,
        write_params: impl FnOnce(&mut ParamsBuilder) -> Result<(), WireError>,
    ) -> Result<PendingCall, ClientError> {
        self.connection
            .ask(|question_id| self.question_of_call(question_id, method, write_params))
    }

    /// The question `question_id`, a call of `method`.
    fn question_of_call(
        &self,
        question_id: u32,
        method: Method,
        write_params: impl FnOnce(&mut ParamsBuilder) -> Result<(), WireError>,
    ) -> Result<Question, WireError> {
        let outgoing = begin_call(
            question_id,
            &self.target()?,
            method.interface,
            method.ordinal,
        )?;
        let mut params = ParamsBuilder {
            connection: Arc::clone(&self.connection),
            outgoing,
            capabilities: Vec::new(),
            named: Vec::new(),
        };
        write_params(&mut params)?;
        let ParamsBuilder {
            outgoing: filled_call,
            capabilities,
            named,
            ..
        } = params;
        let frame = finish_payload(filled_call, &capabilities)?;
        Ok(Question { frame, named })
    }

    /// Calls `method` and waits for its results.
    ///
    /// # Errors
    ///
    /// As [`RemoteCapability::send`] and [`PendingCall::wait`].
    pub fn call(
        &self,
        method: Method,
        write_params: impl FnOnce(&mut ParamsBuilder) -> Result<(), WireError>,
    ) -> Result<Response, ClientError> {
        self.send(method, write_params)?.wait()
    }
}

/// The results of a call, with the capabilities they hold.
pub struct Response {
    message: OwnedMessage,
    capabilities: Vec<Option<RemoteCapability>>,
}

impl std::fmt::Debug for Response {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Response")
            .field("capabilities", &self.capabilities.len())
            .finish_non_exhaustive()
    }
}

/// The longest answer that the server may be left to keep until the next message.
const LIGHT_ANSWER_WORDS: usize = 16 * 1024;

impl Response {
    /// What the server keeps for this answer.
    fn weight(&self) -> AnswerWeight {
        if self.capabilities.is_empty() && self.message.total_words() <= LIGHT_ANSWER_WORDS {
            AnswerWeight::Light
        } else {
            AnswerWeight::Heavy
        }
    }

    fn from_return(
        connection: &Arc<ClientConnection>,
        message: OwnedMessage,
    ) -> Result<Response, ClientError> {
        let descriptors = {
            let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
            let RpcMessage::Return(returned) = decode_message(&reader)? else {
                return Err(ClientError::Protocol(
                    "an answer that is not a Return".to_owned(),
                ));
            };
            match returned.outcome {
                ReturnOutcome::Results(results) => results.capabilities,
                ReturnOutcome::Exception(exception) => return Err(ClientError::Remote(exception)),
                ReturnOutcome::Canceled => {
                    return Err(ClientError::Protocol("the call was canceled".to_owned()));
                }
                ReturnOutcome::Other(member) => {
                    return Err(ClientError::Protocol(format!(
                        "a Return of member {member}"
                    )));
                }
            }
        };
        let mut capabilities = Vec::with_capacity(descriptors.len());
        for descriptor in descriptors {
            let capability = match descriptor {
                CapDescriptor::SenderHosted(capability_id)
                | CapDescriptor::SenderPromise(capability_id) => Some(RemoteCapability {
                    connection: Arc::clone(connection),
                    reference: Reference::Imported(connection.import(capability_id)),
                }),
                CapDescriptor::None
                | CapDescriptor::ReceiverHosted(_)
                | CapDescriptor::ReceiverAnswer(_)
                | CapDescriptor::ThirdPartyHosted
                | CapDescriptor::Unknown(_) => None,
            };
            capabilities.push(capability);
        }
        Ok(Response {
            message,
            capabilities,
        })
    }

    /// Reads the results struct with `read`.
    ///
    /// # Errors
    ///
    /// The error of `read`, or of decoding the message.
    pub fn read<Value>(
        &self,
        read: impl FnOnce(&StructReader<'_>) -> Result<Value, WireError>,
    ) -> Result<Value, ClientError> {
        let reader = MessageReader::new(&self.message, &ReadLimits::REFERENCE);
        let content = results_content(&reader)?;
        let results = content.struct_value()?;
        Ok(read(&results)?)
    }

    /// The capability of capability pointer `field` of the results struct; `None` for a
    /// null capability.
    ///
    /// # Errors
    ///
    /// [`ClientError`] when the pointer is not a capability.
    pub fn capability(&self, field: PointerField) -> Result<Option<RemoteCapability>, ClientError> {
        let index = self.read(|results| results.pointer(field).capability_index())?;
        Ok(self.capability_at(index))
    }

    /// The capability that is the results themselves (a bootstrap's answer).
    ///
    /// # Errors
    ///
    /// [`ClientError`] when the content is not a capability.
    pub fn content_capability(&self) -> Result<Option<RemoteCapability>, ClientError> {
        let reader = MessageReader::new(&self.message, &ReadLimits::REFERENCE);
        let index = results_content(&reader)?.capability_index()?;
        Ok(self.capability_at(index))
    }

    fn capability_at(&self, index: Option<u32>) -> Option<RemoteCapability> {
        let position = usize::try_from(index?).ok()?;
        self.capabilities.get(position).cloned().flatten()
    }
}

/// The content pointer of the results of the `Return` in `reader`.
fn results_content<'reader>(
    reader: &'reader MessageReader<'reader>,
) -> Result<PointerReader<'reader>, ClientError> {
    let RpcMessage::Return(returned) = decode_message(reader)? else {
        return Err(ClientError::Protocol(
            "an answer that is not a Return".to_owned(),
        ));
    };
    let ReturnOutcome::Results(results) = returned.outcome else {
        return Err(ClientError::Protocol("a Return without results".to_owned()));
    };
    Ok(results.content)
}

#[cfg(test)]
mod tests;
