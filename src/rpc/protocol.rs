// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The messages of Cap'n Proto's RPC protocol (`capnproto/capnproto@373e61ec
//! c++/src/capnp/rpc.capnp`, file `@0xb312981b2552a250`), as laid out by the schema
//! compiler: decoded from a received message, and written for sending.
//!
//! Union members are numbered in the order of their ordinals; the field places were worked out
//! by the compiler's layout rule, and are proved by exchanges with `capnp-rpc`
//! (`tests/capnp_reference.rs`).

use std::fmt;

use crate::schema::InterfaceId;
use crate::wire::builder::{MessageBuilder, StructSlot};
use crate::wire::reader::{MessageReader, PointerReader, StructListReader, StructReader};
use crate::wire::{DataField, PointerField, StructSize, WireError};

/// `struct Message`: a union of every message.
mod message {
    use super::{DataField, PointerField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(1, 1);
    pub(super) const WHICH: DataField<u16> = DataField::new(0, 0);
    pub(super) const BODY: PointerField = PointerField::new(0);
    pub(super) const UNIMPLEMENTED: u16 = 0;
    pub(super) const ABORT: u16 = 1;
    pub(super) const CALL: u16 = 2;
    pub(super) const RETURN: u16 = 3;
    pub(super) const FINISH: u16 = 4;
    pub(super) const RESOLVE: u16 = 5;
    pub(super) const RELEASE: u16 = 6;
    pub(super) const BOOTSTRAP: u16 = 8;
    pub(super) const DISEMBARGO: u16 = 13;
}

/// `struct Bootstrap`.
mod bootstrap {
    use super::{DataField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(1, 1);
    pub(super) const QUESTION_ID: DataField<u32> = DataField::new(0, 0);
}

/// `struct Call`.
mod call {
    use super::{DataField, PointerField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(3, 3);
    pub(super) const QUESTION_ID: DataField<u32> = DataField::new(0, 0);
    pub(super) const TARGET: PointerField = PointerField::new(0);
    pub(super) const INTERFACE_ID: DataField<u64> = DataField::new(1, 0);
    pub(super) const METHOD_ID: DataField<u16> = DataField::new(2, 0);
    pub(super) const PARAMS: PointerField = PointerField::new(1);
    pub(super) const SEND_RESULTS_TO: DataField<u16> = DataField::new(3, 0);
    pub(super) const SEND_RESULTS_TO_CALLER: u16 = 0;
}

/// `struct Return`.
mod return_message {
    use super::{DataField, PointerField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(2, 1);
    pub(super) const ANSWER_ID: DataField<u32> = DataField::new(0, 0);
    pub(super) const RELEASE_PARAM_CAPS: DataField<bool> = DataField::new(32, true);
    pub(super) const WHICH: DataField<u16> = DataField::new(3, 0);
    pub(super) const BODY: PointerField = PointerField::new(0);
    pub(super) const RESULTS: u16 = 0;
    pub(super) const EXCEPTION: u16 = 1;
    pub(super) const CANCELED: u16 = 2;
}

/// `struct Finish`.
mod finish {
    use super::{DataField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(1, 0);
    pub(super) const QUESTION_ID: DataField<u32> = DataField::new(0, 0);
    pub(super) const RELEASE_RESULT_CAPS: DataField<bool> = DataField::new(32, true);
    pub(super) const REQUIRE_EARLY_CANCELLATION_WORKAROUND: DataField<bool> =
        DataField::new(33, true);
}

/// `struct Resolve`.
mod resolve {
    use super::{DataField, PointerField};

    pub(super) const PROMISE_ID: DataField<u32> = DataField::new(0, 0);
    pub(super) const WHICH: DataField<u16> = DataField::new(2, 0);
    pub(super) const BODY: PointerField = PointerField::new(0);
    pub(super) const CAP: u16 = 0;
}

/// `struct Release`.
mod release {
    use super::{DataField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(1, 0);
    pub(super) const CAPABILITY_ID: DataField<u32> = DataField::new(0, 0);
    pub(super) const REFERENCE_COUNT: DataField<u32> = DataField::new(1, 0);
}

/// `struct Disembargo`.
mod disembargo {
    use super::{DataField, PointerField};

    pub(super) const TARGET: PointerField = PointerField::new(0);
    pub(super) const WHICH: DataField<u16> = DataField::new(2, 0);
    pub(super) const VALUE: DataField<u32> = DataField::new(0, 0);
    pub(super) const SENDER_LOOPBACK: u16 = 0;
    pub(super) const RECEIVER_LOOPBACK: u16 = 1;
}

/// `struct MessageTarget`.
mod message_target {
    use super::{DataField, PointerField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(1, 1);
    pub(super) const IMPORTED_CAP: DataField<u32> = DataField::new(0, 0);
    pub(super) const WHICH: DataField<u16> = DataField::new(2, 0);
    pub(super) const PROMISED_ANSWER: PointerField = PointerField::new(0);
    pub(super) const IS_IMPORTED_CAP: u16 = 0;
}

/// `struct Payload`.
pub mod payload {
    use super::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 2);
    /// `content @0 :AnyPointer`: the parameters or results struct.
    pub const CONTENT: PointerField = PointerField::new(0);
    /// `capTable @1 :List(CapDescriptor)`.
    pub const CAP_TABLE: PointerField = PointerField::new(1);
}

/// `struct CapDescriptor`.
mod cap_descriptor {
    use super::{DataField, PointerField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(1, 1);
    pub(super) const WHICH: DataField<u16> = DataField::new(0, 0);
    pub(super) const CAPABILITY_ID: DataField<u32> = DataField::new(1, 0);
    pub(super) const RECEIVER_ANSWER: PointerField = PointerField::new(0);
    pub(super) const NONE: u16 = 0;
    pub(super) const SENDER_HOSTED: u16 = 1;
    pub(super) const SENDER_PROMISE: u16 = 2;
    pub(super) const RECEIVER_HOSTED: u16 = 3;
    pub(super) const RECEIVER_ANSWER_WHICH: u16 = 4;
    pub(super) const THIRD_PARTY_HOSTED: u16 = 5;
}

/// `struct PromisedAnswer` and its `Op`.
mod promised_answer {
    use super::{DataField, PointerField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(1, 1);
    pub(super) const QUESTION_ID: DataField<u32> = DataField::new(0, 0);
    pub(super) const TRANSFORM: PointerField = PointerField::new(0);
    pub(super) const OP_SIZE: StructSize = StructSize::new(1, 0);
    pub(super) const OP_WHICH: DataField<u16> = DataField::new(0, 0);
    pub(super) const OP_GET_POINTER_FIELD: DataField<u16> = DataField::new(1, 0);
    pub(super) const OP_IS_GET_POINTER_FIELD: u16 = 1;
}

/// `struct Exception`.
mod exception {
    use super::{DataField, PointerField, StructSize};

    pub(super) const SIZE: StructSize = StructSize::new(1, 2);
    pub(super) const REASON: PointerField = PointerField::new(0);
    pub(super) const TYPE: DataField<u16> = DataField::new(2, 0);
}

/// `Exception.Type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExceptionKind {
    /// `failed`: the call failed; a C++ exception becomes this.
    Failed,
    /// `overloaded`: retry later.
    Overloaded,
    /// `disconnected`: the connection is gone.
    Disconnected,
    /// `unimplemented`: the method or message is not served ("Method not implemented.").
    Unimplemented,
}

impl ExceptionKind {
    fn code(self) -> u16 {
        match self {
            ExceptionKind::Failed => 0,
            ExceptionKind::Overloaded => 1,
            ExceptionKind::Disconnected => 2,
            ExceptionKind::Unimplemented => 3,
        }
    }

    fn from_code(code: u16) -> ExceptionKind {
        match code {
            1 => ExceptionKind::Overloaded,
            2 => ExceptionKind::Disconnected,
            3 => ExceptionKind::Unimplemented,
            _ => ExceptionKind::Failed,
        }
    }
}

impl fmt::Display for ExceptionKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            ExceptionKind::Failed => "failed",
            ExceptionKind::Overloaded => "overloaded",
            ExceptionKind::Disconnected => "disconnected",
            ExceptionKind::Unimplemented => "unimplemented",
        })
    }
}

/// An exception: its kind and its reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExceptionInfo {
    /// The kind.
    pub kind: ExceptionKind,
    /// The reason, as the remote side wrote it.
    pub reason: String,
}

impl fmt::Display for ExceptionInfo {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.kind, self.reason)
    }
}

impl std::error::Error for ExceptionInfo {}

/// A server that cannot read what it is given, or write its answer, fails the call: `?` in
/// [`Capability::call`](crate::rpc::server::Capability::call) says why to the client.
impl From<WireError> for ExceptionInfo {
    fn from(error: WireError) -> ExceptionInfo {
        ExceptionInfo::failed(error.to_string())
    }
}

impl ExceptionInfo {
    /// A `failed` exception with `reason`.
    #[must_use]
    pub fn failed(reason: impl Into<String>) -> ExceptionInfo {
        ExceptionInfo {
            kind: ExceptionKind::Failed,
            reason: reason.into(),
        }
    }

    /// An `unimplemented` exception with `reason`.
    #[must_use]
    pub fn unimplemented(reason: impl Into<String>) -> ExceptionInfo {
        ExceptionInfo {
            kind: ExceptionKind::Unimplemented,
            reason: reason.into(),
        }
    }
}

/// A promised answer: a question, then the pointer fields to follow in its results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromisedAnswer {
    /// The question whose results are meant.
    pub question_id: u32,
    /// The pointer indices to follow from the results struct (`noop` steps dropped).
    pub transform: Vec<u16>,
}

/// What a call is addressed to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageTarget {
    /// A capability the receiver exported, by its export id.
    ImportedCapability(u32),
    /// A capability inside the results of a question still open (pipelining).
    PromisedAnswer(PromisedAnswer),
}

/// An entry of a payload's capability table, as the sender describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CapDescriptor {
    /// A null capability.
    None,
    /// A capability the sender hosts, by its export id.
    SenderHosted(u32),
    /// A promise the sender will resolve, by its export id.
    SenderPromise(u32),
    /// A capability the receiver exported, by its export id.
    ReceiverHosted(u32),
    /// A capability in the results of one of the receiver's answers.
    ReceiverAnswer(PromisedAnswer),
    /// A capability of a third party (level 3): not served.
    ThirdPartyHosted,
    /// A member this implementation does not know.
    Unknown(u16),
}

/// A payload: the parameters or results, and their capability table.
#[derive(Debug, Clone)]
pub struct Payload<'reader> {
    /// The parameters or results struct (or, for a bootstrap, a capability pointer).
    pub content: PointerReader<'reader>,
    /// The capability table.
    pub capabilities: Vec<CapDescriptor>,
}

/// A `Call` message.
#[derive(Debug, Clone)]
pub struct CallMessage<'reader> {
    /// The caller's question id.
    pub question_id: u32,
    /// The capability called.
    pub target: MessageTarget,
    /// The interface of the method.
    pub interface: InterfaceId,
    /// The method's ordinal.
    pub method_id: u16,
    /// The parameters.
    pub params: Payload<'reader>,
    /// Whether the results go back to the caller (anything else is level 3).
    pub sends_results_to_caller: bool,
}

/// How a call ended, as a `Return` says.
#[derive(Debug, Clone)]
pub enum ReturnOutcome<'reader> {
    /// The results.
    Results(Payload<'reader>),
    /// An exception.
    Exception(ExceptionInfo),
    /// Canceled by the caller's early `Finish`.
    Canceled,
    /// A member not used here (results sent elsewhere, taken from another question…).
    Other(u16),
}

/// A `Return` message.
#[derive(Debug, Clone)]
pub struct ReturnMessage<'reader> {
    /// The question answered.
    pub answer_id: u32,
    /// Whether the callee released the capabilities of the parameters.
    pub releases_param_caps: bool,
    /// How the call ended.
    pub outcome: ReturnOutcome<'reader>,
}

/// What a `Resolve` resolves a promise to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    /// A capability.
    Capability(CapDescriptor),
    /// A failure.
    Exception(ExceptionInfo),
}

/// What a `Disembargo` carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisembargoContext {
    /// The sender's embargo, to reflect back.
    SenderLoopback(u32),
    /// The reflection of the receiver's own embargo.
    ReceiverLoopback(u32),
    /// A level 3 member.
    Other(u16),
}

/// A decoded RPC message.
#[derive(Debug, Clone)]
pub enum RpcMessage<'reader> {
    /// The peer did not understand one of ours.
    Unimplemented,
    /// The peer closes the connection on a fault.
    Abort(ExceptionInfo),
    /// The peer asks for the bootstrap capability.
    Bootstrap {
        /// Its question id.
        question_id: u32,
    },
    /// A method call.
    Call(CallMessage<'reader>),
    /// A call's end.
    Return(ReturnMessage<'reader>),
    /// The caller is done with a question.
    Finish {
        /// The question.
        question_id: u32,
        /// Whether the results' capabilities are released with it.
        releases_result_caps: bool,
    },
    /// A promise the peer exported resolves.
    Resolve {
        /// The promise's export id.
        promise_id: u32,
        /// What it resolves to.
        resolution: Resolution,
    },
    /// The peer drops references to one of our exports.
    Release {
        /// The export.
        capability_id: u32,
        /// The references dropped.
        reference_count: u32,
    },
    /// An embargo message.
    Disembargo {
        /// Where it goes.
        target: MessageTarget,
        /// What it carries.
        context: DisembargoContext,
    },
    /// A member this side does not serve (level 3 or 4, obsolete, unknown).
    Unsupported {
        /// Its discriminant.
        discriminant: u16,
    },
}

/// Decodes the RPC message of `reader`.
///
/// # Errors
///
/// [`WireError`] when the message is not well formed.
pub fn decode_message<'reader>(
    reader: &'reader MessageReader<'reader>,
) -> Result<RpcMessage<'reader>, WireError> {
    let root = reader.root_struct()?;
    let body = root.pointer(message::BODY);
    match root.get(message::WHICH) {
        message::UNIMPLEMENTED => Ok(RpcMessage::Unimplemented),
        message::ABORT => Ok(RpcMessage::Abort(decode_exception(&body.struct_value()?)?)),
        message::BOOTSTRAP => {
            let bootstrap = body.struct_value()?;
            Ok(RpcMessage::Bootstrap {
                question_id: bootstrap.get(bootstrap::QUESTION_ID),
            })
        }
        message::CALL => Ok(RpcMessage::Call(decode_call(&body.struct_value()?)?)),
        message::RETURN => Ok(RpcMessage::Return(decode_return(&body.struct_value()?)?)),
        message::FINISH => {
            let finish = body.struct_value()?;
            Ok(RpcMessage::Finish {
                question_id: finish.get(finish::QUESTION_ID),
                releases_result_caps: finish.get(finish::RELEASE_RESULT_CAPS),
            })
        }
        message::RESOLVE => decode_resolve(&body.struct_value()?),
        message::RELEASE => {
            let release = body.struct_value()?;
            Ok(RpcMessage::Release {
                capability_id: release.get(release::CAPABILITY_ID),
                reference_count: release.get(release::REFERENCE_COUNT),
            })
        }
        message::DISEMBARGO => decode_disembargo(&body.struct_value()?),
        discriminant => Ok(RpcMessage::Unsupported { discriminant }),
    }
}

fn decode_exception(exception: &StructReader<'_>) -> Result<ExceptionInfo, WireError> {
    let reason_bytes = exception
        .pointer(exception::REASON)
        .text_bytes()?
        .unwrap_or_default();
    Ok(ExceptionInfo {
        kind: ExceptionKind::from_code(exception.get(exception::TYPE)),
        reason: String::from_utf8_lossy(reason_bytes).into_owned(),
    })
}

fn decode_call<'reader>(call: &StructReader<'reader>) -> Result<CallMessage<'reader>, WireError> {
    let target = decode_target(&call.pointer(call::TARGET).struct_value()?)?;
    let params = decode_payload(&call.pointer(call::PARAMS).struct_value()?)?;
    Ok(CallMessage {
        question_id: call.get(call::QUESTION_ID),
        target,
        interface: InterfaceId(call.get(call::INTERFACE_ID)),
        method_id: call.get(call::METHOD_ID),
        params,
        sends_results_to_caller: call.get(call::SEND_RESULTS_TO) == call::SEND_RESULTS_TO_CALLER,
    })
}

fn decode_return<'reader>(
    returned: &StructReader<'reader>,
) -> Result<ReturnMessage<'reader>, WireError> {
    let body = returned.pointer(return_message::BODY);
    let outcome = match returned.get(return_message::WHICH) {
        return_message::RESULTS => ReturnOutcome::Results(decode_payload(&body.struct_value()?)?),
        return_message::EXCEPTION => {
            ReturnOutcome::Exception(decode_exception(&body.struct_value()?)?)
        }
        return_message::CANCELED => ReturnOutcome::Canceled,
        other => ReturnOutcome::Other(other),
    };
    Ok(ReturnMessage {
        answer_id: returned.get(return_message::ANSWER_ID),
        releases_param_caps: returned.get(return_message::RELEASE_PARAM_CAPS),
        outcome,
    })
}

fn decode_resolve<'reader>(
    resolve: &StructReader<'reader>,
) -> Result<RpcMessage<'reader>, WireError> {
    let body = resolve.pointer(resolve::BODY).struct_value()?;
    let resolution = if resolve.get(resolve::WHICH) == resolve::CAP {
        Resolution::Capability(decode_cap_descriptor(&body)?)
    } else {
        Resolution::Exception(decode_exception(&body)?)
    };
    Ok(RpcMessage::Resolve {
        promise_id: resolve.get(resolve::PROMISE_ID),
        resolution,
    })
}

fn decode_disembargo<'reader>(
    disembargo: &StructReader<'reader>,
) -> Result<RpcMessage<'reader>, WireError> {
    let target = decode_target(&disembargo.pointer(disembargo::TARGET).struct_value()?)?;
    let value = disembargo.get(disembargo::VALUE);
    let context = match disembargo.get(disembargo::WHICH) {
        disembargo::SENDER_LOOPBACK => DisembargoContext::SenderLoopback(value),
        disembargo::RECEIVER_LOOPBACK => DisembargoContext::ReceiverLoopback(value),
        other => DisembargoContext::Other(other),
    };
    Ok(RpcMessage::Disembargo { target, context })
}

fn decode_target(target: &StructReader<'_>) -> Result<MessageTarget, WireError> {
    if target.get(message_target::WHICH) == message_target::IS_IMPORTED_CAP {
        return Ok(MessageTarget::ImportedCapability(
            target.get(message_target::IMPORTED_CAP),
        ));
    }
    let promised = target
        .pointer(message_target::PROMISED_ANSWER)
        .struct_value()?;
    Ok(MessageTarget::PromisedAnswer(decode_promised_answer(
        &promised,
    )?))
}

/// The structs of a list whose every element is kept in memory once decoded; none for a null
/// pointer.
///
/// A struct of no section takes no byte of the message: a few words could announce millions of
/// them. No writer of this protocol has any to send, so such a list is refused.
fn structs_that_take_bytes<'reader>(
    pointer: &PointerReader<'reader>,
) -> Result<impl Iterator<Item = StructReader<'reader>>, WireError> {
    let list = pointer.struct_list()?;
    if let Some(structs) = &list
        && !structs.is_empty()
        && structs.element_size().total_words() == 0
    {
        return Err(WireError::InvalidCompositeList);
    }
    Ok(list.into_iter().flat_map(StructListReader::iter))
}

fn decode_promised_answer(promised: &StructReader<'_>) -> Result<PromisedAnswer, WireError> {
    let mut transform = Vec::new();
    for operation in structs_that_take_bytes(&promised.pointer(promised_answer::TRANSFORM))? {
        if operation.get(promised_answer::OP_WHICH) == promised_answer::OP_IS_GET_POINTER_FIELD {
            transform.push(operation.get(promised_answer::OP_GET_POINTER_FIELD));
        }
    }
    Ok(PromisedAnswer {
        question_id: promised.get(promised_answer::QUESTION_ID),
        transform,
    })
}

fn decode_payload<'reader>(payload: &StructReader<'reader>) -> Result<Payload<'reader>, WireError> {
    let mut capabilities = Vec::new();
    for descriptor in structs_that_take_bytes(&payload.pointer(payload::CAP_TABLE))? {
        capabilities.push(decode_cap_descriptor(&descriptor)?);
    }
    Ok(Payload {
        content: payload.pointer(payload::CONTENT),
        capabilities,
    })
}

fn decode_cap_descriptor(descriptor: &StructReader<'_>) -> Result<CapDescriptor, WireError> {
    let capability_id = descriptor.get(cap_descriptor::CAPABILITY_ID);
    Ok(match descriptor.get(cap_descriptor::WHICH) {
        cap_descriptor::NONE => CapDescriptor::None,
        cap_descriptor::SENDER_HOSTED => CapDescriptor::SenderHosted(capability_id),
        cap_descriptor::SENDER_PROMISE => CapDescriptor::SenderPromise(capability_id),
        cap_descriptor::RECEIVER_HOSTED => CapDescriptor::ReceiverHosted(capability_id),
        cap_descriptor::RECEIVER_ANSWER_WHICH => {
            let promised = descriptor
                .pointer(cap_descriptor::RECEIVER_ANSWER)
                .struct_value()?;
            CapDescriptor::ReceiverAnswer(decode_promised_answer(&promised)?)
        }
        cap_descriptor::THIRD_PARTY_HOSTED => CapDescriptor::ThirdPartyHosted,
        other => CapDescriptor::Unknown(other),
    })
}

/// A message being written whose payload is still to fill: the builder and the
/// payload's slot.
#[derive(Debug)]
pub struct OutgoingPayload {
    /// The message.
    pub builder: MessageBuilder,
    /// The payload: put the content in [`payload::CONTENT`].
    pub payload: StructSlot,
}

impl OutgoingPayload {
    /// Whether [`finish_payload`] will have the room to write its table of `capability_count` capabilities.
    ///
    /// # Errors
    ///
    /// [`WireError::MessageTooLargeToWrite`].
    pub(crate) fn check_room_for_table(&self, capability_count: usize) -> Result<(), WireError> {
        self.builder
            .check_room_for_list(capability_count, cap_descriptor::SIZE)
    }
}

/// The root `Message` of a new message, with member `which` and its body of `size`.
fn begin_message(which: u16, size: StructSize) -> Result<(MessageBuilder, StructSlot), WireError> {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(message::SIZE)?;
    builder.set(root, message::WHICH, which)?;
    let body = builder.init_struct(root, message::BODY, size)?;
    Ok((builder, body))
}

fn write_target(
    builder: &mut MessageBuilder,
    call: StructSlot,
    target: &MessageTarget,
) -> Result<(), WireError> {
    let slot = builder.init_struct(call, call::TARGET, message_target::SIZE)?;
    match target {
        MessageTarget::ImportedCapability(capability_id) => {
            builder.set(slot, message_target::WHICH, message_target::IS_IMPORTED_CAP)?;
            builder.set(slot, message_target::IMPORTED_CAP, *capability_id)
        }
        MessageTarget::PromisedAnswer(promised) => {
            builder.set(slot, message_target::WHICH, 1)?;
            let promised_slot = builder.init_struct(
                slot,
                message_target::PROMISED_ANSWER,
                promised_answer::SIZE,
            )?;
            write_promised_answer(builder, promised_slot, promised)
        }
    }
}

fn write_promised_answer(
    builder: &mut MessageBuilder,
    slot: StructSlot,
    promised: &PromisedAnswer,
) -> Result<(), WireError> {
    builder.set(slot, promised_answer::QUESTION_ID, promised.question_id)?;
    let count = u32::try_from(promised.transform.len())
        .map_err(|_too_long| WireError::MessageTooLargeToWrite)?;
    let operations = builder.init_struct_list(
        slot,
        promised_answer::TRANSFORM,
        count,
        promised_answer::OP_SIZE,
    )?;
    for (index, pointer_index) in (0_u32..).zip(&promised.transform) {
        let operation = operations
            .element(index)
            .ok_or(WireError::InvalidCompositeList)?;
        builder.set(
            operation,
            promised_answer::OP_WHICH,
            promised_answer::OP_IS_GET_POINTER_FIELD,
        )?;
        builder.set(
            operation,
            promised_answer::OP_GET_POINTER_FIELD,
            *pointer_index,
        )?;
    }
    Ok(())
}

/// A `Bootstrap` message.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn encode_bootstrap(question_id: u32) -> Result<Vec<u8>, WireError> {
    let (mut builder, body) = begin_message(message::BOOTSTRAP, bootstrap::SIZE)?;
    builder.set(body, bootstrap::QUESTION_ID, question_id)?;
    builder.into_frame()
}

/// A `Call` message of `method_id` of `interface` on `target`, its payload to fill.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn begin_call(
    question_id: u32,
    target: &MessageTarget,
    interface: InterfaceId,
    method_id: u16,
) -> Result<OutgoingPayload, WireError> {
    let (mut builder, body) = begin_message(message::CALL, call::SIZE)?;
    builder.set(body, call::QUESTION_ID, question_id)?;
    write_target(&mut builder, body, target)?;
    builder.set(body, call::INTERFACE_ID, interface.0)?;
    builder.set(body, call::METHOD_ID, method_id)?;
    let payload = builder.init_struct(body, call::PARAMS, payload::SIZE)?;
    Ok(OutgoingPayload { builder, payload })
}

/// A `Return` with results for `answer_id`, its payload to fill. `releaseParamCaps` keeps
/// its default, true: the parameters' capabilities are released by this return.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn begin_return_results(answer_id: u32) -> Result<OutgoingPayload, WireError> {
    let (mut builder, body) = begin_message(message::RETURN, return_message::SIZE)?;
    builder.set(body, return_message::ANSWER_ID, answer_id)?;
    builder.set(body, return_message::WHICH, return_message::RESULTS)?;
    let payload = builder.init_struct(body, return_message::BODY, payload::SIZE)?;
    Ok(OutgoingPayload { builder, payload })
}

/// The finished message of `outgoing`, with its capability table `capabilities`.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn finish_payload(
    outgoing: OutgoingPayload,
    capabilities: &[CapDescriptor],
) -> Result<Vec<u8>, WireError> {
    let OutgoingPayload {
        mut builder,
        payload,
    } = outgoing;
    let count =
        u32::try_from(capabilities.len()).map_err(|_too_long| WireError::MessageTooLargeToWrite)?;
    let table =
        builder.init_struct_list(payload, payload::CAP_TABLE, count, cap_descriptor::SIZE)?;
    for (index, descriptor) in (0_u32..).zip(capabilities) {
        let slot = table
            .element(index)
            .ok_or(WireError::InvalidCompositeList)?;
        write_cap_descriptor(&mut builder, slot, descriptor)?;
    }
    builder.into_frame()
}

fn write_cap_descriptor(
    builder: &mut MessageBuilder,
    slot: StructSlot,
    descriptor: &CapDescriptor,
) -> Result<(), WireError> {
    let (which, capability_id) = match descriptor {
        CapDescriptor::None | CapDescriptor::ThirdPartyHosted | CapDescriptor::Unknown(_) => {
            (cap_descriptor::NONE, 0)
        }
        CapDescriptor::SenderHosted(capability_id) => {
            (cap_descriptor::SENDER_HOSTED, *capability_id)
        }
        CapDescriptor::SenderPromise(capability_id) => {
            (cap_descriptor::SENDER_PROMISE, *capability_id)
        }
        CapDescriptor::ReceiverHosted(capability_id) => {
            (cap_descriptor::RECEIVER_HOSTED, *capability_id)
        }
        CapDescriptor::ReceiverAnswer(promised) => {
            builder.set(
                slot,
                cap_descriptor::WHICH,
                cap_descriptor::RECEIVER_ANSWER_WHICH,
            )?;
            let promised_slot = builder.init_struct(
                slot,
                cap_descriptor::RECEIVER_ANSWER,
                promised_answer::SIZE,
            )?;
            return write_promised_answer(builder, promised_slot, promised);
        }
    };
    builder.set(slot, cap_descriptor::WHICH, which)?;
    builder.set(slot, cap_descriptor::CAPABILITY_ID, capability_id)
}

fn write_exception(
    builder: &mut MessageBuilder,
    slot: StructSlot,
    exception: &ExceptionInfo,
) -> Result<(), WireError> {
    builder.set_text(slot, exception::REASON, &exception.reason)?;
    builder.set(slot, exception::TYPE, exception.kind.code())
}

/// A `Return` with an exception for `answer_id`.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn encode_return_exception(
    answer_id: u32,
    exception: &ExceptionInfo,
) -> Result<Vec<u8>, WireError> {
    let (mut builder, body) = begin_message(message::RETURN, return_message::SIZE)?;
    builder.set(body, return_message::ANSWER_ID, answer_id)?;
    builder.set(body, return_message::WHICH, return_message::EXCEPTION)?;
    let slot = builder.init_struct(body, return_message::BODY, exception::SIZE)?;
    write_exception(&mut builder, slot, exception)?;
    builder.into_frame()
}

/// A `Return` saying the call `answer_id` was canceled by the caller's early `Finish`.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn encode_return_canceled(answer_id: u32) -> Result<Vec<u8>, WireError> {
    let (mut builder, body) = begin_message(message::RETURN, return_message::SIZE)?;
    builder.set(body, return_message::ANSWER_ID, answer_id)?;
    builder.set(body, return_message::WHICH, return_message::CANCELED)?;
    builder.into_frame()
}

/// A `Finish` for `question_id`. Like Cap'n Proto 1.0 and later, the early-cancellation
/// workaround is not asked for.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn encode_finish(question_id: u32, releases_result_caps: bool) -> Result<Vec<u8>, WireError> {
    let (mut builder, body) = begin_message(message::FINISH, finish::SIZE)?;
    builder.set(body, finish::QUESTION_ID, question_id)?;
    builder.set(body, finish::RELEASE_RESULT_CAPS, releases_result_caps)?;
    builder.set(body, finish::REQUIRE_EARLY_CANCELLATION_WORKAROUND, false)?;
    builder.into_frame()
}

/// A `Release` of `reference_count` references to the peer's export `id`.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn encode_release(capability_id: u32, reference_count: u32) -> Result<Vec<u8>, WireError> {
    let (mut builder, body) = begin_message(message::RELEASE, release::SIZE)?;
    builder.set(body, release::CAPABILITY_ID, capability_id)?;
    builder.set(body, release::REFERENCE_COUNT, reference_count)?;
    builder.into_frame()
}

/// An `Abort` with `exception`, sent before closing the connection on a fault.
///
/// # Errors
///
/// [`WireError`] when the message cannot be written.
pub fn encode_abort(exception: &ExceptionInfo) -> Result<Vec<u8>, WireError> {
    let (mut builder, body) = begin_message(message::ABORT, exception::SIZE)?;
    write_exception(&mut builder, body, exception)?;
    builder.into_frame()
}

/// An `Unimplemented` message echoing the message `original` back, as the protocol asks
/// of a side that does not serve a message it received.
///
/// # Errors
///
/// [`WireError`] when the original cannot be read or the echo written.
pub fn encode_unimplemented(original: &MessageReader<'_>) -> Result<Vec<u8>, WireError> {
    let mut builder = MessageBuilder::new();
    let root = builder.init_root(message::SIZE)?;
    builder.set(root, message::WHICH, message::UNIMPLEMENTED)?;
    builder.copy_pointer(root, message::BODY, &original.root()?)?;
    builder.into_frame()
}

#[cfg(test)]
mod tests;
