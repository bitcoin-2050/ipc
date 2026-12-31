// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Every message written, then read back; and those that only the other side writes, made by hand.

use super::*;
use crate::wire::ReadLimits;
use crate::wire::frame::{OwnedMessage, decode_message as decode_frame};

/// More than 16 bits hold: a number read on half of its width would show.
const CAPABILITY: u32 = 70_000;

fn message_of(frame: &[u8]) -> OwnedMessage {
    decode_frame(frame, &ReadLimits::REFERENCE).unwrap().0
}

/// What `take` sees of the message in `frame`.
fn read_back<Seen>(frame: &[u8], take: impl FnOnce(RpcMessage<'_>) -> Seen) -> Seen {
    let message = message_of(frame);
    let reader = MessageReader::new(&message, &ReadLimits::REFERENCE);
    take(decode_message(&reader).unwrap())
}

fn exception(kind: ExceptionKind) -> ExceptionInfo {
    ExceptionInfo {
        kind,
        reason: "not now".to_owned(),
    }
}

/// The names of the schema: another number would tell a client to retry what never can succeed.
#[test]
fn inverse_every_kind_of_exception_reads_back() {
    for kind in [
        ExceptionKind::Failed,
        ExceptionKind::Overloaded,
        ExceptionKind::Disconnected,
        ExceptionKind::Unimplemented,
    ] {
        let frame = encode_return_exception(5, &exception(kind)).unwrap();
        read_back(&frame, |message| {
            let RpcMessage::Return(returned) = message else {
                panic!("{message:?}");
            };
            assert_eq!(returned.answer_id, 5);
            let ReturnOutcome::Exception(read) = returned.outcome else {
                panic!("{:?}", returned.outcome);
            };
            assert_eq!(read, exception(kind));
        });
    }
}

#[test]
fn neutral_a_kind_of_exception_not_known_is_a_failure() {
    assert_eq!(ExceptionKind::from_code(4), ExceptionKind::Failed);
}

#[test]
fn inverse_the_messages_of_a_question_read_back() {
    read_back(&encode_bootstrap(7).unwrap(), |message| {
        assert!(matches!(message, RpcMessage::Bootstrap { question_id: 7 }));
    });
    for releases in [true, false] {
        read_back(&encode_finish(8, releases).unwrap(), |message| {
            let RpcMessage::Finish {
                question_id,
                releases_result_caps,
            } = message
            else {
                panic!("{message:?}");
            };
            assert_eq!((question_id, releases_result_caps), (8, releases));
        });
    }
    read_back(&encode_return_canceled(9).unwrap(), |message| {
        let RpcMessage::Return(returned) = message else {
            panic!("{message:?}");
        };
        assert_eq!(returned.answer_id, 9);
        assert!(matches!(returned.outcome, ReturnOutcome::Canceled));
    });
    read_back(&encode_release(CAPABILITY, 3).unwrap(), |message| {
        let RpcMessage::Release {
            capability_id,
            reference_count,
        } = message
        else {
            panic!("{message:?}");
        };
        assert_eq!((capability_id, reference_count), (CAPABILITY, 3));
    });
}

/// The two ways to name the object of a call: one the other side gave, or one in an answer to come.
#[test]
fn inverse_the_target_of_a_call_reads_back() {
    let promised = PromisedAnswer {
        question_id: 6,
        transform: vec![0, 3],
    };
    for target in [
        MessageTarget::ImportedCapability(CAPABILITY),
        MessageTarget::PromisedAnswer(promised),
    ] {
        let outgoing = begin_call(1, &target, InterfaceId(u64::MAX), 2).unwrap();
        let frame = finish_payload(outgoing, &[]).unwrap();
        read_back(&frame, |message| {
            let RpcMessage::Call(call) = message else {
                panic!("{message:?}");
            };
            assert_eq!(call.target, target);
            assert_eq!((call.question_id, call.method_id), (1, 2));
            assert_eq!(call.interface, InterfaceId(u64::MAX));
            assert!(call.sends_results_to_caller);
        });
    }
}

/// A `Resolve` of promise 4, which only the other side sends.
fn resolve_to(which: u16, write: impl FnOnce(&mut MessageBuilder, StructSlot)) -> Vec<u8> {
    let (mut builder, body) = begin_message(message::RESOLVE, StructSize::new(1, 1)).unwrap();
    builder.set(body, resolve::PROMISE_ID, 4).unwrap();
    builder.set(body, resolve::WHICH, which).unwrap();
    write(&mut builder, body);
    builder.into_frame().unwrap()
}

#[test]
fn passing_a_promise_resolves_to_a_capability_or_to_a_failure() {
    let to_a_capability = resolve_to(resolve::CAP, |builder, body| {
        let descriptor = builder
            .init_struct(body, resolve::BODY, cap_descriptor::SIZE)
            .unwrap();
        builder
            .set(
                descriptor,
                cap_descriptor::WHICH,
                cap_descriptor::SENDER_HOSTED,
            )
            .unwrap();
        builder
            .set(descriptor, cap_descriptor::CAPABILITY_ID, CAPABILITY)
            .unwrap();
    });
    let to_a_failure = resolve_to(resolve::CAP + 1, |builder, body| {
        let slot = builder
            .init_struct(body, resolve::BODY, exception::SIZE)
            .unwrap();
        write_exception(builder, slot, &exception(ExceptionKind::Overloaded)).unwrap();
    });
    let capability = Resolution::Capability(CapDescriptor::SenderHosted(CAPABILITY));
    let failure = Resolution::Exception(exception(ExceptionKind::Overloaded));

    for (frame, expected) in [(to_a_capability, capability), (to_a_failure, failure)] {
        read_back(&frame, |message| {
            let RpcMessage::Resolve {
                promise_id,
                resolution,
            } = message
            else {
                panic!("{message:?}");
            };
            assert_eq!((promise_id, resolution), (4, expected));
        });
    }
}

/// The message not understood goes back whole, for its sender to know which it was.
#[test]
fn derived_a_message_not_served_is_sent_back_whole() {
    let original = message_of(&encode_release(CAPABILITY, 3).unwrap());
    let original_reader = MessageReader::new(&original, &ReadLimits::REFERENCE);

    let answer = message_of(&encode_unimplemented(&original_reader).unwrap());

    let reader = MessageReader::new(&answer, &ReadLimits::REFERENCE);
    let decoded = decode_message(&reader).unwrap();
    assert!(matches!(decoded, RpcMessage::Unimplemented));
    let echoed = reader.root_struct().unwrap().pointer(message::BODY);
    let echoed = echoed.struct_value().unwrap();
    assert_eq!(echoed.get(message::WHICH), message::RELEASE);
    let release = echoed.pointer(message::BODY).struct_value().unwrap();
    assert_eq!(release.get(release::CAPABILITY_ID), CAPABILITY);
    assert_eq!(release.get(release::REFERENCE_COUNT), 3);
}

/// A member of the union that no version here serves is named, not refused as malformed.
#[test]
fn breaking_a_message_of_another_level_is_unsupported() {
    let (builder, _body) = begin_message(11, StructSize::new(1, 1)).unwrap();

    read_back(&builder.into_frame().unwrap(), |message| {
        assert!(matches!(
            message,
            RpcMessage::Unsupported { discriminant: 11 }
        ));
    });
}

/// Asserts that each number starts at the bit that the schema gives it.
fn assert_first_bits<const COUNT: usize>(places: [(&str, u64, u64); COUNT]) {
    for (name, ours, compiled) in places {
        assert_eq!(ours, compiled, "{name}");
    }
}

/// Asserts that each pointer has the place that the schema gives it.
fn assert_places<const COUNT: usize>(places: [(&str, PointerField, u16); COUNT]) {
    for (name, ours, compiled) in places {
        assert_eq!(ours.index(), compiled, "{name}");
    }
}

/// The numbers of this test and of the three that follow are those of the compiler of Cap'n Proto 1.6.1 on its own
/// `rpc.capnp`: what is written here is read back by the same constants, right or wrong.
#[test]
fn derived_what_a_question_says_is_where_its_schema_puts_it() {
    assert_first_bits([
        ("Message", message::WHICH.bit_offset(), 0),
        (
            "Bootstrap.questionId",
            bootstrap::QUESTION_ID.bit_offset(),
            0,
        ),
        ("Call.questionId", call::QUESTION_ID.bit_offset(), 0),
        ("Call.interfaceId", call::INTERFACE_ID.bit_offset(), 64),
        ("Call.methodId", call::METHOD_ID.bit_offset(), 32),
        ("Call.sendResultsTo", call::SEND_RESULTS_TO.bit_offset(), 48),
        ("Finish.questionId", finish::QUESTION_ID.bit_offset(), 0),
        (
            "Finish.releaseResultCaps",
            finish::RELEASE_RESULT_CAPS.bit_offset(),
            32,
        ),
    ]);
    let workaround = finish::REQUIRE_EARLY_CANCELLATION_WORKAROUND;
    assert_eq!(workaround.bit_offset(), 33);
    assert_places([
        ("Message", message::BODY, 0),
        ("Call.target", call::TARGET, 0),
        ("Call.params", call::PARAMS, 1),
    ]);
    assert!(finish::RELEASE_RESULT_CAPS.default_value());
    assert!(workaround.default_value());
}

#[test]
fn derived_what_an_answer_says_is_where_its_schema_puts_it() {
    let releases_params = return_message::RELEASE_PARAM_CAPS;
    assert_first_bits([
        ("Return.answerId", return_message::ANSWER_ID.bit_offset(), 0),
        ("Return.releaseParamCaps", releases_params.bit_offset(), 32),
        ("Return", return_message::WHICH.bit_offset(), 48),
        ("Resolve.promiseId", resolve::PROMISE_ID.bit_offset(), 0),
        ("Resolve", resolve::WHICH.bit_offset(), 32),
        ("Exception.type", exception::TYPE.bit_offset(), 32),
    ]);
    assert_places([
        ("Return", return_message::BODY, 0),
        ("Resolve", resolve::BODY, 0),
        ("Exception.reason", exception::REASON, 0),
    ]);
    assert!(releases_params.default_value());
}

#[test]
fn derived_what_names_an_object_is_where_its_schema_puts_it() {
    assert_first_bits([
        ("Release.id", release::CAPABILITY_ID.bit_offset(), 0),
        (
            "Release.referenceCount",
            release::REFERENCE_COUNT.bit_offset(),
            32,
        ),
        ("Disembargo.context", disembargo::WHICH.bit_offset(), 32),
        (
            "Disembargo.senderLoopback",
            disembargo::VALUE.bit_offset(),
            0,
        ),
        (
            "MessageTarget.importedCap",
            message_target::IMPORTED_CAP.bit_offset(),
            0,
        ),
        ("MessageTarget", message_target::WHICH.bit_offset(), 32),
        ("CapDescriptor", cap_descriptor::WHICH.bit_offset(), 0),
        (
            "senderHosted",
            cap_descriptor::CAPABILITY_ID.bit_offset(),
            32,
        ),
        (
            "PromisedAnswer.questionId",
            promised_answer::QUESTION_ID.bit_offset(),
            0,
        ),
        (
            "PromisedAnswer.Op",
            promised_answer::OP_WHICH.bit_offset(),
            0,
        ),
        (
            "getPointerField",
            promised_answer::OP_GET_POINTER_FIELD.bit_offset(),
            16,
        ),
    ]);
    assert_places([
        ("Disembargo.target", disembargo::TARGET, 0),
        (
            "MessageTarget.promisedAnswer",
            message_target::PROMISED_ANSWER,
            0,
        ),
        ("Payload.content", payload::CONTENT, 0),
        ("Payload.capTable", payload::CAP_TABLE, 1),
        (
            "CapDescriptor.receiverAnswer",
            cap_descriptor::RECEIVER_ANSWER,
            0,
        ),
        ("PromisedAnswer.transform", promised_answer::TRANSFORM, 0),
    ]);
}

#[test]
fn derived_each_struct_of_the_protocol_has_the_size_of_its_schema() {
    for (name, ours, (data_words, pointer_count)) in [
        ("Message", message::SIZE, (1, 1)),
        ("Bootstrap", bootstrap::SIZE, (1, 1)),
        ("Call", call::SIZE, (3, 3)),
        ("Return", return_message::SIZE, (2, 1)),
        ("Finish", finish::SIZE, (1, 0)),
        ("Release", release::SIZE, (1, 0)),
        ("MessageTarget", message_target::SIZE, (1, 1)),
        ("Payload", payload::SIZE, (0, 2)),
        ("CapDescriptor", cap_descriptor::SIZE, (1, 1)),
        ("PromisedAnswer", promised_answer::SIZE, (1, 1)),
        ("PromisedAnswer.Op", promised_answer::OP_SIZE, (1, 0)),
        ("Exception", exception::SIZE, (1, 2)),
    ] {
        assert_eq!(ours, StructSize::new(data_words, pointer_count), "{name}");
    }
}

#[test]
fn derived_each_choice_of_the_protocol_has_the_number_of_its_schema() {
    for (name, ours, compiled) in [
        ("unimplemented", message::UNIMPLEMENTED, 0),
        ("abort", message::ABORT, 1),
        ("call", message::CALL, 2),
        ("return", message::RETURN, 3),
        ("finish", message::FINISH, 4),
        ("resolve", message::RESOLVE, 5),
        ("release", message::RELEASE, 6),
        ("bootstrap", message::BOOTSTRAP, 8),
        ("disembargo", message::DISEMBARGO, 13),
        ("caller", call::SEND_RESULTS_TO_CALLER, 0),
        ("results", return_message::RESULTS, 0),
        ("exception", return_message::EXCEPTION, 1),
        ("canceled", return_message::CANCELED, 2),
        ("cap", resolve::CAP, 0),
        ("senderLoopback", disembargo::SENDER_LOOPBACK, 0),
        ("receiverLoopback", disembargo::RECEIVER_LOOPBACK, 1),
        ("importedCap", message_target::IS_IMPORTED_CAP, 0),
        ("none", cap_descriptor::NONE, 0),
        ("senderHosted", cap_descriptor::SENDER_HOSTED, 1),
        ("senderPromise", cap_descriptor::SENDER_PROMISE, 2),
        ("receiverHosted", cap_descriptor::RECEIVER_HOSTED, 3),
        ("receiverAnswer", cap_descriptor::RECEIVER_ANSWER_WHICH, 4),
        ("thirdPartyHosted", cap_descriptor::THIRD_PARTY_HOSTED, 5),
        (
            "getPointerField",
            promised_answer::OP_IS_GET_POINTER_FIELD,
            1,
        ),
        ("failed", ExceptionKind::Failed.code(), 0),
        ("overloaded", ExceptionKind::Overloaded.code(), 1),
        ("disconnected", ExceptionKind::Disconnected.code(), 2),
        ("unimplemented", ExceptionKind::Unimplemented.code(), 3),
    ] {
        assert_eq!(ours, compiled, "{name}");
    }
}
