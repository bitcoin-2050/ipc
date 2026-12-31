// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Every error a caller may log says what went wrong and with which values, and is a standard
//! error, so that it goes through `Box<dyn Error>`.

use std::error::Error;

use bitcoin2050_ipc::rpc::client::ClientError;
use bitcoin2050_ipc::rpc::{ExceptionInfo, ExceptionKind};
use bitcoin2050_ipc::wire::WireError;

fn assert_texts(cases: &[(&dyn Error, &str)]) {
    for (error, expected_text) in cases {
        assert_eq!(error.to_string(), *expected_text);
    }
}

fn exception(kind: ExceptionKind) -> ExceptionInfo {
    ExceptionInfo {
        kind,
        reason: "not now".to_owned(),
    }
}

#[test]
fn derived_a_call_without_an_answer_says_why() {
    let gone = std::io::Error::from(std::io::ErrorKind::BrokenPipe);
    let socket_text = format!("socket: {gone}");
    let too_large = WireError::MessageTooLargeToWrite;
    let message_text = format!("message: {too_large}");
    assert_texts(&[
        (
            &ClientError::Disconnected("the server closed the connection".to_owned()),
            "disconnected: the server closed the connection",
        ),
        (&ClientError::Wire(too_large), &message_text),
        (&ClientError::Socket(gone), &socket_text),
        (
            &ClientError::Protocol("a null capability".to_owned()),
            "protocol: a null capability",
        ),
        (&ClientError::TimedOut, "no answer in time"),
    ]);
}

/// The kinds are written as the schema of the protocol names them.
#[test]
fn derived_an_exception_gives_its_kind_and_its_reason() {
    assert_texts(&[
        (&exception(ExceptionKind::Failed), "failed: not now"),
        (&exception(ExceptionKind::Overloaded), "overloaded: not now"),
        (
            &exception(ExceptionKind::Disconnected),
            "disconnected: not now",
        ),
        (
            &exception(ExceptionKind::Unimplemented),
            "unimplemented: not now",
        ),
        (
            &ClientError::Remote(exception(ExceptionKind::Failed)),
            "remote exception, failed: not now",
        ),
    ]);
}
