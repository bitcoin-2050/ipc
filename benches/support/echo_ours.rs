// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A server of the `Echo` interface with this crate.

use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::thread::JoinHandle;

use bitcoin2050_ipc::rpc::ExceptionInfo;
use bitcoin2050_ipc::rpc::server::{
    Capability, IncomingCall, METHOD_NOT_IMPLEMENTED, ServerSettings, serve_connection,
};
use bitcoin2050_ipc::schema::echo::{ECHO, ECHO_METHOD, echo_params};
use bitcoin2050_ipc::schema::init::{CONSTRUCT, INIT, MAKE_ECHO, construct_struct};
use bitcoin2050_ipc::schema::{Execution, InterfaceId, Method, pointer_result};
use bitcoin2050_ipc::wire::WireError;

struct EchoInit;

struct Echo;

fn failed(error: WireError) -> ExceptionInfo {
    ExceptionInfo::failed(error.to_string())
}

impl Capability for EchoInit {
    fn interface(&self) -> InterfaceId {
        INIT
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let method = call.method();
        if method == CONSTRUCT {
            let thread_map = call.thread_map();
            let results = call.results();
            let root = results.init_root(construct_struct::SIZE).map_err(failed)?;
            return results
                .set_capability(root, construct_struct::THREAD_MAP, thread_map)
                .map_err(failed);
        }
        if method == MAKE_ECHO {
            let results = call.results();
            let root = results.init_root(pointer_result::SIZE).map_err(failed)?;
            return results
                .set_capability(root, pointer_result::RESULT, Arc::new(Echo))
                .map_err(failed);
        }
        Err(ExceptionInfo::unimplemented(METHOD_NOT_IMPLEMENTED))
    }
}

impl Capability for Echo {
    fn interface(&self) -> InterfaceId {
        ECHO
    }

    /// The echo is answered between two reads, as the server of the other side answers it. A node would use the thread
    /// that the call names.
    fn method(&self, ordinal: u16) -> Option<Method> {
        (ordinal == ECHO_METHOD.ordinal).then_some(Method {
            execution: Execution::OnEventLoop,
            ..ECHO_METHOD
        })
    }

    fn call(&self, call: &mut IncomingCall<'_>) -> Result<(), ExceptionInfo> {
        let echo_pointer = call.params().pointer(echo_params::ECHO);
        let text = echo_pointer.text().map_err(failed)?;
        let results = call.results();
        let root = results.init_root(pointer_result::SIZE).map_err(failed)?;
        results
            .set_text(root, pointer_result::RESULT, text)
            .map_err(failed)
    }
}

/// Serves `stream` on a thread, until its client leaves.
pub(crate) fn serve(stream: UnixStream) -> JoinHandle<()> {
    std::thread::spawn(move || {
        serve_connection(stream, Arc::new(EchoInit), ServerSettings::new("echo")).unwrap();
    })
}
