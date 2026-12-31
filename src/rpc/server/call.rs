// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! One call as an application capability serves it: its parameters, the capabilities its
//! parameters name, its cancellation, and the builder of its results.

use std::fmt;
use std::sync::Arc;

use super::{Cancellation, Capability, WipeBytes};
use crate::rpc::protocol::{OutgoingPayload, payload};
use crate::schema::{EMPTY_STRUCT, Method};
use crate::wire::builder::{StructListSlot, StructSlot};
use crate::wire::reader::{PointerReader, StructReader};
use crate::wire::{DataField, PointerField, StructSize, WireError, WireValue};

/// A capability named by the parameters, as the server resolved it.
#[derive(Clone)]
pub enum ParamCapability {
    /// A null capability.
    Null,
    /// One of this server's objects.
    Local(Arc<dyn Capability>),
    /// An object the client hosts, by the id it exported it under.
    Remote {
        /// The client's export id.
        import_id: u32,
    },
    /// A capability that cannot be used: the reason.
    Broken(String),
}

impl fmt::Debug for ParamCapability {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParamCapability::Null => formatter.write_str("Null"),
            ParamCapability::Local(capability) => {
                write!(formatter, "Local({:#x})", capability.interface().0)
            }
            ParamCapability::Remote { import_id } => write!(formatter, "Remote({import_id})"),
            ParamCapability::Broken(reason) => write!(formatter, "Broken({reason})"),
        }
    }
}

/// What a call gets from its connection: its cancellation and the connection's
/// `ThreadMap`.
pub(super) struct CallEnvironment {
    /// The call's cancellation.
    pub(super) cancellation: Arc<Cancellation>,
    /// The connection's `ThreadMap`.
    pub(super) thread_map: Arc<dyn Capability>,
}

/// A call being served.
pub struct IncomingCall<'call> {
    method: Method,
    params: StructReader<'call>,
    capabilities: &'call [ParamCapability],
    results: ResultsBuilder,
    cancellation: Arc<Cancellation>,
    thread_map: Arc<dyn Capability>,
}

impl fmt::Debug for IncomingCall<'_> {
    /// Without the message: what a call asks is for who serves it.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IncomingCall")
            .field("method", &self.method)
            .field("capability_count", &self.capabilities.len())
            .finish_non_exhaustive()
    }
}

impl<'call> IncomingCall<'call> {
    /// The call of `method` with `params`, whose capability table resolved to
    /// `capabilities`, its results to write into `results`.
    pub(super) fn new(
        method: Method,
        params: StructReader<'call>,
        capabilities: &'call [ParamCapability],
        results: ResultsBuilder,
        environment: CallEnvironment,
    ) -> IncomingCall<'call> {
        IncomingCall {
            method,
            params,
            capabilities,
            results,
            cancellation: environment.cancellation,
            thread_map: environment.thread_map,
        }
    }

    /// The method called.
    #[must_use]
    pub fn method(&self) -> Method {
        self.method
    }

    /// The parameters struct.
    #[must_use]
    pub fn params(&self) -> StructReader<'call> {
        self.params
    }

    /// The capability of a capability pointer of the parameters.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the pointer is not a capability pointer.
    pub fn capability(&self, pointer: &PointerReader<'_>) -> Result<ParamCapability, WireError> {
        let Some(index) = pointer.capability_index()? else {
            return Ok(ParamCapability::Null);
        };
        let entry = usize::try_from(index)
            .ok()
            .and_then(|position| self.capabilities.get(position));
        Ok(entry.cloned().unwrap_or(ParamCapability::Broken(format!(
            "capability index {index} outside the capability table"
        ))))
    }

    /// The results being written.
    pub fn results(&mut self) -> &mut ResultsBuilder {
        &mut self.results
    }

    /// The call's cancellation.
    #[must_use]
    pub fn cancellation(&self) -> &Arc<Cancellation> {
        &self.cancellation
    }

    /// The connection's `ThreadMap`, which `Init.construct` returns.
    #[must_use]
    pub fn thread_map(&self) -> Arc<dyn Capability> {
        Arc::clone(&self.thread_map)
    }

    /// The results, once the call is served.
    pub(super) fn into_results(self) -> ResultsBuilder {
        self.results
    }
}

/// A capability placed in the results: the pointer path that leads to it from the
/// results struct, `None` inside a list, and the object.
pub(super) type PlacedCapability = (Option<Vec<u16>>, Arc<dyn Capability>);

/// The results of a call, written into its `Return` message.
pub struct ResultsBuilder {
    outgoing: OutgoingPayload,
    root: Option<StructSlot>,
    paths: Vec<(StructSlot, Vec<u16>)>,
    capabilities: Vec<PlacedCapability>,
}

impl fmt::Debug for ResultsBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResultsBuilder")
            .field("root", &self.root)
            .field("capabilities", &self.capabilities.len())
            .finish_non_exhaustive()
    }
}

impl ResultsBuilder {
    /// The results of the `Return` begun in `outgoing`.
    pub(super) fn new(outgoing: OutgoingPayload) -> ResultsBuilder {
        ResultsBuilder {
            outgoing,
            root: None,
            paths: Vec::new(),
            capabilities: Vec::new(),
        }
    }

    /// The results struct, of `size`. A second struct takes the place of the first, with what was placed in it.
    ///
    /// # Errors
    ///
    /// [`WireError`] when it cannot be written.
    pub fn init_root(&mut self, size: StructSize) -> Result<StructSlot, WireError> {
        self.paths.clear();
        self.capabilities.clear();
        let payload_slot = self.outgoing.payload;
        let root = self
            .outgoing
            .builder
            .init_struct(payload_slot, payload::CONTENT, size)?;
        self.root = Some(root);
        self.paths.push((root, Vec::new()));
        Ok(root)
    }

    /// Writes `value` into `field` of `slot`.
    ///
    /// # Errors
    ///
    /// [`WireError::FieldOutsideStruct`].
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

    /// Writes `values` as the `List(Int64)` of `field` of `slot`.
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
        let child = self.outgoing.builder.init_struct(slot, field, size)?;
        if let Some(path) = self.path_to(slot, field) {
            self.paths.push((child, path));
        }
        Ok(child)
    }

    /// Places `capability` in `field` of `slot`: exported to the client when the results
    /// are sent.
    ///
    /// # Errors
    ///
    /// [`WireError`] when the slot has no such field, or when the message grows too large.
    pub fn set_capability(
        &mut self,
        slot: StructSlot,
        field: PointerField,
        capability: Arc<dyn Capability>,
    ) -> Result<(), WireError> {
        let index = u32::try_from(self.capabilities.len())
            .map_err(|_too_many| WireError::MessageTooLargeToWrite)?;
        self.outgoing.builder.set_capability(slot, field, index)?;
        self.capabilities
            .push((self.path_to(slot, field), capability));
        Ok(())
    }

    /// The way from the root to `field` of `slot`; `None` inside a list, where a call on a promised answer cannot go.
    fn path_to(&self, slot: StructSlot, field: PointerField) -> Option<Vec<u16>> {
        let (_, path) = self.paths.iter().find(|(known, _)| *known == slot)?;
        Some([path.as_slice(), &[field.index()]].concat())
    }

    /// Wipes what was written, for a client that no longer wants it.
    pub(super) fn wipe_with(self, wipe: WipeBytes) {
        if let Ok(mut frame) = self.outgoing.builder.into_frame() {
            wipe(&mut frame);
        }
    }

    /// The message and the capabilities placed, an empty results struct written when the
    /// call wrote none.
    pub(super) fn into_parts(
        mut self,
    ) -> Result<(OutgoingPayload, Vec<PlacedCapability>), WireError> {
        if self.root.is_none() {
            self.init_root(EMPTY_STRUCT)?;
        }
        Ok((self.outgoing, self.capabilities))
    }
}
