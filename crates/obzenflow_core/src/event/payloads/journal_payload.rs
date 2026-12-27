// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Closed payload decoding and descriptor validation.

use super::chain_payload::EventKind;
use super::{ChainPayload, SystemPayload};
use crate::event::provenance::{ChainEventProvenance, RecordProvenance, SystemEventProvenance};
use crate::event::JournalEvent;
use crate::journal::metrics_tail::MetricsTailKey;
use crate::metrics::ControlUnit;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

mod sealed {
    pub trait Sealed {}
}

/// Only Core's closed chain/system families can define journal decoding.
pub trait JournalPayload:
    sealed::Sealed + 'static + Clone + std::fmt::Debug + Serialize + Send + Sync
{
    type Event: JournalEvent<Payload = Self>;
    type Provenance: 'static
        + RecordProvenance
        + Clone
        + std::fmt::Debug
        + Serialize
        + DeserializeOwned
        + Send
        + Sync;
    fn decode(provenance: &Self::Provenance, payload: Value) -> Result<Self, serde_json::Error>;
    fn validate(&self, provenance: &Self::Provenance) -> Result<(), serde_json::Error>;
    fn visit_metrics_keys(
        &self,
        provenance: &Self::Provenance,
        visit: &mut dyn FnMut(MetricsTailKey),
    );
}

impl sealed::Sealed for ChainPayload {}
impl JournalPayload for ChainPayload {
    type Event = crate::event::ChainEvent;
    type Provenance = ChainEventProvenance;

    fn visit_metrics_keys(
        &self,
        provenance: &Self::Provenance,
        visit: &mut dyn FnMut(MetricsTailKey),
    ) {
        use super::execution_payload::ExecutionPayload;
        let stage = provenance.flow_context.stage_id;
        // Forwarded carriers cannot replace the originating stage's counters.
        if provenance.writer_id != crate::WriterId::from(stage) {
            if provenance.replay_context.is_some() {
                visit_transition_keys(self, provenance, visit);
            }
            return;
        }
        if provenance.runtime.is_some() {
            visit(MetricsTailKey::Accounting(stage));
        }
        if let Self::Execution(execution) = self {
            use super::execution_payload::StageLifecycleFact;
            match execution {
                ExecutionPayload::StageLifecycle(fact) => {
                    visit(MetricsTailKey::StageLifecycle(stage));
                    if matches!(
                        fact,
                        StageLifecycleFact::Draining {
                            accounting: Some(_),
                            ..
                        } | StageLifecycleFact::Completed {
                            accounting: Some(_),
                            ..
                        } | StageLifecycleFact::Cancelled {
                            accounting: Some(_),
                            ..
                        } | StageLifecycleFact::Failed {
                            accounting: Some(_),
                            ..
                        }
                    ) {
                        visit(MetricsTailKey::Accounting(stage));
                    }
                }
                ExecutionPayload::ContractResult {
                    upstream,
                    reader,
                    selected_event_type,
                    feed_role,
                    contract_name,
                    ..
                } => {
                    visit(MetricsTailKey::Contract(
                        crate::metrics::ContractMetricEdgeKey {
                            upstream: *upstream,
                            downstream: *reader,
                            selected_event_type: selected_event_type.clone(),
                            feed_role: *feed_role,
                            contract: contract_name.clone(),
                        },
                    ));
                }
                _ => {}
            }
        }
        visit_transition_keys(self, provenance, visit);
    }

    fn decode(provenance: &Self::Provenance, payload: Value) -> Result<Self, serde_json::Error> {
        ChainPayload::decode(
            provenance.event_kind,
            &provenance.event_type,
            provenance.payload_schema_version,
            payload,
        )
    }

    fn validate(&self, provenance: &Self::Provenance) -> Result<(), serde_json::Error> {
        self.validate_semantics()?;
        if let ChainPayload::Execution(
            super::execution_payload::ExecutionPayload::SupervisorRegistered { descriptor },
        ) = self
        {
            descriptor
                .validate(&provenance.writer_id)
                .map_err(<serde_json::Error as serde::de::Error>::custom)?;
        }
        if self.kind() != provenance.event_kind
            || self
                .framework_schema_version()
                .is_some_and(|expected| expected != provenance.payload_schema_version)
            || self
                .framework_event_type(&provenance.flow_context.stage_name)
                .is_some_and(|expected| expected != provenance.event_type)
        {
            return Err(descriptor_mismatch());
        }
        use crate::event::payloads::execution_payload::ExecutionPayload;
        use crate::event::status::processing_status::{ErrorKind, ProcessingStatus};
        let marked_kind = match self {
            ChainPayload::Execution(ExecutionPayload::SourceRecordRejected(rejected)) => {
                if rejected.kind != ErrorKind::Validation {
                    return Err(descriptor_mismatch());
                }
                Some(rejected.kind.clone())
            }
            ChainPayload::Execution(ExecutionPayload::SourcePollFailed(failure)) => {
                Some(failure.kind.clone())
            }
            ChainPayload::Execution(ExecutionPayload::StageProcessingFailed(failure)) => {
                Some(failure.kind.clone())
            }
            _ => None,
        };
        if let Some(expected) = marked_kind {
            match &provenance.processing.status {
                ProcessingStatus::Error { kind, .. } if kind.as_ref() == Some(&expected) => {}
                _ => return Err(descriptor_mismatch()),
            }
        }
        Ok(())
    }
}

fn visit_transition_keys(
    payload: &ChainPayload,
    provenance: &ChainEventProvenance,
    visit: &mut dyn FnMut(MetricsTailKey),
) {
    use super::execution_payload::{CircuitBreakerFact, ExecutionPayload, RateLimiterFact};
    let stage = provenance.flow_context.stage_id;
    let stage_name = Some(provenance.flow_context.stage_name.as_str());
    match payload {
        ChainPayload::Execution(ExecutionPayload::CircuitBreaker(
            fact @ (CircuitBreakerFact::Opened { .. }
            | CircuitBreakerFact::Closed { .. }
            | CircuitBreakerFact::HalfOpen { .. }
            | CircuitBreakerFact::StateChanged { .. }),
        )) => visit(MetricsTailKey::CircuitBreaker(ControlUnit::of_fact(
            stage,
            stage_name,
            fact.unit(),
            fact.surface(),
        ))),
        ChainPayload::Execution(ExecutionPayload::RateLimiter(
            fact @ RateLimiterFact::ModeChange { .. },
        )) => visit(MetricsTailKey::RateLimiterMode(ControlUnit::of_fact(
            stage,
            stage_name,
            fact.unit(),
            fact.surface(),
        ))),
        _ => {}
    }
}

impl sealed::Sealed for SystemPayload {}
impl JournalPayload for SystemPayload {
    type Event = crate::event::SystemEvent;
    type Provenance = SystemEventProvenance;

    fn visit_metrics_keys(
        &self,
        provenance: &Self::Provenance,
        visit: &mut dyn FnMut(MetricsTailKey),
    ) {
        if let Self::PipelineLifecycle(event) = self {
            visit(MetricsTailKey::PipelineLifecycle(provenance.writer_id));
            use super::system_payload::PipelineLifecycleEvent;
            if matches!(
                event,
                PipelineLifecycleEvent::Completed { .. }
                    | PipelineLifecycleEvent::Failed { .. }
                    | PipelineLifecycleEvent::Cancelled { .. }
                    | PipelineLifecycleEvent::NotStarted
            ) {
                visit(MetricsTailKey::PipelineOutcome(provenance.writer_id));
            }
        }
    }

    fn decode(provenance: &Self::Provenance, payload: Value) -> Result<Self, serde_json::Error> {
        if provenance.event_kind != EventKind::System
            || provenance.payload_schema_version != SystemPayload::SCHEMA_VERSION
        {
            return Err(descriptor_mismatch());
        }
        serde_json::from_value(payload)
    }

    fn validate(&self, provenance: &Self::Provenance) -> Result<(), serde_json::Error> {
        if provenance.event_kind != EventKind::System
            || self.event_type() != provenance.event_type
            || provenance.payload_schema_version != SystemPayload::SCHEMA_VERSION
        {
            return Err(descriptor_mismatch());
        }
        if let Self::SupervisorRegistered { descriptor } = self {
            descriptor
                .validate(&provenance.writer_id)
                .map_err(<serde_json::Error as serde::de::Error>::custom)?;
        }
        if let Self::SupervisorTransition { kind, .. } = self {
            if !kind.is_runtime() || !provenance.writer_id.is_system() {
                return Err(descriptor_mismatch());
            }
        }
        Ok(())
    }
}

fn descriptor_mismatch() -> serde_json::Error {
    <serde_json::Error as serde::de::Error>::custom("event descriptor does not match payload")
}
