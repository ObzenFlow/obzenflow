// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! System orchestration payloads and their descriptors.

use crate::event::payloads::source_diagnostic::SourceDiagnostic;
use crate::event::types::DurationMs;
use crate::event::vector_clock::VectorClock;
use crate::event::vocabulary;
use crate::id::{StageId, StageKey};
use crate::ingress::{
    IngressAttemptSeq, IngressKey, IngressOriginal, IngressRefusalReason, IngressRequestId,
};
use crate::metrics::FlowLifecycleMetricsSnapshot;
use serde::{Deserialize, Serialize};
use std::str::FromStr;

/// Contract label carried by canonical execution facts.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ContractName(String);

impl ContractName {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ContractName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<&str> for ContractName {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<String> for ContractName {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

/// Logical feed role carried by canonical execution facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemFeedRole {
    Input,
    Reference,
    Stream,
}

impl SystemFeedRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Reference => "reference",
            Self::Stream => "stream",
        }
    }
}

impl std::fmt::Display for SystemFeedRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SystemFeedRole {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "input" => Ok(Self::Input),
            "reference" => Ok(Self::Reference),
            "stream" => Ok(Self::Stream),
            _ => Err(()),
        }
    }
}

/// Why a supervisor did not execute a command accepted before mailbox closure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandDiscardDisposition {
    /// A queued lifecycle or cancellation command became obsolete at termination.
    ObsoleteControl,
    /// An error was still queued after the terminal outcome had been selected.
    UnexpectedError,
}

/// Types of system events
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "system_event_type", rename_all = "snake_case")]
pub enum SystemPayload {
    /// Published when the system supervisor FSM selects registration.
    /// The envelope's writer identifies the registered supervisor instance.
    SupervisorRegistered {
        descriptor: super::supervisor_descriptor::SupervisorDescriptor,
    },
    /// `SupervisorTransition` is a transition that changed the state of a runtime supervisor.
    SupervisorTransition {
        kind: super::supervisor_descriptor::SupervisorKind,
        #[serde(flatten)]
        transition: super::supervisor_transition::SupervisorTransitionFact,
    },
    /// Pipeline lifecycle events
    #[serde(rename = "pipeline_lifecycle")]
    PipelineLifecycle(PipelineLifecycleEvent),

    /// Metrics subsystem coordination
    #[serde(rename = "metrics_coordination")]
    MetricsCoordination(MetricsCoordinationEvent),

    /// Durable hosted-ingress refusal fact (FLOWIP-115d), journalled as
    /// `runtime.ingress.attempt_refused` (FLOWIP-084l).
    ///
    /// A rejected or shed submission attempt is a domain fact, so the hosted
    /// endpoint appends one of these to `system.log` before returning the
    /// protocol refusal. The `attempt_seq` is the cross-journal merge key with
    /// accepted source rows. It carries no raw body or credential-bearing header.
    #[serde(rename = "ingress_refusal")]
    IngressRefusal {
        /// Protocol-neutral hosted ingress key; the per-surface metric projection key.
        ingress_key: IngressKey,
        /// Runtime id of the linked source stage.
        stage_id: StageId,
        /// Replay-stable source stage key (`run_manifest.json` key).
        stage_key: StageKey,
        reason: IngressRefusalReason,
        /// Per-attempt sequence; the merge key against accepted source rows.
        attempt_seq: IngressAttemptSeq,
        /// HTTP submission requests in this attempt (always 1 in 115D).
        request_count: u64,
        /// Events refused by this attempt (1 for `/events`; the refused subset
        /// size for `/batch`, so a batch refusal is one fact with a count).
        event_count: u64,
        /// Batches in this attempt (0 for `/events`, 1 for `/batch`).
        batch_count: u64,
        http_status: u16,
        #[serde(skip_serializing_if = "Option::is_none")]
        retry_after_ms_bucket: Option<u64>,
        /// One per refused event for `Validation`, empty for other reasons. A
        /// `/batch` diagnostic's record index is the event's batch position.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        diagnostics: Vec<SourceDiagnostic>,
        /// The sender's request ID, set for every identified attempt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<IngressRequestId>,
    },

    /// An identified attempt whose members already have committed rows
    /// (FLOWIP-084l), journalled as `runtime.ingress.duplicate_recognized`.
    #[serde(rename = "ingress_duplicate_recognized")]
    IngressDuplicateRecognized {
        ingress_key: IngressKey,
        stage_id: StageId,
        stage_key: StageKey,
        attempt_seq: IngressAttemptSeq,
        request_id: IngressRequestId,
        /// One per recognized member, naming its committed original row.
        originals: Vec<IngressOriginal>,
    },
}

/// Stable status labels for canonical execution contract results.
///
/// The `system.log` schema stores these as strings for compatibility with JSON
/// consumers (SSE, metrics aggregation). Prefer this enum when emitting or
/// matching on status values to avoid stringly-typed drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContractResultStatusLabel {
    Passed,
    Failed,
    Pending,
}

impl ContractResultStatusLabel {
    pub const fn event_type(self) -> &'static str {
        match self {
            Self::Passed => vocabulary::contract::VERIFICATION_PASSED,
            Self::Failed => vocabulary::contract::VERIFICATION_FAILED,
            Self::Pending => vocabulary::contract::VERIFICATION_PENDING,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Pending => "pending",
        }
    }
}

impl std::fmt::Display for ContractResultStatusLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ContractResultStatusLabel {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "passed" => Ok(Self::Passed),
            "failed" => Ok(Self::Failed),
            "pending" => Ok(Self::Pending),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "pipeline_event", rename_all = "snake_case")]
pub enum PipelineLifecycleEvent {
    Starting,
    ReadyForRun {
        #[serde(skip_serializing_if = "Option::is_none")]
        stage_count: Option<usize>,
    },
    Running {
        #[serde(skip_serializing_if = "Option::is_none")]
        stage_count: Option<usize>,
    },
    /// Every stage of a resumed run crossed its catch-up boundary or finished
    /// its recorded input, so the run alone is resume authority (FLOWIP-134i
    /// B6). Evidence only; nothing waits on it.
    ReconstructionCompleted {
        generation: u64,
    },
    /// `SinksCaughtUp` records that each named sink of a rebuild reached its last
    /// settled action. The closing lines of the rebuild read it.
    SinksCaughtUp {
        stages: Vec<StageKey>,
    },
    /// Runtime admitted this intent; publication may follow admission later.
    StopAdmitted {
        admission: PipelineStopAdmission,
    },
    /// Teardown completed before source execution started.
    NotStarted,
    Draining {
        #[serde(skip_serializing_if = "Option::is_none")]
        metrics: Option<FlowLifecycleMetricsSnapshot>,
    },
    AllStagesCompleted {
        #[serde(skip_serializing_if = "Option::is_none")]
        metrics: Option<FlowLifecycleMetricsSnapshot>,
    },
    Drained,
    Completed {
        duration_ms: DurationMs,
        metrics: FlowLifecycleMetricsSnapshot,
    },
    Failed {
        reason: String,
        duration_ms: DurationMs,
        #[serde(skip_serializing_if = "Option::is_none")]
        metrics: Option<FlowLifecycleMetricsSnapshot>,
        #[serde(skip_serializing_if = "Option::is_none")]
        failure_cause: Option<crate::event::types::ViolationCause>,
    },
    /// Pipeline terminated due to an intentional stop/cancel request.
    ///
    /// This is distinct from `Failed`: cancellation is user/operator initiated and
    /// should not be treated as an unexpected error by UIs.
    Cancelled {
        reason: String,
        duration_ms: DurationMs,
        #[serde(skip_serializing_if = "Option::is_none")]
        metrics: Option<FlowLifecycleMetricsSnapshot>,
        #[serde(skip_serializing_if = "Option::is_none")]
        failure_cause: Option<crate::event::types::ViolationCause>,
    },
}

impl PipelineLifecycleEvent {
    pub fn event_type(&self) -> String {
        use super::supervisor_descriptor::{supervisor_event_type, SupervisionMode};
        use vocabulary::supervisor;

        let occurrence = match self {
            Self::Starting => supervisor::START_ACCEPTED,
            Self::ReadyForRun { .. } => supervisor::READY_FOR_RUN,
            Self::Running { .. } => supervisor::SOURCES_STARTED,
            Self::ReconstructionCompleted { .. } => supervisor::RECONSTRUCTION_COMPLETED,
            Self::SinksCaughtUp { .. } => supervisor::SINKS_CAUGHT_UP,
            Self::StopAdmitted { admission } => match admission {
                PipelineStopAdmission::Graceful { .. } => supervisor::GRACEFUL_STOP_ACCEPTED,
                PipelineStopAdmission::Cancel { .. } => supervisor::CANCEL_ACCEPTED,
            },
            Self::NotStarted => supervisor::NOT_STARTED,
            Self::AllStagesCompleted { .. } => supervisor::ALL_STAGES_COMPLETED,
            Self::Draining { .. } => supervisor::DRAIN_STARTED,
            Self::Drained => supervisor::FINAL_MARKER_PUBLISHED,
            Self::Completed { .. } => supervisor::COMPLETED,
            Self::Failed { .. } => supervisor::FAILED,
            Self::Cancelled { .. } => supervisor::CANCELLED,
        };
        supervisor_event_type(
            supervisor::PIPELINE_NAME,
            SupervisionMode::SelfSupervised,
            occurrence,
        )
    }
}

/// Durable stop admission. Runtime monotonic deadlines are deliberately absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum PipelineStopAdmission {
    Graceful { timeout_ms: DurationMs },
    Cancel { cause: PipelineCancellationCause },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PipelineCancellationCause {
    Requested,
    GracefulTimeout,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "metrics_event", rename_all = "snake_case")]
pub enum MetricsCoordinationEvent {
    Ready,
    DrainRequested,
    /// Available metrics buffer published and owned refresh readers stopped.
    /// This is not a physical journal-coverage certificate.
    Drained,
    Shutdown,
    /// Positions of selected current carriers. Stage keys refer to the bound
    /// stage writer's data journal; error and foreign carriers cannot advance
    /// those positions. Neither Exported nor Drained certifies history coverage.
    Exported {
        watermark: VectorClock,
    },
}

impl MetricsCoordinationEvent {
    pub fn event_type(&self) -> String {
        use super::supervisor_descriptor::{supervisor_event_type, SupervisionMode};
        use vocabulary::supervisor::{self, command};

        let (author, occurrence) = match self {
            // The payload family does not determine its author.
            Self::DrainRequested => (
                supervisor::PIPELINE_NAME,
                command::FINALIZE_METRICS_REQUESTED,
            ),
            Self::Ready => (supervisor::METRICS_NAME, supervisor::READY),
            Self::Drained => (
                supervisor::METRICS_NAME,
                supervisor::FINAL_SNAPSHOT_PUBLISHED,
            ),
            Self::Shutdown => (
                supervisor::METRICS_NAME,
                supervisor::REFRESH_READERS_STOPPED,
            ),
            Self::Exported { .. } => (supervisor::METRICS_NAME, supervisor::snapshot::PUBLISHED),
        };
        supervisor_event_type(author, SupervisionMode::SelfSupervised, occurrence)
    }
}

impl SystemPayload {
    pub const SCHEMA_VERSION: std::num::NonZeroU32 = std::num::NonZeroU32::MIN;

    pub fn event_type(&self) -> std::borrow::Cow<'static, str> {
        use super::supervisor_descriptor::{
            supervisor_event_type, SupervisionMode, SupervisorKind,
        };
        use vocabulary::supervisor;

        match self {
            Self::SupervisorRegistered { descriptor } => descriptor.registered_event_type().into(),
            Self::SupervisorTransition { kind, .. } => {
                let author = match kind {
                    SupervisorKind::Pipeline => supervisor::PIPELINE_NAME,
                    SupervisorKind::MetricsAggregator => supervisor::METRICS_NAME,
                    _ => return supervisor::TRANSITIONED.into(),
                };
                supervisor_event_type(
                    author,
                    SupervisionMode::SelfSupervised,
                    supervisor::TRANSITIONED,
                )
                .into()
            }
            Self::PipelineLifecycle(event) => event.event_type().into(),
            Self::MetricsCoordination(event) => event.event_type().into(),
            Self::IngressRefusal { .. } => vocabulary::ingress::ATTEMPT_REFUSED.into(),
            Self::IngressDuplicateRecognized { .. } => {
                vocabulary::ingress::DUPLICATE_RECOGNIZED.into()
            }
        }
    }
}
