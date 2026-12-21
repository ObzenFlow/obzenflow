// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! JSON payloads and event names for Studio's `/api/flow/events` stream.

use super::contracts::ContractBoundaryAlias;
use obzenflow_core::event::observability::CaptureStamp;
use obzenflow_core::event::payloads::execution_payload::{
    CircuitBreakerOpenTrigger, RetryStopReason, StageLifecycleFact,
};
use obzenflow_core::event::payloads::flow_control_payload::EofKind;
use obzenflow_core::event::payloads::supervisor_transition::SupervisorTransitionFact;
use obzenflow_core::event::payloads::system_payload::{
    ContractName, ContractResultStatusLabel, PipelineStopAdmission, SystemFeedRole,
};
use obzenflow_core::event::provenance::ExecutionAccounting;
use obzenflow_core::event::types::{Count, DurationMs, SeqNo, ViolationCause};
use obzenflow_core::event::vector_clock::VectorClock;
use obzenflow_core::event::{
    CommandDiscardDisposition, PipelineLifecycleEvent, ReplayLifecycleEvent,
};
use obzenflow_core::journal::{ArchiveStatus, StatusDerivation};
use obzenflow_core::metrics::{ControlSurface, FlowLifecycleMetricsSnapshot};
use obzenflow_core::{web::SseFrame, EventId, StageId, StageKey};
use serde::{Serialize, Serializer};
use std::path::PathBuf;

#[derive(Serialize)]
pub(super) struct MiddlewareEventOrigin {
    pub event_id: EventId,
    pub writer_key: String,
    pub seq: SeqNo,
}

#[derive(Serialize)]
#[serde(tag = "system_event_type", rename_all = "snake_case")]
pub(super) enum StudioMessage<'a> {
    ThroughputUpdate {
        stages: Vec<StageThroughput<'a>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        flow_input: Option<&'a obzenflow_core::metrics::ThroughputMeasurement>,
        #[serde(skip_serializing_if = "Option::is_none")]
        flow_output: Option<&'a obzenflow_core::metrics::ThroughputMeasurement>,
    },
    StageLifecycle {
        #[serde(serialize_with = "display")]
        stage_id: StageId,
        #[serde(flatten, with = "StageUpdate")]
        event: &'a StageLifecycleFact,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    #[serde(rename = "pipeline_lifecycle")]
    FlowLifecycle {
        #[serde(flatten, with = "FlowUpdate")]
        event: &'a PipelineLifecycleEvent,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    ReplayLifecycle {
        #[serde(skip_serializing_if = "Option::is_none")]
        stage_id: Option<String>,
        #[serde(flatten, with = "ReplayUpdate")]
        event: &'a ReplayLifecycleEvent,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    SupervisorRegistered {
        writer_id: &'a obzenflow_core::WriterId,
        descriptor:
            &'a obzenflow_core::event::payloads::supervisor_descriptor::SupervisorDescriptor,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    SupervisorCommandDiscarded {
        #[serde(skip_serializing_if = "Option::is_none")]
        stage_id: Option<String>,
        supervisor: &'a str,
        terminal_state: &'a str,
        command: &'a str,
        disposition: CommandDiscardDisposition,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<&'a str>,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    StagePhase {
        #[serde(serialize_with = "display")]
        stage_id: StageId,
        #[serde(flatten)]
        phase: StagePhaseUpdate<'a>,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    SupervisorTransition {
        #[serde(serialize_with = "display")]
        stage_id: StageId,
        event_type: &'a str,
        #[serde(flatten)]
        transition: &'a SupervisorTransitionFact,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    MiddlewareLifecycle {
        #[serde(serialize_with = "display")]
        stage_id: StageId,
        #[serde(skip_serializing_if = "Option::is_none")]
        stage_name: Option<&'a str>,
        #[serde(flatten)]
        fact: MiddlewareFact<'a>,
        #[serde(skip_serializing_if = "Option::is_none")]
        flow_id: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        flow_name: Option<&'a str>,
        origin: MiddlewareEventOrigin,
        revision: SeqNo,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    ContractStatus {
        #[serde(flatten)]
        edge: ContractEdge<'a>,
        pass: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<&'a ViolationCause>,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    ContractResult {
        #[serde(flatten)]
        edge: ContractEdge<'a>,
        contract_name: &'a ContractName,
        status: &'a ContractResultStatusLabel,
        phase: &'a obzenflow_core::contracts::ContractPhase,
        result: &'a obzenflow_core::ContractResult,
        #[serde(skip_serializing_if = "Option::is_none")]
        cause: Option<&'a str>,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    MetricsCoordination {
        event_type: MetricsUpdate,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    Bootstrap {
        event_type: BootstrapUpdate,
        checkpoint_event_id: Option<EventId>,
        runtime_instance_id: Option<&'a str>,
    },
    ServerShutdown {
        runtime_instance_id: Option<&'a str>,
    },
    #[serde(untagged)]
    CompositeStatus(CompositeStatusPayloadV1),
    #[serde(untagged)]
    MiddlewareSnapshot(MiddlewareSnapshot<'a>),
    #[serde(untagged)]
    MetricsWatermark {
        watermark: &'a VectorClock,
        export_id: EventId,
        #[serde(flatten)]
        at: Observation<'a>,
    },
    #[serde(untagged)]
    Error {
        error_type: StreamErrorKind,
        message: &'a str,
        recoverable: bool,
    },
}

impl StudioMessage<'_> {
    /// `cursor` sets the journal entry the browser resumes after on reconnect.
    /// Pass `None` for snapshots and other messages that leave this position unchanged.
    pub(super) fn frame(&self, cursor: Option<EventId>) -> SseFrame {
        let event = match self {
            Self::ThroughputUpdate { .. } => "throughput_update",
            Self::StageLifecycle { .. } => "stage_lifecycle",
            Self::FlowLifecycle { .. } => "flow_lifecycle",
            Self::ReplayLifecycle { .. } => "replay_lifecycle",
            Self::SupervisorCommandDiscarded { .. } => "supervisor_command_discarded",
            Self::SupervisorRegistered { .. } => "supervisor_registered",
            Self::StagePhase { .. } => "stage_phase",
            Self::SupervisorTransition { .. } => "supervisor_transition",
            Self::MiddlewareLifecycle { .. } => "middleware_lifecycle",
            Self::ContractStatus { pass: true, .. } => "contract_status",
            Self::ContractStatus { pass: false, .. } => "contract_violation",
            Self::ContractResult { .. } => "contract_result",
            Self::MetricsCoordination { .. } => "metrics_coordination",
            Self::Bootstrap { .. } => "bootstrap",
            Self::ServerShutdown { .. } => "server_shutdown",
            Self::CompositeStatus(_) => "composite_status",
            Self::MiddlewareSnapshot(_) => "middleware_state_snapshot",
            Self::MetricsWatermark { .. } => "metrics_watermark",
            Self::Error { .. } => "error",
        };
        let data =
            serde_json::to_string(self).expect("Studio messages contain JSON-compatible fields");
        let mut frame = SseFrame::event(event, data);
        frame.id = cursor.map(|id| id.to_string());
        frame
    }
}

#[derive(Serialize)]
pub(super) struct StageThroughput<'a> {
    #[serde(serialize_with = "display")]
    pub stage_id: StageId,
    pub measurement: &'a obzenflow_core::metrics::ThroughputMeasurement,
}

#[derive(Serialize)]
pub(super) struct Observation<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commitment: Option<obzenflow_core::event::JournalCommitRef>,
    pub timestamp_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector_clock: Option<&'a VectorClock>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capture: Option<CaptureStamp>,
}

#[derive(Serialize)]
pub(super) struct ContractEdge<'a> {
    #[serde(serialize_with = "display")]
    pub upstream_stage_id: StageId,
    #[serde(serialize_with = "display")]
    pub reader_stage_id: StageId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_event_type: Option<&'a obzenflow_core::EventDescriptor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub feed_role: Option<SystemFeedRole>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reader_seq: Option<SeqNo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub advertised_writer_seq: Option<SeqNo>,
    #[serde(skip_serializing_if = "<[ContractBoundaryAlias]>::is_empty")]
    pub composite_boundaries: &'a [ContractBoundaryAlias],
}

// Core records `lifecycle_event: "running"`; Studio expects
// `event_type: "stage_running"`. The Serde definitions below translate the names.
#[derive(Serialize)]
#[serde(remote = "StageLifecycleFact", tag = "event_type")]
enum StageUpdate {
    #[serde(rename = "stage_running")]
    Running {
        #[serde(skip)]
        stage_id: StageId,
    },
    #[serde(rename = "stage_draining")]
    Draining {
        #[serde(skip)]
        reason: Option<String>,
        #[serde(skip)]
        stage_id: StageId,
        #[serde(skip_serializing_if = "Option::is_none")]
        accounting: Option<ExecutionAccounting>,
    },
    #[serde(rename = "stage_drained")]
    Drained {
        #[serde(skip)]
        stage_id: StageId,
        #[serde(skip)]
        events_processed: Option<u64>,
    },
    #[serde(rename = "stage_completed")]
    Completed {
        #[serde(skip)]
        stage_id: StageId,
        #[serde(skip_serializing_if = "Option::is_none")]
        accounting: Option<ExecutionAccounting>,
    },
    #[serde(rename = "stage_cancelled")]
    Cancelled {
        #[serde(skip)]
        stage_id: StageId,
        reason: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        accounting: Option<ExecutionAccounting>,
    },
    #[serde(rename = "stage_failed")]
    Failed {
        #[serde(skip)]
        stage_id: StageId,
        error: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        recoverable: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        accounting: Option<ExecutionAccounting>,
        #[serde(skip)]
        causal_event_id: Option<EventId>,
    },
}

#[derive(Serialize)]
#[serde(remote = "PipelineLifecycleEvent", tag = "event_type")]
enum FlowUpdate {
    #[serde(rename = "flow_starting")]
    Starting,
    #[serde(rename = "flow_ready_for_run")]
    ReadyForRun {
        #[serde(skip_serializing_if = "Option::is_none")]
        stage_count: Option<usize>,
    },
    #[serde(rename = "flow_running")]
    Running {
        #[serde(skip_serializing_if = "Option::is_none")]
        stage_count: Option<usize>,
    },
    #[serde(rename = "flow_reconstruction_completed")]
    ReconstructionCompleted { generation: u64 },
    #[serde(rename = "flow_sinks_caught_up")]
    SinksCaughtUp { stages: Vec<StageKey> },
    #[serde(rename = "flow_stop_admitted")]
    StopAdmitted { admission: PipelineStopAdmission },
    #[serde(rename = "flow_not_started")]
    NotStarted,
    #[serde(rename = "flow_draining")]
    Draining {
        #[serde(skip_serializing_if = "Option::is_none")]
        metrics: Option<FlowLifecycleMetricsSnapshot>,
    },
    #[serde(rename = "flow_stages_completed")]
    AllStagesCompleted {
        #[serde(skip_serializing_if = "Option::is_none")]
        metrics: Option<FlowLifecycleMetricsSnapshot>,
    },
    #[serde(rename = "flow_drained")]
    Drained,
    #[serde(rename = "flow_completed")]
    Completed {
        duration_ms: DurationMs,
        metrics: FlowLifecycleMetricsSnapshot,
    },
    #[serde(rename = "flow_failed")]
    Failed {
        reason: String,
        duration_ms: DurationMs,
        #[serde(skip_serializing_if = "Option::is_none")]
        metrics: Option<FlowLifecycleMetricsSnapshot>,
        #[serde(skip_serializing_if = "Option::is_none")]
        failure_cause: Option<ViolationCause>,
    },
    #[serde(rename = "flow_cancelled")]
    Cancelled {
        reason: String,
        duration_ms: DurationMs,
        #[serde(skip_serializing_if = "Option::is_none")]
        metrics: Option<FlowLifecycleMetricsSnapshot>,
        #[serde(skip_serializing_if = "Option::is_none")]
        failure_cause: Option<ViolationCause>,
    },
}

#[derive(Serialize)]
#[serde(remote = "ReplayLifecycleEvent", tag = "event_type")]
enum ReplayUpdate {
    #[serde(rename = "replay_started")]
    Started {
        archive_path: PathBuf,
        archive_flow_id: String,
        archive_status: ArchiveStatus,
        archive_status_derivation: StatusDerivation,
        allow_incomplete: bool,
        source_stages: Vec<String>,
    },
    #[serde(rename = "replay_completed")]
    Completed {
        replayed_count: Count,
        skipped_count: Count,
        duration_ms: DurationMs,
        #[serde(skip_serializing_if = "Option::is_none")]
        synthesized_eof_kind: Option<EofKind>,
    },
    #[serde(rename = "resumed_live")]
    ResumedLive {
        archive_flow_id: String,
        replayed_count: Count,
        generation: u64,
    },
}

#[derive(Serialize)]
pub(super) enum BootstrapUpdate {
    #[serde(rename = "flow_bootstrap")]
    FlowBootstrap,
}

#[derive(Serialize)]
pub(super) enum MetricsUpdate {
    #[serde(rename = "metrics_ready")]
    Ready,
    #[serde(rename = "metrics_drain_requested")]
    DrainRequested,
    #[serde(rename = "metrics_drained")]
    Drained,
    #[serde(rename = "metrics_shutdown")]
    Shutdown,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum StreamErrorKind {
    InvalidLastEventId,
    JournalResumeNotFound,
    JournalOpenError,
    JournalReadError,
}

#[derive(Serialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub(super) enum StagePhaseUpdate<'a> {
    EnrichingEntered {
        generation: u64,
        ended_by: &'a [StageKey],
    },
    LiveEntered {
        generation: u64,
        ended_by: &'a [StageKey],
    },
    CatchUpCompleted,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum MiddlewareFact<'a> {
    Unit {
        unit: &'a str,
        #[serde(flatten)]
        surface: &'a ControlSurface,
        #[serde(flatten)]
        update: MiddlewareUpdate<'a>,
    },
    Edge(EdgeUpdate),
}

#[derive(Serialize)]
#[serde(tag = "middleware", rename_all = "snake_case")]
pub(super) enum MiddlewareUpdate<'a> {
    CircuitBreaker(CircuitBreakerUpdate<'a>),
    RateLimiter(RateLimiterUpdate<'a>),
    Retry(RetryUpdate),
}

#[derive(Serialize)]
#[serde(tag = "middleware", rename_all = "snake_case")]
pub(super) enum EdgeUpdate {
    Backpressure(BackpressureUpdate),
}

#[derive(Serialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub(super) enum BackpressureUpdate {
    StallDetected {
        #[serde(serialize_with = "display")]
        upstream: StageId,
        #[serde(serialize_with = "display")]
        downstream: StageId,
        window: u64,
        stall_timeout_ms: u64,
        elapsed_ms: u64,
        in_flight: u64,
    },
}

#[derive(Serialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub(super) enum RetryUpdate {
    Scheduled {
        next_attempt: u32,
        delay_ms: u64,
    },
    Succeeded {
        total_attempts: u32,
    },
    Exhausted {
        total_attempts: u32,
        reason: RetryStopReason,
    },
    StoppedNonRetryable {
        total_attempts: u32,
    },
}

#[derive(Serialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub(super) enum CircuitBreakerUpdate<'a> {
    StateChange {
        #[serde(skip_serializing_if = "Option::is_none")]
        state_from: Option<&'a str>,
        state_to: &'static str,
        context: CircuitTransition<'a>,
    },
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum CircuitTransition<'a> {
    Opened {
        cooldown_ms: u64,
        error_rate: f64,
        failure_count: u64,
        trigger: CircuitBreakerOpenTrigger,
        observed_calls: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        slow_call_rate: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        slow_call_count: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        last_error: Option<&'a str>,
    },
    Closed {
        success_count: u64,
        recovery_duration_ms: u64,
    },
    HalfOpen {
        test_request_count: u32,
    },
    StateChanged {
        timestamp: u64,
    },
}

#[derive(Serialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub(super) enum RateLimiterUpdate<'a> {
    ModeChange {
        mode_from: &'a str,
        mode_to: &'a str,
        limit_rate: f64,
    },
    WaitStarted {
        delay_ms: u64,
        current_rate: f64,
        limit_rate: f64,
    },
}

#[derive(Serialize)]
pub(super) struct MiddlewareSnapshot<'a> {
    pub timestamp_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector_clock: Option<&'a VectorClock>,
    pub middleware: Vec<StageMiddlewareSnapshot<'a>>,
}

#[derive(Serialize)]
pub(super) struct StageMiddlewareSnapshot<'a> {
    #[serde(serialize_with = "display")]
    pub stage_id: StageId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(flatten)]
    pub surface: ControlSurface,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<&'a CircuitBreakerSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limiter: Option<&'a RateLimiterSnapshot>,
}

#[derive(Clone, Default, Serialize)]
pub(super) struct CircuitBreakerSnapshot {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_updated_at_ms: Option<u64>,
}

#[derive(Clone, Default, Serialize)]
pub(super) struct RateLimiterSnapshot {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_updated_at_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CompositeStatusWireV1 {
    Waiting,
    Running,
    Completed,
    Cancelled,
    Failed,
    Invalid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct CompositeStatusPayloadV1 {
    pub schema_version: u32,
    pub message_type: &'static str,
    pub composite_id: String,
    pub status: CompositeStatusWireV1,
    /// Counts group status changes, allowing Studio to ignore older updates.
    pub revision: u64,
    pub as_of_event_id: Option<String>,
    pub timestamp_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Member role where the first failure occurred, such as `map`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// Studio needs the `stage_` prefix; StageId's default JSON encoding omits it.
fn display<T: std::fmt::Display, S: Serializer>(
    value: &T,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}
