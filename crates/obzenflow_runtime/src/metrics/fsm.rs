// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Metrics aggregator FSM types and state machine definition
//!
//! The metrics aggregator follows a simple lifecycle:
//! Initializing -> Running -> Draining -> Drained
//! Event processing happens directly without FSM state tracking

use obzenflow_core::event::chain_event::ChainPayload;
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::observability::{
    FlowLatency, MeasurementWindow, RuntimeObservability, TimingMeasurements,
};
use obzenflow_core::event::observability::{HttpPullMeasurements, HttpSurfaceRouteMetricsSnapshot};
use obzenflow_core::event::payloads::execution_payload::{
    CircuitBreakerFact, CircuitState, ExecutionPayload, RateLimiterFact,
};
use obzenflow_core::event::payloads::supervisor_transition::{
    SupervisorEventName, SupervisorStateName,
};
use obzenflow_core::event::provenance::{ControlAccounting, RetryAccounting, RuntimeProvenance};
use obzenflow_core::event::status::processing_status::ErrorKind;
use obzenflow_core::event::{SystemPayload, WriterId};
use obzenflow_core::id::{FlowId, StageId, SystemId};
use obzenflow_core::metrics::{
    BoundaryMetricsView, ContractMetricEdgeKey, ContractMetricsSnapshot, ControlSurface,
    ControlUnit, ControlUnitOwner, HistogramSnapshot, StageMetadata, WorkStatus,
};
use obzenflow_core::time::MetricsDuration;
use obzenflow_core::web::HttpMethod;
use obzenflow_core::{ChainEvent, EventId, EventType, Journal, JournalRecord, StageKey};
use obzenflow_fsm::{
    fsm, EventVariant, FsmAction, FsmContext, StateMachine, StateVariant, Transition,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::Arc;

/// The state announces achieved work only after its completion event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, StateVariant)]
pub enum MetricsAggregatorState {
    Created,
    Initializing,
    Starting,
    Running,
    Exporting,
    DrainingExport,
    Draining,
    Finalizing,
    Failing { error: String },
    Cancelling { reason: String },
    Drained { last_event_id: Option<EventId> },
    Failed { error: String },
    Cancelled { reason: String },
}
#[derive(Clone, Debug, EventVariant)]
pub enum MetricsAggregatorEvent {
    Initialize,
    InitializationCompleted,
    StartRunning,
    ExportMetrics,
    ExportCompleted,
    StartDraining,
    FlowTerminal,
    FinalizationCompleted,
    TerminationSettled,
    Cancel,
    Error(String),
}

impl From<&MetricsAggregatorState> for SupervisorStateName {
    fn from(state: &MetricsAggregatorState) -> Self {
        match state {
            MetricsAggregatorState::Created => Self::Created,
            MetricsAggregatorState::Initializing => Self::Initializing,
            MetricsAggregatorState::Starting => Self::Starting,
            MetricsAggregatorState::Running => Self::Running,
            MetricsAggregatorState::Exporting => Self::Exporting,
            MetricsAggregatorState::DrainingExport => Self::DrainingExport,
            MetricsAggregatorState::Draining => Self::Draining,
            MetricsAggregatorState::Finalizing => Self::Finalizing,
            MetricsAggregatorState::Failing { .. } => Self::Failing,
            MetricsAggregatorState::Cancelling { .. } => Self::Cancelling,
            MetricsAggregatorState::Drained { .. } => Self::Drained,
            MetricsAggregatorState::Failed { .. } => Self::Failed,
            MetricsAggregatorState::Cancelled { .. } => Self::Cancelled,
        }
    }
}

impl From<&MetricsAggregatorEvent> for SupervisorEventName {
    fn from(event: &MetricsAggregatorEvent) -> Self {
        match event {
            MetricsAggregatorEvent::Initialize => Self::Initialize,
            MetricsAggregatorEvent::InitializationCompleted => Self::InitializationCompleted,
            MetricsAggregatorEvent::StartRunning => Self::StartRunning,
            MetricsAggregatorEvent::ExportMetrics => Self::ExportMetrics,
            MetricsAggregatorEvent::ExportCompleted => Self::ExportCompleted,
            MetricsAggregatorEvent::StartDraining => Self::StartDraining,
            MetricsAggregatorEvent::FlowTerminal => Self::FlowTerminal,
            MetricsAggregatorEvent::FinalizationCompleted => Self::FinalizationCompleted,
            MetricsAggregatorEvent::TerminationSettled => Self::TerminationSettled,
            MetricsAggregatorEvent::Cancel => Self::Cancel,
            MetricsAggregatorEvent::Error(_) => Self::Error,
        }
    }
}

/// Durable journal rail from which a metrics event was read. Composite
/// boundary duration observes only committed data-journal facts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MetricsJournalKind {
    Data,
    Error,
}

/// Actions performed during transitions
#[derive(Clone, Debug)]
pub enum MetricsAggregatorAction {
    Host(crate::supervised_base::handler_supervised::SupervisorAction<MetricsAggregatorEvent>),
    StartReaders,
    BeginFinalRefresh,
    PublishReady,
    PublishShutdown,
    /// Initialize metrics collection
    Initialize,

    /// Apply selected current carriers, newest first, without counting occurrences.
    UpdateMetrics {
        events: Arc<[JournalRecord<ChainPayload>]>,
        journal_kind: MetricsJournalKind,
        journal_stage: StageId,
    },

    /// Export metrics snapshot
    ExportMetrics,

    /// Export the final snapshot and always record it.
    ExportFinalMetrics,

    /// Publish drain complete event to journal
    PublishDrainComplete {
        last_event_id: Option<EventId>,
    },
}

/// Context for the FSM - contains everything actions need to do their work
pub struct MetricsAggregatorResources {
    /// System journal for reporting
    pub system_journal: Arc<dyn Journal<obzenflow_core::event::SystemEvent>>,
    pub journals: super::builder::MetricsJournals,

    /// Stage data journals for committed-observation lookup.
    pub stage_data_journals: HashMap<StageId, Arc<dyn Journal<ChainEvent>>>,

    /// Stage error journals for committed-observation lookup.
    pub stage_error_journals: HashMap<StageId, Arc<dyn Journal<ChainEvent>>>,

    /// Flow-scoped backpressure registry for observability (FLOWIP-086k).
    pub backpressure_registry: Option<Arc<crate::backpressure::BackpressureRegistry>>,

    /// Whether to include error journals in metrics collection
    pub include_error_journals: bool,

    pub metrics_exporter: Arc<dyn obzenflow_core::metrics::MetricsSnapshotExporter>,
    pub metrics_store: MetricsStore,
    pub export_interval: std::time::Duration,
    pub system_id: SystemId,
    #[doc(hidden)]
    pub pipeline_writer: Option<WriterId>,
    pub stage_metadata: HashMap<StageId, StageMetadata>,
    /// Composite boundaries (FLOWIP-128a B4), built once from the subgraph
    /// registry; each export projects composite RED metrics from them.
    #[doc(hidden)]
    pub composite_boundaries: Vec<obzenflow_core::metrics::CompositeBoundary>,
    #[doc(hidden)]
    pub execution: Option<crate::execution::RuntimeExecution>,
}

/// The runner can lend all processing resources to an owned operation while
/// still accepting commands and exposing the FSM's assigned state.
pub struct MetricsAggregatorContext {
    pub(crate) resources: Option<MetricsAggregatorResources>,
}
impl From<MetricsAggregatorResources> for MetricsAggregatorContext {
    fn from(resources: MetricsAggregatorResources) -> Self {
        Self {
            resources: Some(resources),
        }
    }
}
impl std::ops::Deref for MetricsAggregatorContext {
    type Target = MetricsAggregatorResources;
    fn deref(&self) -> &Self::Target {
        self.resources
            .as_ref()
            .expect("metrics resources are owned by the current operation")
    }
}
impl std::ops::DerefMut for MetricsAggregatorContext {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.resources
            .as_mut()
            .expect("metrics resources are owned by the current operation")
    }
}

fn fold_control_state(
    store: &mut MetricsStore,
    stage_id: StageId,
    envelope: &JournalRecord<ChainPayload>,
) {
    use super::control_fold::ObservedState;
    fn observed<S>(envelope: &JournalRecord<ChainPayload>, state: S) -> ObservedState<S> {
        ObservedState {
            state,
            event_time: envelope.envelope.provenance.event.processing.event_time,
            writer: envelope.causal_coordinate(),
            sequence: envelope.local_sequence(),
        }
    }
    let event = &envelope.envelope.provenance.event;
    let stage_name = Some(event.flow_context.stage_name.as_str());
    match &envelope.payload {
        ChainPayload::Execution(ExecutionPayload::CircuitBreaker(fact)) => {
            let state = match fact {
                CircuitBreakerFact::Opened { .. } => Some(CircuitState::Open),
                CircuitBreakerFact::Closed { .. } => Some(CircuitState::Closed),
                CircuitBreakerFact::HalfOpen { .. } => Some(CircuitState::HalfOpen),
                CircuitBreakerFact::StateChanged { to_state, .. } => Some(*to_state),
                CircuitBreakerFact::Rejected { .. } | CircuitBreakerFact::AttemptSettled { .. } => {
                    None
                }
            };
            if let Some(state) = state {
                let unit = ControlUnit::of_fact(stage_id, stage_name, fact.unit(), fact.surface());
                store
                    .control
                    .observe_transition(unit, observed(envelope, state));
            }
        }
        ChainPayload::Execution(ExecutionPayload::RateLimiter(
            fact @ RateLimiterFact::ModeChange { mode_to, .. },
        )) => {
            let unit = ControlUnit::of_fact(stage_id, stage_name, fact.unit(), fact.surface());
            store
                .control
                .observe_mode(unit, observed(envelope, *mode_to));
        }
        _ => {}
    }
}

/// Simple metrics storage
#[derive(Default)]
#[doc(hidden)]
pub struct MetricsStore {
    pub(crate) observations: Arc<super::observations::ObservationRegistry>,
    pub(crate) last_export_completed: Option<tokio::time::Instant>,
    pub(crate) next_export_at: Option<tokio::time::Instant>,
    pub(crate) throughput: super::throughput::ThroughputSampler,
    pub(crate) buffer: Arc<super::buffer::MetricsBuffer>,
    pub stage_metrics: std::collections::HashMap<StageId, StageMetrics>,
    /// The authored composite of each composite member stage.
    pub composite_members: HashMap<StageId, StageKey>,
    pub last_event_id: Option<EventId>,
    pub first_event_time: Option<std::time::Instant>,
    pub last_event_time: Option<std::time::Instant>,
    pub total_events_processed: u64,

    /// Per-stage vector clock watermark (FLOWIP-059c)
    /// Highest selected own-writer carrier from the data journal. This is a
    /// freshness position, not evidence of complete physical coverage.
    pub stage_vector_clocks: HashMap<StageId, u64>,
    pub causal_watermark: obzenflow_core::event::vector_clock::VectorClock,
    /// Watermark of the last snapshot record written.
    pub recorded_watermark: obzenflow_core::event::vector_clock::VectorClock,

    /// Per-system vector clock watermark (FLOWIP-059c).
    ///
    /// Tracks the highest writer sequence observed for each system writer in the system journal.
    /// We intentionally track only `WriterId::System` clocks to avoid confusing stage-journal
    /// freshness with system-journal stage lifecycle events (separate clock domains).
    pub system_vector_clocks: HashMap<SystemId, u64>,

    pub(crate) control: super::control_fold::ControlFold,
    pub(crate) reproduced_transition: crate::execution::ReproducedTransition,

    // Contract metrics accumulation (FLOWIP-059a)
    pub contract_metrics: ContractMetricsSnapshot,

    // Hosted web surface metrics (FLOWIP-093a)
    pub http_surface_metrics:
        HashMap<(String, HttpMethod, String, String), HttpSurfaceRouteMetricsSnapshot>,

    // HTTP pull telemetry (FLOWIP-084e)
    pub http_pull_metrics: HashMap<StageId, HttpPullMeasurements>,
    pub source_remaining: HashMap<StageId, u64>,

    // AI chunking telemetry (FLOWIP-086z)
    pub ai_chunking_metrics: HashMap<StageId, obzenflow_core::metrics::AiChunkingMetricsSnapshot>,

    // System event tracking (FLOWIP-059b - essential events only)
    // Retained current states: (StageId, state_name) -> true
    pub stage_lifecycle_states: HashMap<(StageId, String), bool>,
    pub pipeline_state: String,
}

#[derive(Clone, Default)]
pub struct StageMetrics {
    pub errors_by_kind: HashMap<ErrorKind, u64>,
    pub control_by_unit: HashMap<ControlSurface, ControlAccounting>,
    // Runtime context metrics (FLOWIP-056c / FLOWIP-059 Phase 6)
    pub last_in_flight: Option<u32>,
    pub last_failures_total: Option<u64>,
    // Join-only gauge (Live join): number of reference events processed since the last stream event.
    pub join_reference_since_last_stream: Option<u64>,
    // Wide-event snapshot counters (Phase 6)
    pub latest_events_processed_total: Option<u64>,
    pub latest_events_accumulated_total: Option<u64>,
    pub latest_events_emitted_total: Option<u64>,
    /// Cumulative committed Data outputs by exact event type.
    pub latest_data_outputs_by_event_type: HashMap<obzenflow_core::EventDescriptor, u64>,
    /// Cumulative admitted Data inputs by physical upstream and exact type.
    pub latest_data_inputs_by_upstream_event_type:
        HashMap<(StageId, obzenflow_core::EventDescriptor), u64>,
    pub latest_errors_total: Option<u64>,
    pub event_loops_total: Option<u64>,
    pub event_loops_with_work_total: Option<u64>,
    pub timing: Option<TimingMeasurements>,
    pub latency: Option<FlowLatency>,
    // Stage-specific timing for accurate rate calculation
    pub first_event_time: Option<std::time::Instant>,
    pub last_event_time: Option<std::time::Instant>,
}

impl StageMetrics {
    pub(super) fn merge_runtime_measurements(&mut self, runtime: &RuntimeObservability) {
        if let Some(in_flight) = runtime.in_flight {
            self.last_in_flight = Some(in_flight);
        }
        if let Some(join_reference_since_last_stream) = runtime.join_reference_since_last_stream {
            self.join_reference_since_last_stream = Some(join_reference_since_last_stream);
        }
        if let Some(event_loops_total) = runtime.event_loops_total {
            self.event_loops_total = Some(event_loops_total);
        }
        if let Some(event_loops_with_work_total) = runtime.event_loops_with_work_total {
            self.event_loops_with_work_total = Some(event_loops_with_work_total);
        }
    }

    pub(super) fn merge_populations(&mut self, runtime: &RuntimeObservability) {
        if let Some(timing) = runtime.timing.as_ref().filter(|timing| timing.is_valid()) {
            self.timing = Some(timing.clone());
        }
        if let Some(latency) = runtime
            .latency
            .as_ref()
            .filter(|latency| latency.is_valid())
        {
            self.latency = Some(latency.clone());
        }
    }

    pub(super) fn seed_populations(&mut self, window: MeasurementWindow, ends_journeys: bool) {
        self.timing = Some(TimingMeasurements {
            success: Default::default(),
            error: None,
            window,
        });
        self.latency = ends_journeys.then_some(FlowLatency {
            success: Default::default(),
            error: None,
            window,
        });
    }

    pub(super) fn processing_time_count(&self) -> Option<u64> {
        self.timing.as_ref().map(|timing| {
            timing
                .success
                .processing_time_count
                .saturating_add(timing.error.map_or(0, |error| error.processing_time_count))
        })
    }

    pub(super) fn processing_time_sum_nanos(&self) -> Option<u64> {
        self.timing.as_ref().map(|timing| {
            timing.success.processing_time_sum_nanos.saturating_add(
                timing
                    .error
                    .map_or(0, |error| error.processing_time_sum_nanos),
            )
        })
    }

    /// Merge protected accounting with cumulative maxima so repeated evidence,
    /// cross-journal ordering, and replay remain stable.
    pub(super) fn merge_runtime_context(&mut self, runtime_ctx: &RuntimeProvenance) {
        self.merge_accounting(&runtime_ctx.accounting);
    }

    pub(super) fn merge_accounting(
        &mut self,
        accounting: &obzenflow_core::event::provenance::ExecutionAccounting,
    ) {
        self.last_failures_total = Some(
            self.last_failures_total
                .unwrap_or(0)
                .max(accounting.failures_total),
        );
        self.latest_events_processed_total = Some(
            self.latest_events_processed_total
                .unwrap_or(0)
                .max(accounting.events_processed_total),
        );
        self.latest_events_accumulated_total = Some(
            self.latest_events_accumulated_total
                .unwrap_or(0)
                .max(accounting.events_accumulated_total),
        );
        self.latest_events_emitted_total = Some(
            self.latest_events_emitted_total
                .unwrap_or(0)
                .max(accounting.events_emitted_total),
        );
        self.latest_errors_total = Some(
            self.latest_errors_total
                .unwrap_or(0)
                .max(accounting.errors_total),
        );
        for (kind, count) in &accounting.errors_by_kind {
            let current = self.errors_by_kind.entry(kind.clone()).or_insert(0);
            *current = (*current).max(*count);
        }
        for counts in &accounting.control_by_unit {
            let retained = self
                .control_by_unit
                .entry(counts.surface.clone())
                .or_insert_with(|| ControlAccounting::new(counts.surface.clone()));
            merge_control_maxima(retained, counts);
        }
        for count in &accounting.data_outputs_by_event_type {
            let current = self
                .latest_data_outputs_by_event_type
                .entry(obzenflow_core::EventDescriptor {
                    event_kind: count.event_kind,
                    event_type: count.event_type.clone(),
                    payload_schema_version: count.payload_schema_version,
                })
                .or_insert(0);
            *current = (*current).max(count.total);
        }
        for count in &accounting.data_inputs_by_upstream_event_type {
            let current = self
                .latest_data_inputs_by_upstream_event_type
                .entry((
                    count.upstream,
                    obzenflow_core::EventDescriptor {
                        event_kind: count.event_kind,
                        event_type: count.event_type.clone(),
                        payload_schema_version: count.payload_schema_version,
                    },
                ))
                .or_insert(0);
            *current = (*current).max(count.total);
        }
    }
}

fn merge_control_maxima(retained: &mut ControlAccounting, counts: &ControlAccounting) {
    let retry = &mut retained.retry;
    retry.scheduled_total = retry.scheduled_total.max(counts.retry.scheduled_total);
    retry.backoff_ms_total = retry.backoff_ms_total.max(counts.retry.backoff_ms_total);
    for (outcome, total) in &counts.retry.calls_by_outcome {
        let current = retry.calls_by_outcome.entry(*outcome).or_insert(0);
        *current = (*current).max(*total);
    }
    let breaker = &mut retained.circuit_breaker;
    breaker.opened_total = breaker
        .opened_total
        .max(counts.circuit_breaker.opened_total);
    breaker.slow_total = breaker.slow_total.max(counts.circuit_breaker.slow_total);
    for (health, total) in &counts.circuit_breaker.calls_by_health {
        let current = breaker.calls_by_health.entry(*health).or_insert(0);
        *current = (*current).max(*total);
    }
    let limiter = &mut retained.rate_limiter;
    limiter.delayed_total = limiter.delayed_total.max(counts.rate_limiter.delayed_total);
    limiter.delay_ms_total = limiter
        .delay_ms_total
        .max(counts.rate_limiter.delay_ms_total);
}

impl BoundaryMetricsView for MetricsStore {
    fn data_inputs(&self, member: StageId, upstream: StageId, event_type: &EventType) -> u64 {
        self.stage_metrics
            .get(&member)
            .and_then(|metrics| {
                metrics
                    .latest_data_inputs_by_upstream_event_type
                    .iter()
                    .filter(|((source, descriptor), _)| {
                        *source == upstream && descriptor.event_type == *event_type
                    })
                    .map(|(_, count)| *count)
                    .reduce(u64::saturating_add)
            })
            .unwrap_or(0)
    }

    fn data_outputs(&self, member: StageId, event_type: &EventType) -> u64 {
        self.stage_metrics
            .get(&member)
            .and_then(|metrics| {
                metrics
                    .latest_data_outputs_by_event_type
                    .iter()
                    .filter(|(descriptor, _)| descriptor.event_type == *event_type)
                    .map(|(_, count)| *count)
                    .reduce(u64::saturating_add)
            })
            .unwrap_or(0)
    }

    fn errors(&self, member: StageId) -> u64 {
        self.stage_metrics
            .get(&member)
            .and_then(|metrics| metrics.latest_errors_total)
            .unwrap_or(0)
    }
}

impl MetricsAggregatorContext {
    pub(crate) async fn new(
        inputs: crate::metrics::inputs::MetricsInputs,
        system_journal: Arc<dyn Journal<obzenflow_core::event::SystemEvent>>,
        journals: super::builder::MetricsJournals,
        metrics_exporter: Arc<dyn obzenflow_core::metrics::MetricsSnapshotExporter>,
        export_interval: std::time::Duration,
        stage_metadata: HashMap<StageId, StageMetadata>,
        composite_boundaries: Vec<obzenflow_core::metrics::CompositeBoundary>,
    ) -> Result<Self, String> {
        let system_id = journals.system_id;
        let metrics_store = MetricsStore {
            observations: inputs.observations.clone(),
            throughput: super::throughput::ThroughputSampler::new(inputs.execution.as_ref().map(
                |(flow, execution)| {
                    inputs.observations.capture_owner(
                        super::observations::scope(execution, *flow),
                        system_id.into(),
                        execution.clone(),
                    )
                },
            )),
            reproduced_transition: inputs.execution.as_ref().map_or(
                crate::execution::ReproducedTransition::Skip,
                |(_, execution)| execution.reproduced_transition(),
            ),
            ..MetricsStore::default()
        };
        // Build maps of journals for tail-read helpers used during export.
        let stage_data_journals: HashMap<StageId, Arc<dyn Journal<ChainEvent>>> = inputs
            .stage_data_journals
            .iter()
            .map(|(id, journal)| (*id, journal.clone()))
            .collect();
        let stage_error_journals: HashMap<StageId, Arc<dyn Journal<ChainEvent>>> = inputs
            .error_journals
            .iter()
            .map(|(id, journal)| (*id, journal.clone()))
            .collect();

        let context = MetricsAggregatorResources {
            system_journal,
            journals,
            stage_data_journals,
            stage_error_journals,
            backpressure_registry: inputs.backpressure_registry.clone(),
            include_error_journals: true, // Default to true per FLOWIP-082g
            metrics_exporter,
            metrics_store,
            export_interval,
            system_id,
            pipeline_writer: None,
            stage_metadata,
            composite_boundaries,
            execution: inputs
                .execution
                .as_ref()
                .map(|(_, execution)| execution.clone()),
        };

        Ok(context.into())
    }
}

impl FsmContext for MetricsAggregatorContext {}

impl MetricsAggregatorResources {
    fn refresh_measurements(&mut self) {
        self.metrics_store
            .refresh_measurements(&self.stage_metadata);
    }

    async fn publish_snapshot(
        &mut self,
        now: tokio::time::Instant,
    ) -> Result<(), obzenflow_fsm::FsmError> {
        self.metrics_store.throughput.sample(
            &self.metrics_store.observations,
            &self.stage_metadata,
            now,
        );
        let buffer_snapshot = self.metrics_store.buffer.snapshot();
        for ((stage, kind), records) in buffer_snapshot.stage_records {
            MetricsAggregatorAction::UpdateMetrics {
                events: records,
                journal_kind: kind,
                journal_stage: stage,
            }
            .execute_resources(self)
            .await?;
        }
        let oldest_first = buffer_snapshot.system_records.iter().rev();
        for record in oldest_first {
            self.fold_system_record(record)?;
        }
        self.refresh_measurements();
        self.metrics_exporter
            .publish_app_snapshot(self.build_app_metrics_snapshot());
        Ok(())
    }

    async fn record_snapshot(&mut self) -> Result<(), obzenflow_fsm::FsmError> {
        let watermark = self.metrics_store.causal_watermark.clone();
        let export_event = obzenflow_core::event::SystemEvent::new(
            WriterId::from(self.system_id),
            SystemPayload::MetricsCoordination(
                obzenflow_core::event::MetricsCoordinationEvent::Exported {
                    watermark: watermark.clone(),
                },
            ),
        );
        crate::supervised_base::publication::append(
            &self.journals.export,
            export_event,
            Default::default(),
        )
        .await
        .map_err(|error| obzenflow_fsm::FsmError::HandlerError(error.to_string()))?;
        self.metrics_store.recorded_watermark = watermark;
        Ok(())
    }

    fn schedule_next_export(&mut self, export_started: tokio::time::Instant) {
        let completed = tokio::time::Instant::now();
        let due = self.metrics_store.next_export_at.unwrap_or(export_started);
        let remainder = completed.duration_since(due).as_nanos() % self.export_interval.as_nanos();
        let until_next = self.export_interval
            - std::time::Duration::new(
                (remainder / 1_000_000_000) as u64,
                (remainder % 1_000_000_000) as u32,
            );
        self.metrics_store.next_export_at = Some(if due > completed {
            due
        } else {
            completed + until_next
        });
        self.metrics_store.last_export_completed = Some(completed);
        tracing::debug!(
            export_elapsed_us = completed.duration_since(export_started).as_micros(),
            "Metrics export completed"
        );
    }

    /// Build an `AppMetricsSnapshot` from the current in-memory `metrics_store`.
    ///
    /// This logic was originally inlined in the `ExportMetrics` action and has
    /// been refactored for reuse. It assumes that any tail-read refresh has
    /// already been applied to `metrics_store`.
    pub(crate) fn build_app_metrics_snapshot(&self) -> obzenflow_core::metrics::AppMetricsSnapshot {
        let store = &self.metrics_store;
        let mut snapshot = obzenflow_core::metrics::AppMetricsSnapshot::default();

        tracing::debug!(
            "Exporting metrics: {} stage entries",
            store.stage_metrics.len()
        );

        // Flow-level aggregates derived from per-stage snapshots
        let mut flow_events_in_total: u64 = 0;
        let mut flow_events_out_total: u64 = 0;
        let mut flow_errors_total_snapshot: u64 = 0;
        let mut total_events_processed_snapshot: u64 = 0;
        let mut total_event_loops = Some(0u64);
        let mut total_event_loops_with_work = Some(0u64);

        // Convert stage metrics to snapshot format
        for (stage_id, metrics) in &store.stage_metrics {
            // Prefer wide-event snapshot counters when available
            let stage_events_processed_total = metrics.latest_events_processed_total.unwrap_or(0);
            if let Some(events_processed_total) = metrics.latest_events_processed_total {
                snapshot
                    .event_counts
                    .insert(*stage_id, events_processed_total);
            }

            if let Some(events_accumulated_total) = metrics.latest_events_accumulated_total {
                snapshot
                    .events_accumulated_total
                    .insert(*stage_id, events_accumulated_total);
            }

            if let Some(events_emitted_total) = metrics.latest_events_emitted_total {
                snapshot
                    .events_emitted_total
                    .insert(*stage_id, events_emitted_total);
            }

            if let Some(join_reference_since_last_stream) = metrics.join_reference_since_last_stream
            {
                if let Some(metadata) = self.stage_metadata.get(stage_id) {
                    if metadata.stage_type == StageType::Join {
                        snapshot
                            .join_reference_since_last_stream
                            .insert(*stage_id, join_reference_since_last_stream);
                    }
                }
            }

            // Use wide-event snapshot errors_total as authoritative.
            let stage_errors_total = metrics.latest_errors_total.unwrap_or(0);
            if let Some(errors_total) = metrics.latest_errors_total {
                snapshot.error_counts.insert(*stage_id, errors_total);
            }

            if !metrics.errors_by_kind.is_empty() && stage_errors_total > 0 {
                snapshot
                    .error_counts_by_kind
                    .insert(*stage_id, metrics.errors_by_kind.clone());
            }

            if let Some(timing) = &metrics.timing {
                for (status, population) in [
                    (WorkStatus::Success, Some(timing.success)),
                    (WorkStatus::Error, timing.error),
                ] {
                    if let Some(population) = population {
                        snapshot.processing_times.insert(
                            (*stage_id, status),
                            HistogramSnapshot::counted(
                                population.processing_time_count,
                                population.processing_time_sum_nanos,
                                &population.processing_time_buckets,
                            ),
                        );
                    }
                }
            }
            if let Some(latency) = &metrics.latency {
                for (status, population) in [
                    (WorkStatus::Success, Some(latency.success)),
                    (WorkStatus::Error, latency.error),
                ] {
                    if let Some(population) = population {
                        snapshot.flow_latency_seconds.insert(
                            (*stage_id, status),
                            HistogramSnapshot::counted(
                                population.flow_latency_count,
                                population.flow_latency_sum_nanos,
                                &population.flow_latency_buckets,
                            ),
                        );
                    }
                }
            }

            // Add runtime context metrics if available (FLOWIP-056c)
            if let Some(in_flight) = metrics.last_in_flight {
                snapshot.in_flight.insert(*stage_id, in_flight as f64);
            }

            if let Some(failures_total) = metrics.last_failures_total {
                snapshot.failures_total.insert(*stage_id, failures_total);
            }

            if let Some(event_loops_total) = metrics.event_loops_total {
                snapshot
                    .event_loops_total
                    .insert(*stage_id, event_loops_total);
            }
            if let Some(event_loops_with_work_total) = metrics.event_loops_with_work_total {
                snapshot
                    .event_loops_with_work_total
                    .insert(*stage_id, event_loops_with_work_total);
            }

            // Aggregate flow-level metrics from snapshots
            total_events_processed_snapshot =
                total_events_processed_snapshot.saturating_add(stage_events_processed_total);

            flow_errors_total_snapshot =
                flow_errors_total_snapshot.saturating_add(stage_errors_total);

            total_event_loops = total_event_loops
                .zip(metrics.event_loops_total)
                .map(|(flow_total, stage_total)| flow_total.saturating_add(stage_total));
            total_event_loops_with_work = total_event_loops_with_work
                .zip(metrics.event_loops_with_work_total)
                .map(|(flow_total, stage_total)| flow_total.saturating_add(stage_total));

            if let Some(metadata) = self.stage_metadata.get(stage_id) {
                match metadata.stage_type {
                    obzenflow_core::event::context::StageType::FiniteSource
                    | obzenflow_core::event::context::StageType::InfiniteSource => {
                        flow_events_in_total =
                            flow_events_in_total.saturating_add(stage_events_processed_total);
                    }
                    obzenflow_core::event::context::StageType::Sink => {
                        flow_events_out_total =
                            flow_events_out_total.saturating_add(stage_events_processed_total);
                    }
                    _ => {}
                }
            }

            tracing::debug!(
                "Exported metrics for {:?}: events={}, errors_total_snapshot={}",
                stage_id,
                stage_events_processed_total,
                stage_errors_total
            );
        }

        // Add flow-level metrics
        if let (Some(first_time), Some(last_time)) = (store.first_event_time, store.last_event_time)
        {
            let flow_duration = last_time.duration_since(first_time);
            let flow_metrics = obzenflow_core::metrics::FlowMetricsSnapshot {
                flow_duration: MetricsDuration::from(flow_duration),
                total_events_processed: total_events_processed_snapshot,
                events_in: flow_events_in_total,
                events_out: flow_events_out_total,
                errors_total: flow_errors_total_snapshot,
                event_loops_total: total_event_loops,
                event_loops_with_work_total: total_event_loops_with_work,
            };
            snapshot.flow_metrics = Some(flow_metrics);
        }

        // Add stage metadata
        snapshot.stage_metadata = self.stage_metadata.clone();
        if let Some(execution) = &self.execution {
            snapshot.stage_heartbeat_policy = self
                .stage_metadata
                .keys()
                .map(|stage_id| (*stage_id, execution.heartbeat_policy_for(*stage_id)))
                .collect();
        }
        snapshot.throughput = store.throughput.latest.clone();
        snapshot.observation_export_interval = Some(self.export_interval);

        let control_counts = store.control_counts_by_unit();
        store.control.publish(&control_counts, &mut snapshot);
        snapshot.retry_metrics = store.retry_by_stage();

        // FLOWIP-086k: Backpressure metrics (registry snapshot, not event-derived).
        snapshot.backpressure_bypass_enabled =
            crate::backpressure::BackpressureWriter::is_bypass_enabled();
        if let Some(registry) = &self.backpressure_registry {
            let bp = registry.metrics_snapshot();

            snapshot.backpressure_window = bp.edge_window;
            snapshot.backpressure_in_flight = bp.edge_in_flight;
            snapshot.backpressure_credits = bp.edge_credits;
            snapshot.backpressure_hold_renewals_total = bp.edge_hold_renewals;

            snapshot.backpressure_blocked = bp
                .stage_blocked
                .into_iter()
                .map(|(stage_id, blocked)| (stage_id, if blocked { 1.0 } else { 0.0 }))
                .collect();
            snapshot.backpressure_min_reader_seq = bp.stage_min_reader_seq;
            snapshot.backpressure_writer_seq = bp.stage_writer_seq;
            snapshot.backpressure_wait_seconds_total = bp
                .stage_wait_nanos_total
                .into_iter()
                .map(|(stage_id, nanos)| (stage_id, nanos as f64 / 1_000_000_000.0))
                .collect();
        }

        // FLOWIP-059a: Contract metrics
        snapshot.contract_metrics = store.contract_metrics.clone();

        // FLOWIP-093a: Generic hosted web surface metrics (system events)
        let mut http_surface_metrics: Vec<_> =
            store.http_surface_metrics.values().cloned().collect();
        http_surface_metrics.sort_by(|a, b| {
            (
                a.surface_name.as_str(),
                a.path.as_str(),
                a.method.as_str(),
                a.status_class.as_str(),
            )
                .cmp(&(
                    b.surface_name.as_str(),
                    b.path.as_str(),
                    b.method.as_str(),
                    b.status_class.as_str(),
                ))
        });
        snapshot.http_surface_metrics = http_surface_metrics;

        // FLOWIP-084e: HTTP pull telemetry (wide events)
        snapshot.http_pull_metrics = store.http_pull_metrics.clone();
        snapshot.source_remaining = store.source_remaining.clone();

        // FLOWIP-086z: AI chunking telemetry (wide events)
        snapshot.ai_chunking_metrics = store.ai_chunking_metrics.clone();

        // FLOWIP-059b: Add lifecycle states
        snapshot.stage_lifecycle_states = store.stage_lifecycle_states.clone();
        snapshot.pipeline_state = store.pipeline_state.clone();

        // Add stage timestamps for rate calculation
        let now = std::time::Instant::now();
        let now_utc = chrono::Utc::now();

        for (stage_id, metrics) in &store.stage_metrics {
            if let Some(first_time) = metrics.first_event_time {
                let elapsed_since_first = now.duration_since(first_time);
                let first_datetime =
                    now_utc - chrono::Duration::from_std(elapsed_since_first).unwrap_or_default();
                snapshot
                    .stage_first_event_time
                    .insert(*stage_id, first_datetime);
            }
            if let Some(last_time) = metrics.last_event_time {
                let elapsed_since_last = now.duration_since(last_time);
                let last_datetime =
                    now_utc - chrono::Duration::from_std(elapsed_since_last).unwrap_or_default();
                snapshot
                    .stage_last_event_time
                    .insert(*stage_id, last_datetime);
            }

            if let Some(seq) = store.stage_vector_clocks.get(stage_id) {
                snapshot.stage_vector_clocks.insert(*stage_id, *seq);
            }
        }

        // FLOWIP-128a B3: project logical traffic from exact named graph-cut
        // edges and typed wide-event counters. Output fan-out never multiplies
        // the authored fact count.
        use obzenflow_core::metrics::{CompositeBoundaryTraffic, CompositeMemberHealth};
        snapshot.composite_boundary_traffic = self
            .composite_boundaries
            .iter()
            .flat_map(|boundary| CompositeBoundaryTraffic::project(boundary, store))
            .collect();
        snapshot.composite_boundary_traffic.sort_by(|left, right| {
            (
                left.composite.as_str(),
                left.direction.as_str(),
                left.name.as_str(),
            )
                .cmp(&(
                    right.composite.as_str(),
                    right.direction.as_str(),
                    right.name.as_str(),
                ))
        });
        snapshot.composite_member_health = self
            .composite_boundaries
            .iter()
            .map(|boundary| CompositeMemberHealth::project(boundary, store))
            .collect();
        snapshot
            .composite_member_health
            .sort_by(|left, right| left.composite.cmp(&right.composite));

        // FLOWIP-128a B5: re-key the boundary members' contract facts to the
        // composite boundary. Pure relabel of the contract_metrics set just
        // built; reporting projections render these as composite contract families.
        use obzenflow_core::metrics::CompositeContract;
        snapshot.composite_contracts = self
            .composite_boundaries
            .iter()
            .flat_map(|b| CompositeContract::project(b, &snapshot.contract_metrics))
            .collect();
        snapshot.composite_contracts.sort_by(|left, right| {
            (
                left.composite.as_str(),
                left.direction.as_str(),
                left.name.as_str(),
                left.peer,
                left.selected_event_type.as_ref(),
                left.feed_role.map(|role| role.as_str()),
            )
                .cmp(&(
                    right.composite.as_str(),
                    right.direction.as_str(),
                    right.name.as_str(),
                    right.peer,
                    right.selected_event_type.as_ref(),
                    right.feed_role.map(|role| role.as_str()),
                ))
        });

        snapshot
    }
}

impl MetricsStore {
    pub(crate) fn seed_populations(
        &mut self,
        stages: impl IntoIterator<Item = StageId>,
        journey_ends: &BTreeSet<StageId>,
    ) {
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let window = MeasurementWindow {
            started_at_ms: now_ms,
            ended_at_ms: now_ms,
        };
        for stage in stages {
            self.stage_metrics
                .entry(stage)
                .or_default()
                .seed_populations(window, journey_ends.contains(&stage));
        }
    }

    pub(crate) fn seed_control_units(&mut self, units: super::control_fold::SeededUnits) {
        self.control.seed(units);
    }

    fn control_owner(&self, stage: StageId) -> ControlUnitOwner {
        self.composite_members
            .get(&stage)
            .map_or(ControlUnitOwner::Stage(stage), |composite| {
                ControlUnitOwner::Composite(composite.clone())
            })
    }

    pub(crate) fn control_counts_by_unit(
        &self,
    ) -> HashMap<ControlUnit, super::control_fold::UnitCounts> {
        let mut units: HashMap<ControlUnit, super::control_fold::UnitCounts> = HashMap::new();
        for (stage, metrics) in &self.stage_metrics {
            let owner = self.control_owner(*stage);
            for (surface, counts) in &metrics.control_by_unit {
                let unit = units
                    .entry(ControlUnit::new(owner.clone(), surface.clone()))
                    .or_default();
                unit.circuit_breaker.add_counts(&counts.circuit_breaker);
                unit.rate_limiter.add_counts(&counts.rate_limiter);
            }
        }
        units
    }

    pub(crate) fn retry_by_stage(&self) -> HashMap<(ControlUnit, StageId), RetryAccounting> {
        let mut retry: HashMap<(ControlUnit, StageId), RetryAccounting> = HashMap::new();
        for (stage, metrics) in &self.stage_metrics {
            let owner = self.control_owner(*stage);
            for (surface, counts) in &metrics.control_by_unit {
                if !counts.retry.is_empty() {
                    retry.insert(
                        (ControlUnit::new(owner.clone(), surface.clone()), *stage),
                        counts.retry.clone(),
                    );
                }
            }
        }
        for seeded in self.control.seeded_retries() {
            retry.entry(seeded.clone()).or_default();
        }
        retry
    }

    fn retain_accounting(
        &mut self,
        stage: StageId,
        accounting: &obzenflow_core::event::provenance::ExecutionAccounting,
    ) {
        let metrics = self.stage_metrics.entry(stage).or_default();
        let changed = metrics
            .latest_events_processed_total
            .is_none_or(|previous_total| accounting.events_processed_total > previous_total)
            || metrics
                .latest_events_emitted_total
                .is_none_or(|previous_total| accounting.events_emitted_total > previous_total)
            || metrics
                .latest_events_accumulated_total
                .is_none_or(|previous_total| accounting.events_accumulated_total > previous_total)
            || metrics
                .latest_errors_total
                .is_none_or(|previous_total| accounting.errors_total > previous_total);
        metrics.merge_accounting(accounting);
        if changed {
            // Times describe changes observed by this live view. Re-exporting
            // an unchanged slot must not manufacture fresh activity.
            let now = std::time::Instant::now();
            metrics.first_event_time.get_or_insert(now);
            metrics.last_event_time = Some(now);
            self.first_event_time.get_or_insert(now);
            self.last_event_time = Some(now);
        }
    }

    /// Reconcile per-stage terminal state from the pipeline aggregate barrier.
    ///
    /// `PipelineLifecycle::AllStagesCompleted` is written only after the pipeline
    /// supervisor has observed every stage completion. The metrics aggregator has
    /// an independent system-journal reader, so this aggregate event is the
    /// authoritative fallback when it misses an individual stage completion.
    pub fn mark_known_stages_completed<I>(&mut self, stage_ids: I)
    where
        I: IntoIterator<Item = StageId>,
    {
        for stage_id in stage_ids {
            let has_terminal_state = self
                .stage_lifecycle_states
                .get(&(stage_id, "completed".to_string()))
                .copied()
                .unwrap_or(false)
                || self
                    .stage_lifecycle_states
                    .get(&(stage_id, "failed".to_string()))
                    .copied()
                    .unwrap_or(false)
                || self
                    .stage_lifecycle_states
                    .get(&(stage_id, "cancelled".to_string()))
                    .copied()
                    .unwrap_or(false);

            if !has_terminal_state {
                self.stage_lifecycle_states
                    .retain(|(stage, _), _| *stage != stage_id);
                self.stage_lifecycle_states
                    .insert((stage_id, "completed".to_string()), true);
            }
        }
    }

    /// Returns true when every known stage has reached a terminal lifecycle
    /// state (completed, failed, or cancelled) according to system.events.
    pub fn all_stages_terminal(&self, stage_metadata: &HashMap<StageId, StageMetadata>) -> bool {
        stage_metadata.keys().all(|stage_id| {
            self.stage_lifecycle_states
                .get(&(*stage_id, "completed".to_string()))
                .copied()
                .unwrap_or(false)
                || self
                    .stage_lifecycle_states
                    .get(&(*stage_id, "failed".to_string()))
                    .copied()
                    .unwrap_or(false)
                || self
                    .stage_lifecycle_states
                    .get(&(*stage_id, "cancelled".to_string()))
                    .copied()
                    .unwrap_or(false)
        })
    }

    /// Returns true when the pipeline has reached a terminal lifecycle state.
    pub fn pipeline_terminal(&self) -> bool {
        matches!(
            self.pipeline_state.as_str(),
            "completed" | "failed" | "cancelled" | "not_started"
        )
    }

    fn refresh_measurements(&mut self, stage_metadata: &HashMap<StageId, StageMetadata>) {
        use obzenflow_core::event::observability::{ObservationRecord, ObservationSource};
        let active_scope = self.observations.active_scope();
        for packet in self.observations.snapshot() {
            for record in &packet.records {
                if let ObservationRecord::HttpSurface { snapshot } = record {
                    for route in &snapshot.routes {
                        let key = (
                            route.surface_name.clone(),
                            route.method,
                            route.path.clone(),
                            route.status_class.clone(),
                        );
                        self.http_surface_metrics.insert(key, route.clone());
                    }
                }
            }
            let Some(stage_id) = packet.capture.observer.as_stage().copied() else {
                continue;
            };
            if let Some(runtime) = &packet.runtime {
                let metrics = self.stage_metrics.entry(stage_id).or_default();
                metrics.merge_runtime_measurements(runtime);
                if active_scope == Some(packet.capture.capture_scope) {
                    metrics.merge_populations(runtime);
                }
            }
            let stage_name = stage_metadata
                .get(&stage_id)
                .map(|metadata| metadata.name.as_str());
            let observed_at_ms = packet.capture.observed_at_ms;
            for record in packet.records {
                match record {
                    ObservationRecord::CircuitBreakerMeasurements(measurements) => {
                        if active_scope == Some(packet.capture.capture_scope) {
                            let unit = ControlUnit::of_fact(
                                stage_id,
                                stage_name,
                                &measurements.unit,
                                &measurements.surface,
                            );
                            self.control.observe_breaker_measurements(
                                unit,
                                observed_at_ms,
                                measurements,
                            );
                        }
                    }
                    ObservationRecord::RateLimiterMeasurements(measurements) => {
                        if active_scope == Some(packet.capture.capture_scope) {
                            let unit = ControlUnit::of_fact(
                                stage_id,
                                stage_name,
                                &measurements.unit,
                                &measurements.surface,
                            );
                            self.control.observe_limiter_measurements(
                                unit,
                                observed_at_ms,
                                measurements,
                            );
                        }
                    }
                    ObservationRecord::EffectCallMeasurements(measurements) => {
                        if active_scope == Some(packet.capture.capture_scope) {
                            let unit = ControlUnit::of_fact(
                                stage_id,
                                stage_name,
                                &measurements.unit,
                                &measurements.surface,
                            );
                            self.control.observe_effect_calls(unit, measurements);
                        }
                    }
                    ObservationRecord::CircuitBreakerSummary {
                        unit,
                        surface,
                        rejection_rate,
                        ..
                    } => {
                        if active_scope == Some(packet.capture.capture_scope) {
                            let unit = ControlUnit::of_fact(stage_id, stage_name, &unit, &surface);
                            self.control.observe_rejection_rate(
                                unit,
                                observed_at_ms,
                                rejection_rate,
                            );
                        }
                    }
                    ObservationRecord::RateLimiterUtilisation {
                        unit,
                        surface,
                        utilization_percent,
                        ..
                    } => {
                        if active_scope == Some(packet.capture.capture_scope) {
                            let unit = ControlUnit::of_fact(stage_id, stage_name, &unit, &surface);
                            self.control.observe_window_utilization(
                                unit,
                                observed_at_ms,
                                utilization_percent / 100.0,
                            );
                        }
                    }
                    ObservationRecord::HttpPull(measurements) => {
                        self.http_pull_metrics.insert(stage_id, measurements);
                    }
                    ObservationRecord::SourceRemaining(remaining) => {
                        self.source_remaining.insert(stage_id, remaining.records);
                    }
                    ObservationRecord::AiChunkingWork {
                        rerender_attempts_total,
                        max_decomposition_depth_reached,
                        budget_overhead_tokens,
                        ..
                    } => {
                        let metrics = self.ai_chunking_metrics.entry(stage_id).or_default();
                        metrics.rerender_attempts_total = Some(rerender_attempts_total);
                        metrics.max_depth_reached = Some(max_decomposition_depth_reached);
                        metrics.budget_overhead_tokens = Some(budget_overhead_tokens);
                    }
                    _ => {}
                }
            }
        }
    }
}

impl MetricsAggregatorResources {
    /// Fold a borrowed original pipeline fact. Eligibility and ownership precede
    /// causal observation; optional measurements retain their independent fold.
    pub fn fold_system_record(
        &mut self,
        envelope: &JournalRecord<SystemPayload>,
    ) -> Result<(), obzenflow_fsm::FsmError> {
        let ctx = self;
        if let Some(packet) = &envelope.envelope.observability {
            ctx.metrics_store
                .observations
                .latest()
                .offer_recorded(packet);
        }
        let owner = ctx
            .pipeline_writer
            .or_else(|| match ctx.system_journal.owner() {
                Some(obzenflow_core::JournalOwner::System { system_id }) => {
                    Some((*system_id).into())
                }
                _ => None,
            });
        if owner != Some(*envelope.writer_id()) {
            return Ok(());
        }
        use obzenflow_core::event::PipelineLifecycleEvent as P;
        if !matches!(
            &envelope.payload,
            SystemPayload::PipelineLifecycle(
                P::StopAdmitted { .. }
                    | P::AllStagesCompleted { .. }
                    | P::NotStarted
                    | P::Completed { .. }
                    | P::Cancelled { .. }
                    | P::Failed { .. }
                    | P::Drained
            )
        ) {
            return Ok(());
        }
        crate::supervised_base::publication::observe_record(envelope)
            .map_err(|error| obzenflow_fsm::FsmError::HandlerError(error.to_string()))?;
        tracing::trace!(
            event_id = %envelope.id(),
            event_type = %envelope.payload.event_type(),
            "Metrics aggregator selected pipeline lifecycle fact"
        );
        let known_stage_ids = ctx.stage_metadata.keys().copied().collect::<Vec<_>>();
        // FLOWIP-059b: Process system journal events for lifecycle tracking
        let store = &mut ctx.metrics_store;

        // Retain positions of the selected pipeline facts. This projection does
        // not claim coverage of ignored records or the complete journal history.
        if let Some(system_id) = envelope.writer_id().as_system() {
            let seq = envelope.local_sequence();
            store.causal_watermark.clocks.insert(
                obzenflow_core::event::CausalCoordinate::new(
                    envelope.envelope.provenance.journal.journal_writer_id,
                ),
                seq,
            );
            let entry = store.system_vector_clocks.entry(*system_id).or_insert(0);
            *entry = (*entry).max(seq);
        }

        match &envelope.payload {
            SystemPayload::PipelineLifecycle(event)
                if ctx
                    .pipeline_writer
                    .is_none_or(|writer| writer == *envelope.writer_id()) =>
            {
                // Track only essential pipeline events, with monotonic semantics:
                // - "failed" is sticky and never regresses.
                // - "completed" never regresses to "drained".
                // - "drained" is only used when no explicit outcome was ever observed.
                match event {
                    obzenflow_core::event::PipelineLifecycleEvent::StopAdmitted { .. } => {
                        if store.pipeline_state.is_empty() {
                            store.pipeline_state = "stop_admitted".to_string();
                        }
                        tracing::info!("Pipeline: stop requested (metrics view)");
                    }
                    obzenflow_core::event::PipelineLifecycleEvent::AllStagesCompleted {
                        ..
                    } => {
                        store.mark_known_stages_completed(known_stage_ids);
                        if store.pipeline_state.is_empty() {
                            store.pipeline_state = "all_stages_completed".to_string();
                        }
                        tracing::info!("Pipeline: all stages completed (metrics view)");
                    }
                    obzenflow_core::event::PipelineLifecycleEvent::NotStarted => {
                        if !store.pipeline_terminal() {
                            store.pipeline_state = "not_started".into();
                        }
                    }
                    obzenflow_core::event::PipelineLifecycleEvent::Completed { .. } => {
                        if store.pipeline_state != "failed" {
                            store.pipeline_state = "completed".to_string();
                            tracing::info!("Pipeline: completed (metrics view)");
                        } else {
                            tracing::info!(
                                "Pipeline: completed event observed after failed; \
	                                         keeping failed as terminal state (metrics view)"
                            );
                        }
                    }
                    obzenflow_core::event::PipelineLifecycleEvent::Cancelled { .. } => {
                        if store.pipeline_state != "failed" {
                            store.pipeline_state = "cancelled".to_string();
                            tracing::info!("Pipeline: cancelled (metrics view)");
                        } else {
                            tracing::info!(
                                "Pipeline: cancelled event observed after failed; \
	                                         keeping failed as terminal state (metrics view)"
                            );
                        }
                    }
                    obzenflow_core::event::PipelineLifecycleEvent::Failed { .. } => {
                        // Failure is always terminal and sticky.
                        if store.pipeline_state != "failed" {
                            store.pipeline_state = "failed".to_string();
                            tracing::info!("Pipeline: failed (metrics view)");
                        }
                    }
                    obzenflow_core::event::PipelineLifecycleEvent::Drained => {
                        // Drained is a termination marker only; do not override an
                        // explicit completed/failed outcome.
                        match store.pipeline_state.as_str() {
                            "failed" | "completed" | "cancelled" | "not_started" => {
                                tracing::info!(
                                    "Pipeline: drained event observed after terminal outcome; \
                                             keeping {} as terminal state (metrics view)",
                                    store.pipeline_state
                                );
                            }
                            _ => {
                                store.pipeline_state = "drained".to_string();
                                tracing::info!("Pipeline: drained (metrics view)");
                            }
                        }
                    }
                    _ => {} // Skip other pipeline events
                }
            }
            _ => {} // Skip MetricsCoordination and other event types
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl FsmAction for MetricsAggregatorAction {
    type Context = MetricsAggregatorContext;

    async fn execute(&self, ctx: &mut Self::Context) -> Result<(), obzenflow_fsm::FsmError> {
        self.execute_resources(ctx).await
    }
}
impl MetricsAggregatorAction {
    pub(crate) fn execute_resources<'a>(
        &'a self,
        ctx: &'a mut MetricsAggregatorResources,
    ) -> futures::future::BoxFuture<'a, Result<(), obzenflow_fsm::FsmError>> {
        Box::pin(async move {
            match self {
                Self::Host(_) | Self::StartReaders | Self::BeginFinalRefresh => {
                    Err(obzenflow_fsm::FsmError::HandlerError(
                        "host action requires the supervised runner".into(),
                    ))
                }
                Self::PublishReady | Self::PublishShutdown => {
                    let payload = if matches!(self, Self::PublishReady) {
                        obzenflow_core::event::MetricsCoordinationEvent::Ready
                    } else {
                        obzenflow_core::event::MetricsCoordinationEvent::Shutdown
                    };
                    crate::supervised_base::publication::append(
                        &ctx.journals.coordination,
                        obzenflow_core::event::SystemEvent::new(
                            ctx.system_id.into(),
                            SystemPayload::MetricsCoordination(payload),
                        ),
                        Default::default(),
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| obzenflow_fsm::FsmError::HandlerError(e.to_string()))
                }
                MetricsAggregatorAction::Initialize => {
                    tracing::info!("Metrics aggregator initialized");
                    Ok(())
                }

                MetricsAggregatorAction::UpdateMetrics {
                    events,
                    journal_kind,
                    journal_stage,
                } => {
                    // The supplied carriers are newest first. Only current values
                    // are selected; historical occurrences are never counted.
                    let store = &mut ctx.metrics_store;
                    let mut selected = false;
                    let mut lifecycle_seen = false;
                    for envelope in events.iter() {
                        if let Some(packet) = &envelope.envelope.observability {
                            store.observations.latest().offer_recorded(packet);
                        }
                        let event = &envelope.envelope.provenance.event;
                        if event.flow_context.stage_id != *journal_stage {
                            continue;
                        }
                        if event.writer_id != WriterId::from(*journal_stage) {
                            if *journal_kind == MetricsJournalKind::Data
                                && event.replay_context.is_some()
                            {
                                match store.reproduced_transition {
                                    crate::execution::ReproducedTransition::Keep => {
                                        crate::supervised_base::publication::observe_record(
                                            envelope,
                                        )
                                        .map_err(
                                            |error| {
                                                obzenflow_fsm::FsmError::HandlerError(
                                                    error.to_string(),
                                                )
                                            },
                                        )?;
                                        fold_control_state(store, *journal_stage, envelope);
                                    }
                                    crate::execution::ReproducedTransition::Skip => {}
                                }
                            }
                            continue;
                        }
                        let stage_id = *journal_stage;
                        let fact_selected = match &envelope.payload {
                            ChainPayload::Execution(ExecutionPayload::StageLifecycle(fact)) => {
                                if fact.stage_id() != stage_id {
                                    continue;
                                }
                                true
                            }
                            ChainPayload::Execution(ExecutionPayload::ContractResult {
                                reader,
                                ..
                            }) => {
                                if *reader != stage_id {
                                    continue;
                                }
                                true
                            }
                            ChainPayload::Execution(
                                ExecutionPayload::CircuitBreaker(_)
                                | ExecutionPayload::RateLimiter(RateLimiterFact::ModeChange {
                                    ..
                                }),
                            ) => *journal_kind == MetricsJournalKind::Data,
                            _ => false,
                        };
                        // Runtime accounting is a separate factual fold; a business
                        // row without it contributes no causal input just by being buffered.
                        if !fact_selected && event.runtime.is_none() {
                            continue;
                        }
                        crate::supervised_base::publication::observe_record(envelope).map_err(
                            |error| obzenflow_fsm::FsmError::HandlerError(error.to_string()),
                        )?;
                        match &envelope.payload {
                            ChainPayload::Execution(ExecutionPayload::StageLifecycle(event)) => {
                                use obzenflow_core::event::payloads::execution_payload::StageLifecycleFact;
                                let accounting = match event {
                                    StageLifecycleFact::Draining { accounting, .. }
                                    | StageLifecycleFact::Completed { accounting, .. }
                                    | StageLifecycleFact::Cancelled { accounting, .. }
                                    | StageLifecycleFact::Failed { accounting, .. } => {
                                        accounting.as_ref()
                                    }
                                    _ => None,
                                };
                                if let Some(accounting) = accounting {
                                    store.retain_accounting(stage_id, accounting);
                                }

                                if !lifecycle_seen {
                                    lifecycle_seen = true;
                                    // A current-state projection, not a history of visited states.
                                    store
                                        .stage_lifecycle_states
                                        .retain(|(stage, _), _| *stage != stage_id);
                                    let state = match event {
                                        StageLifecycleFact::Running { .. } => "running",
                                        StageLifecycleFact::Draining { .. } => "draining",
                                        StageLifecycleFact::Drained { .. } => "drained",
                                        StageLifecycleFact::Completed { .. } => "completed",
                                        StageLifecycleFact::Cancelled { .. } => "cancelled",
                                        StageLifecycleFact::Failed { .. } => "failed",
                                    };
                                    store
                                        .stage_lifecycle_states
                                        .insert((stage_id, state.into()), true);
                                }
                            }
                            ChainPayload::Execution(ExecutionPayload::ContractResult {
                                upstream,
                                reader,
                                selected_event_type,
                                feed_role,
                                contract_name,
                                reader_seq,
                                advertised_writer_seq,
                                ..
                            }) => {
                                let edge_key = ContractMetricEdgeKey {
                                    upstream: *upstream,
                                    downstream: *reader,
                                    contract: contract_name.clone(),
                                    selected_event_type: selected_event_type.clone(),
                                    feed_role: *feed_role,
                                };
                                if let Some(seq) = reader_seq {
                                    let gauge = store
                                        .contract_metrics
                                        .reader_seq
                                        .entry(edge_key.clone())
                                        .or_insert(0);
                                    *gauge = (*gauge).max(seq.0);
                                }
                                if let Some(seq) = advertised_writer_seq {
                                    let gauge = store
                                        .contract_metrics
                                        .advertised_writer_seq
                                        .entry(edge_key)
                                        .or_insert(0);
                                    *gauge = (*gauge).max(seq.0);
                                }
                            }
                            _ => {}
                        }
                        if let Some(runtime) = &event.runtime {
                            store.retain_accounting(stage_id, &runtime.accounting);
                        }
                        if !selected {
                            store.last_event_id = Some(event.id);
                            selected = true;
                        }
                        if *journal_kind == MetricsJournalKind::Data {
                            let seq = envelope.local_sequence();
                            store
                                .causal_watermark
                                .clocks
                                .entry(envelope.causal_coordinate())
                                .and_modify(|current| *current = (*current).max(seq))
                                .or_insert(seq);
                            let current = store.stage_vector_clocks.entry(stage_id).or_default();
                            *current = (*current).max(seq);
                            match (&event.replay_context, store.reproduced_transition) {
                                (None, _)
                                | (Some(_), crate::execution::ReproducedTransition::Keep) => {
                                    fold_control_state(store, stage_id, envelope)
                                }
                                (Some(_), crate::execution::ReproducedTransition::Skip) => {}
                            }
                        }
                        if let Some(meta) = ctx.stage_metadata.get_mut(&stage_id) {
                            if meta.flow_id.is_none() {
                                meta.flow_id = FlowId::from_str(&event.flow_context.flow_id).ok();
                            }
                        }
                    }
                    Ok(())
                }

                MetricsAggregatorAction::ExportMetrics => {
                    let export_started = tokio::time::Instant::now();
                    ctx.publish_snapshot(export_started).await?;
                    if ctx.metrics_store.causal_watermark != ctx.metrics_store.recorded_watermark {
                        ctx.record_snapshot().await?;
                    }
                    ctx.schedule_next_export(export_started);
                    Ok(())
                }

                MetricsAggregatorAction::ExportFinalMetrics => {
                    ctx.publish_snapshot(tokio::time::Instant::now()).await?;
                    ctx.record_snapshot().await
                }

                MetricsAggregatorAction::PublishDrainComplete { last_event_id } => {
                    // Get writer ID from context
                    let system_writer_id = WriterId::from(ctx.system_id);

                    // Metrics aggregator publishes SystemEvent to system journal
                    let drain_event = obzenflow_core::event::SystemEvent::new(
                        system_writer_id,
                        SystemPayload::MetricsCoordination(
                            obzenflow_core::event::MetricsCoordinationEvent::Drained,
                        ),
                    );

                    // Publish to system journal
                    crate::supervised_base::publication::append(
                        &ctx.journals.coordination,
                        drain_event,
                        Default::default(),
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| {
                        obzenflow_fsm::FsmError::HandlerError(format!(
                            "Failed to publish drain complete event: {e}"
                        ))
                    })?;

                    tracing::info!(
                        "Published metrics drain complete event (last_event_id={:?})",
                        last_event_id
                    );
                    Ok(())
                }
            }
        })
    }
}

/// Type alias for the metrics FSM
pub type MetricsAggregatorFsm = StateMachine<
    MetricsAggregatorState,
    MetricsAggregatorEvent,
    MetricsAggregatorContext,
    MetricsAggregatorAction,
>;

/// Host work starts on transition edges; repeated commands cannot restart it.
pub fn build_metrics_aggregator_fsm() -> MetricsAggregatorFsm {
    use crate::supervised_base::handler_supervised::SupervisorAction as H;
    use MetricsAggregatorAction as A;
    use MetricsAggregatorEvent as E;
    use MetricsAggregatorState as S;
    fsm! {
        state: MetricsAggregatorState;
        event: MetricsAggregatorEvent;
        context: MetricsAggregatorContext;
        action: MetricsAggregatorAction;
        initial: S::Created;
        unhandled => |_state: &S, _event: &E, _ctx: &mut MetricsAggregatorContext| { Box::pin(async { Ok(()) }) };
        state S::Created {
            on E::Initialize => |state: &S, event: &E, _ctx: &mut MetricsAggregatorContext| {
                let next_state = S::Initializing;
                let record = A::Host(H::record(state, event, &next_state));
                Box::pin(async move { Ok(Transition { next_state, actions: vec![A::Host(H::Register), record, A::Initialize, A::StartReaders, A::Host(H::Emit(E::InitializationCompleted))] }) })
            };
            on E::Error => metrics_failed;
            on E::Cancel => metrics_cancelled;
        }
        state S::Initializing {
            on E::InitializationCompleted => |state: &S, event: &E, _ctx: &mut MetricsAggregatorContext| {
                let next_state = S::Starting;
                let record = A::Host(H::record(state, event, &next_state));
                Box::pin(async move { Ok(Transition { next_state, actions: vec![record, A::PublishReady, A::Host(H::Emit(E::StartRunning))] }) })
            };
            on E::Error => metrics_failed;
            on E::Cancel => metrics_cancelled;
        }
        state S::Starting {
            on E::StartRunning => |state: &S, event: &E, _ctx: &mut MetricsAggregatorContext| {
                let next_state = S::Running;
                let record = A::Host(H::record(state, event, &next_state));
                Box::pin(async move { Ok(Transition { next_state, actions: vec![record] }) })
            };
            on E::Error => metrics_failed;
            on E::Cancel => metrics_cancelled;
        }
        state S::Running {
            on E::ExportMetrics => |_state: &S, _event: &E, _ctx: &mut MetricsAggregatorContext| { Box::pin(async { Ok(Transition { next_state: S::Exporting, actions: vec![A::ExportMetrics] }) }) };
            on E::StartDraining => |state: &S, event: &E, _ctx: &mut MetricsAggregatorContext| {
                let next_state = S::Draining;
                let record = A::Host(H::record(state, event, &next_state));
                Box::pin(async move { Ok(Transition { next_state, actions: vec![record, A::BeginFinalRefresh] }) })
            };
            on E::Error => metrics_failed;
            on E::Cancel => metrics_cancelled;
        }
        state S::Exporting {
            on E::ExportCompleted => |_state: &S, _event: &E, _ctx: &mut MetricsAggregatorContext| { Box::pin(async { Ok(Transition { next_state: S::Running, actions: vec![] }) }) };
            on E::StartDraining => |state: &S, event: &E, _ctx: &mut MetricsAggregatorContext| {
                let next_state = S::DrainingExport;
                let record = A::Host(H::record(state, event, &next_state));
                Box::pin(async move { Ok(Transition { next_state, actions: vec![record] }) })
            };
            on E::Error => metrics_failed;
            on E::Cancel => metrics_cancelled;
        }
        state S::DrainingExport {
            // The active export owns its resources until completion, which
            // replaces queued actions. Start the refresh here; the action keeps
            // an existing deadline when later exports complete during draining.
            on E::ExportCompleted => |state: &S, event: &E, _ctx: &mut MetricsAggregatorContext| {
                let next_state = S::Draining;
                let record = A::Host(H::record(state, event, &next_state));
                Box::pin(async move { Ok(Transition { next_state, actions: vec![record, A::BeginFinalRefresh] }) })
            };
            on E::Error => metrics_failed;
            on E::Cancel => metrics_cancelled;
        }
        state S::Draining {
            on E::ExportMetrics => |state: &S, event: &E, _ctx: &mut MetricsAggregatorContext| {
                let next_state = S::DrainingExport;
                let record = A::Host(H::record(state, event, &next_state));
                Box::pin(async move { Ok(Transition { next_state, actions: vec![record, A::ExportMetrics] }) })
            };
            on E::FlowTerminal => |state: &S, event: &E, ctx: &mut MetricsAggregatorContext| {
                let last_event_id = ctx.metrics_store.last_event_id;
                let next_state = S::Finalizing;
                let record = A::Host(H::record(state, event, &next_state));
                Box::pin(async move { Ok(Transition { next_state, actions: vec![record, A::Host(H::CloseMailbox), A::Host(H::Cleanup), A::ExportFinalMetrics, A::PublishDrainComplete { last_event_id }, A::PublishShutdown, A::Host(H::SettlePublications), A::Host(H::Emit(E::FinalizationCompleted))] }) })
            };
            on E::Error => metrics_failed;
            on E::Cancel => metrics_cancelled;
        }
        state S::Finalizing {
            on E::FinalizationCompleted => |_state: &S, _event: &E, ctx: &mut MetricsAggregatorContext| {
                let last_event_id = ctx.metrics_store.last_event_id;
                Box::pin(async move { Ok(Transition { next_state: S::Drained { last_event_id }, actions: vec![] }) })
            };
            on E::Error => metrics_failed;
            on E::Cancel => metrics_cancelled;
        }
        state S::Failing {
            on E::TerminationSettled => |state: &S, _event: &E, _ctx: &mut MetricsAggregatorContext| {
                let S::Failing { error } = state else { unreachable!() };
                let error = error.clone();
                Box::pin(async move { Ok(Transition { next_state: S::Failed { error }, actions: vec![] }) })
            };
        }
        state S::Cancelling {
            on E::Error => metrics_failed;
            on E::TerminationSettled => |state: &S, _event: &E, _ctx: &mut MetricsAggregatorContext| {
                let S::Cancelling { reason } = state else { unreachable!() };
                let reason = reason.clone();
                Box::pin(async move { Ok(Transition { next_state: S::Cancelled { reason }, actions: vec![] }) })
            };
        }
        state S::Drained { }
        state S::Failed { }
        state S::Cancelled { }
    }
}

fn metrics_termination_actions(
    state: &MetricsAggregatorState,
    event: &MetricsAggregatorEvent,
    next_state: &MetricsAggregatorState,
) -> Vec<MetricsAggregatorAction> {
    use crate::supervised_base::handler_supervised::SupervisorAction as H;
    use MetricsAggregatorAction as A;
    use MetricsAggregatorState as S;
    let mut actions = Vec::new();
    if !matches!(
        state,
        S::Finalizing | S::Failing { .. } | S::Cancelling { .. }
    ) {
        actions.push(A::Host(H::record(state, event, next_state)));
    }
    actions.extend([
        A::Host(H::CloseMailbox),
        A::Host(H::Cleanup),
        A::PublishShutdown,
        A::Host(H::SettlePublications),
        A::Host(H::Emit(MetricsAggregatorEvent::TerminationSettled)),
    ]);
    actions
}
fn metrics_failed<'a>(
    state: &'a MetricsAggregatorState,
    event: &'a MetricsAggregatorEvent,
    _: &'a mut MetricsAggregatorContext,
) -> futures::future::BoxFuture<
    'a,
    Result<Transition<MetricsAggregatorState, MetricsAggregatorAction>, obzenflow_fsm::FsmError>,
> {
    let MetricsAggregatorEvent::Error(error) = event else {
        unreachable!()
    };
    let next_state = MetricsAggregatorState::Failing {
        error: error.clone(),
    };
    let actions = metrics_termination_actions(state, event, &next_state);
    Box::pin(async move {
        Ok(Transition {
            next_state,
            actions,
        })
    })
}
fn metrics_cancelled<'a>(
    state: &'a MetricsAggregatorState,
    event: &'a MetricsAggregatorEvent,
    _: &'a mut MetricsAggregatorContext,
) -> futures::future::BoxFuture<
    'a,
    Result<Transition<MetricsAggregatorState, MetricsAggregatorAction>, obzenflow_fsm::FsmError>,
> {
    let next_state = MetricsAggregatorState::Cancelling {
        reason: "Metrics cancellation requested".into(),
    };
    let actions = metrics_termination_actions(state, event, &next_state);
    Box::pin(async move {
        Ok(Transition {
            next_state,
            actions,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use obzenflow_core::event::observability::{
        CaptureScope, EffectCallMeasurements, ObservabilityContext,
    };
    use obzenflow_core::event::payloads::supervisor_transition::{
        SupervisorEventName as V, SupervisorStateName as N,
    };
    use obzenflow_core::FlowId;

    use async_trait::async_trait;
    use obzenflow_core::event::context::StageType;
    use obzenflow_core::event::status::processing_status::ErrorKind;
    use obzenflow_core::event::JournalEvent;
    use obzenflow_core::journal::journal_error::JournalError;
    use obzenflow_core::journal::journal_owner::JournalOwner;
    use obzenflow_core::journal::reader::JournalReader;
    use obzenflow_core::metrics::{AppMetricsSnapshot, DurationBuckets, StageMetadata};
    use obzenflow_core::JournalRecord;
    use std::marker::PhantomData;

    #[test]
    fn breaker_only_accounting_leaves_retry_absent() {
        use obzenflow_core::event::provenance::ExecutionAccounting;
        let mut metrics = StageMetrics::default();
        metrics.merge_accounting(&ExecutionAccounting {
            events_processed_total: 3,
            ..Default::default()
        });
        assert!(metrics.control_by_unit.is_empty());
    }

    #[test]
    fn unattached_retry_facts_fold_by_maximum() {
        use obzenflow_core::event::payloads::execution_payload::RetryStopReason;
        use obzenflow_core::event::provenance::{ExecutionAccounting, RetryCallOutcome};
        let gave_up = RetryCallOutcome::GaveUp(RetryStopReason::AttemptLimit);
        let newer = RetryAccounting {
            scheduled_total: 4,
            calls_by_outcome: [(RetryCallOutcome::Succeeded, 1), (gave_up, 1)].into(),
            backoff_ms_total: 15_479,
        };
        let older = RetryAccounting {
            scheduled_total: 2,
            calls_by_outcome: [(gave_up, 1)].into(),
            backoff_ms_total: 500,
        };
        let surface = ControlSurface::of_call(
            obzenflow_core::event::context::StageType::Transform,
            &"payment.authorize".into(),
        );
        let mut metrics = StageMetrics::default();
        for retry in [newer.clone(), older] {
            let mut accounting = ExecutionAccounting::default();
            ControlAccounting::entry(&mut accounting.control_by_unit, &surface).retry = retry;
            metrics.merge_accounting(&accounting);
        }
        assert_eq!(
            metrics
                .control_by_unit
                .get(&surface)
                .map(|counts| &counts.retry),
            Some(&newer)
        );
    }

    #[test]
    fn retained_timing_population_is_independent_of_accounting_and_empty_replaces_it() {
        use obzenflow_core::event::observability::{
            MeasurementWindow, RuntimeObservability, TimingMeasurements, TimingPopulation,
        };
        use obzenflow_core::event::provenance::RuntimeProvenance;
        use obzenflow_core::time::MetricsDuration;
        let mut metrics = StageMetrics::default();
        let mut facts = RuntimeProvenance::default();
        facts.accounting.events_processed_total = 1000;
        facts.accounting.errors_total = 10;
        metrics.merge_runtime_context(&facts);
        assert_eq!(metrics.latest_events_processed_total, Some(1000));
        assert_eq!(metrics.latest_errors_total, Some(10));
        assert!(metrics.last_in_flight.is_none() && metrics.timing.is_none());

        let mut served = TimingPopulation::default();
        served.record(MetricsDuration::from_millis(4));
        served.record(MetricsDuration::from_millis(4));
        let mut failed = TimingPopulation::default();
        failed.record(MetricsDuration::from_millis(1));
        let mut timing = TimingMeasurements {
            success: served,
            error: Some(failed),
            window: MeasurementWindow {
                started_at_ms: 10,
                ended_at_ms: 20,
            },
        };
        let measured = |timing: &TimingMeasurements| RuntimeObservability {
            timing: Some(timing.clone()),
            ..Default::default()
        };
        metrics.merge_runtime_measurements(&measured(&timing));
        metrics.merge_populations(&measured(&timing));
        facts.accounting.events_processed_total = 2000;
        metrics.merge_runtime_context(&facts);
        let in_flight = RuntimeObservability {
            in_flight: Some(0),
            ..Default::default()
        };
        metrics.merge_runtime_measurements(&in_flight);
        metrics.merge_populations(&in_flight);
        assert_eq!(metrics.latest_events_processed_total, Some(2000));
        assert_eq!(metrics.processing_time_count(), Some(3));
        assert_eq!(metrics.processing_time_sum_nanos(), Some(9_000_000));
        assert_eq!(metrics.last_in_flight, Some(0));

        timing.success = TimingPopulation::default();
        timing.error = None;
        timing.window.ended_at_ms = 30;
        metrics.merge_populations(&measured(&timing));
        assert_eq!(metrics.processing_time_count(), Some(0));
        assert!(metrics.timing.as_ref().unwrap().error.is_none());
        assert_eq!(metrics.last_in_flight, Some(0));
        assert_eq!(metrics.timing.as_ref().unwrap().window.ended_at_ms, 30);
    }

    fn population_capture(
        stage_id: StageId,
        scope: CaptureScope,
        seq: u64,
        runtime: RuntimeObservability,
    ) -> ObservabilityContext {
        use obzenflow_core::event::observability::*;
        let mut packet = ObservabilityContext::new(CaptureStamp {
            capture_scope: scope,
            observer: stage_id.into(),
            capture_seq: CaptureSeq(seq),
            capture_reason: CaptureReason::Record,
            observed_at_ms: seq,
        });
        packet.runtime = Some(runtime);
        packet
    }

    fn timing_of(durations: &[u64], failed: &[u64]) -> RuntimeObservability {
        use obzenflow_core::event::observability::{
            MeasurementWindow, TimingMeasurements, TimingPopulation,
        };
        let population = |durations: &[u64]| {
            let mut population = TimingPopulation::default();
            for millis in durations {
                population.record(MetricsDuration::from_millis(*millis));
            }
            population
        };
        RuntimeObservability {
            timing: Some(TimingMeasurements {
                success: population(durations),
                error: (!failed.is_empty()).then(|| population(failed)),
                window: MeasurementWindow {
                    started_at_ms: 0,
                    ended_at_ms: 10,
                },
            }),
            ..Default::default()
        }
    }

    fn latency_of(samples: &[u64], failed: &[u64]) -> RuntimeObservability {
        use obzenflow_core::event::observability::{
            FlowLatency, LatencyPopulation, MeasurementWindow,
        };
        let population = |samples: &[u64]| {
            let mut population = LatencyPopulation::default();
            for millis in samples {
                population.record(MetricsDuration::from_millis(*millis));
            }
            population
        };
        RuntimeObservability {
            latency: Some(FlowLatency {
                success: population(samples),
                error: (!failed.is_empty()).then(|| population(failed)),
                window: MeasurementWindow {
                    started_at_ms: 0,
                    ended_at_ms: 10,
                },
            }),
            ..Default::default()
        }
    }

    use obzenflow_core::event::observability::ObservationSink as _;

    fn active_store() -> (MetricsStore, StageId, CaptureScope) {
        let stage_id = StageId::new();
        let store = MetricsStore::default();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: obzenflow_core::ReaderGeneration(1),
        };
        store.observations.activate_scope(scope);
        (store, stage_id, scope)
    }

    #[test]
    fn timing_fold_newest_capture_returns_buckets() {
        let (mut store, stage_id, scope) = active_store();
        store.seed_populations([stage_id], &BTreeSet::new());
        store.observations.offer(population_capture(
            stage_id,
            scope,
            2,
            timing_of(&[3, 40], &[]),
        ));
        store
            .observations
            .offer(population_capture(stage_id, scope, 1, timing_of(&[3], &[])));
        store.refresh_measurements(&HashMap::new());
        let timing = store.stage_metrics[&stage_id].timing.clone().unwrap();
        assert_eq!(timing.success.processing_time_count, 2);
        let mut expected = [0u64; DurationBuckets::LEN];
        expected[3] = 1;
        expected[6] = 1;
        assert_eq!(timing.success.processing_time_buckets.counts(), &expected);
    }

    #[test]
    fn duration_fold_earlier_scope_ignored() {
        let (mut store, stage_id, scope) = active_store();
        let mut journey_ends = BTreeSet::new();
        journey_ends.insert(stage_id);
        store.seed_populations([stage_id], &journey_ends);
        let earlier = CaptureScope {
            resume_generation: obzenflow_core::ReaderGeneration(0),
            ..scope
        };
        let mut recorded = timing_of(&[3, 4, 5], &[9]);
        recorded.latency = latency_of(&[61_000], &[]).latency;
        store
            .observations
            .latest()
            .offer_recorded(&population_capture(stage_id, earlier, 9, recorded));
        store.refresh_measurements(&HashMap::new());
        let metrics = &store.stage_metrics[&stage_id];
        assert_eq!(metrics.processing_time_count(), Some(0));
        assert_eq!(
            metrics.latency.as_ref().unwrap().success.flow_latency_count,
            0
        );
    }

    fn chat_surface() -> ControlSurface {
        ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into())
    }

    fn chat_calls(succeeded_total: u64, in_flight: u64) -> EffectCallMeasurements {
        EffectCallMeasurements {
            succeeded_total,
            in_flight,
            ..EffectCallMeasurements::new("digest".into(), chat_surface())
        }
    }

    fn call_capture(
        observer: StageId,
        scope: CaptureScope,
        (seq, observed_at_ms): (u64, u64),
        calls: EffectCallMeasurements,
    ) -> ObservabilityContext {
        use obzenflow_core::event::observability::*;
        let mut packet = ObservabilityContext::new(CaptureStamp {
            capture_scope: scope,
            observer: observer.into(),
            capture_seq: CaptureSeq(seq),
            capture_reason: CaptureReason::Record,
            observed_at_ms,
        });
        packet
            .records
            .push(ObservationRecord::EffectCallMeasurements(calls));
        packet
    }

    fn folded_calls(
        store: &mut MetricsStore,
        stages: &HashMap<StageId, StageMetadata>,
    ) -> Vec<(ControlUnit, EffectCallMeasurements)> {
        store.refresh_measurements(stages);
        let mut snapshot = AppMetricsSnapshot::default();
        store.control.publish(&HashMap::new(), &mut snapshot);
        snapshot.effect_calls.into_iter().collect()
    }

    fn stage_unit(stage_id: StageId) -> ControlUnit {
        ControlUnit::new(ControlUnitOwner::Stage(stage_id), chat_surface())
    }

    #[test]
    fn effect_measurements_newest_capture_returns_totals() {
        let (mut store, stage_id, scope) = active_store();
        for (seq, calls) in [(1, chat_calls(0, 1)), (2, chat_calls(1, 0))] {
            store
                .observations
                .offer(call_capture(stage_id, scope, (seq, seq), calls));
            store.refresh_measurements(&HashMap::new());
        }

        assert_eq!(
            folded_calls(&mut store, &HashMap::new()),
            [(stage_unit(stage_id), chat_calls(1, 0))]
        );
    }

    #[test]
    fn effect_measurements_earlier_generation_ignored() {
        let (mut store, stage_id, scope) = active_store();
        store.seed_control_units(super::super::control_fold::SeededUnits {
            calls: [(stage_unit(stage_id), "digest".into())].into(),
            ..Default::default()
        });
        let earlier = CaptureScope {
            resume_generation: obzenflow_core::ReaderGeneration(0),
            ..scope
        };
        store.observations.latest().offer_recorded(&call_capture(
            stage_id,
            earlier,
            (9, 9),
            chat_calls(11, 0),
        ));

        assert_eq!(
            folded_calls(&mut store, &HashMap::new()),
            [(stage_unit(stage_id), chat_calls(0, 0))]
        );
    }

    fn digest_calls_fold(stamps: [(u64, u64); 2]) -> Vec<(ControlUnit, EffectCallMeasurements)> {
        let (mut store, map, scope) = active_store();
        let reduce = StageId::new();
        let stages = [(map, "digest__map"), (reduce, "digest__reduce")]
            .map(|(stage, name)| {
                (
                    stage,
                    StageMetadata {
                        name: name.to_string(),
                        stage_type: StageType::Transform,
                        reference_mode: None,
                        flow_name: "hn_ai_digest".to_string(),
                        flow_id: None,
                    },
                )
            })
            .into();
        let [map_stamp, reduce_stamp] = stamps;
        for (stage, stamp, calls) in [
            (map, map_stamp, chat_calls(6, 0)),
            (reduce, reduce_stamp, chat_calls(6, 1)),
        ] {
            store
                .observations
                .offer(call_capture(stage, scope, stamp, calls));
        }
        folded_calls(&mut store, &stages)
    }

    fn digest_unit() -> ControlUnit {
        ControlUnit::new(ControlUnitOwner::Composite("digest".into()), chat_surface())
    }

    #[test]
    fn composite_unit_tied_stamps_returns_newest() {
        for stamps in [[(1, 5), (2, 5)], [(2, 5), (1, 5)]] {
            assert_eq!(
                digest_calls_fold(stamps),
                [(digest_unit(), chat_calls(6, 1))]
            );
        }
    }

    #[test]
    fn composite_unit_earlier_stamp_returns_newest() {
        for stamps in [[(1, 9), (2, 5)], [(2, 9), (1, 5)]] {
            assert_eq!(
                digest_calls_fold(stamps),
                [(digest_unit(), chat_calls(6, 1))]
            );
        }
    }

    #[test]
    fn timing_fold_absent_error_returns_none() {
        let (mut store, stage_id, scope) = active_store();
        store.observations.offer(population_capture(
            stage_id,
            scope,
            1,
            timing_of(&[3], &[8]),
        ));
        store.refresh_measurements(&HashMap::new());
        assert!(store.stage_metrics[&stage_id]
            .timing
            .as_ref()
            .unwrap()
            .error
            .is_some());
        store.observations.offer(population_capture(
            stage_id,
            scope,
            2,
            timing_of(&[3, 4], &[]),
        ));
        store.refresh_measurements(&HashMap::new());
        let timing = store.stage_metrics[&stage_id].timing.clone().unwrap();
        assert!(timing.error.is_none());
        assert_eq!(timing.success.processing_time_count, 2);
    }

    #[test]
    fn latency_fold_absent_error_returns_none() {
        let (mut store, stage_id, scope) = active_store();
        store.observations.offer(population_capture(
            stage_id,
            scope,
            1,
            latency_of(&[3], &[8]),
        ));
        store.refresh_measurements(&HashMap::new());
        assert!(store.stage_metrics[&stage_id]
            .latency
            .as_ref()
            .unwrap()
            .error
            .is_some());
        store.observations.offer(population_capture(
            stage_id,
            scope,
            2,
            latency_of(&[3, 4], &[]),
        ));
        store.refresh_measurements(&HashMap::new());
        let latency = store.stage_metrics[&stage_id].latency.clone().unwrap();
        assert!(latency.error.is_none());
        assert_eq!(latency.success.flow_latency_count, 2);
    }

    #[test]
    fn source_remaining_older_capture_ignored() {
        use obzenflow_core::event::observability::*;
        let stage_id = StageId::new();
        let mut store = MetricsStore::default();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: Default::default(),
        };
        store.stage_metrics.entry(stage_id).or_default();
        for (records, seq) in [(3, 2), (8, 1)] {
            let mut packet = ObservabilityContext::new(CaptureStamp {
                capture_scope: scope,
                observer: stage_id.into(),
                capture_seq: CaptureSeq(seq),
                capture_reason: CaptureReason::Record,
                observed_at_ms: seq,
            });
            packet.records.push(SourceRemaining { records }.into());
            store.observations.offer(packet);
            store.refresh_measurements(&HashMap::new());
        }
        assert_eq!(store.source_remaining.get(&stage_id), Some(&3));
    }

    #[test]
    fn http_measurements_older_capture_ignored() {
        let stage_id = StageId::new();
        let mut store = MetricsStore::default();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: Default::default(),
        };
        store.stage_metrics.entry(stage_id).or_default();
        let mut fold = |measurements: HttpPullMeasurements, seq| {
            use obzenflow_core::event::observability::*;
            let mut packet = ObservabilityContext::new(CaptureStamp {
                capture_scope: scope,
                observer: stage_id.into(),
                capture_seq: CaptureSeq(seq),
                capture_reason: CaptureReason::Record,
                observed_at_ms: seq,
            });
            packet
                .records
                .push(ObservationRecord::HttpPull(measurements));
            store.observations.offer(packet);
            store.refresh_measurements(&HashMap::new());
        };
        fold(
            HttpPullMeasurements {
                requests_total: 8,
                responses_2xx: 5,
                responses_4xx: 2,
                responses_5xx: 1,
                rate_limited_total: 2,
            },
            2,
        );
        fold(
            HttpPullMeasurements {
                requests_total: 7,
                responses_2xx: 4,
                responses_4xx: 1,
                responses_5xx: 0,
                rate_limited_total: 1,
            },
            1,
        );

        let measurements = store
            .http_pull_metrics
            .get(&stage_id)
            .expect("measurements are indexed by stage");
        assert_eq!(measurements.requests_total, 8);
        assert_eq!(measurements.responses_2xx, 5);
        assert_eq!(measurements.responses_4xx, 2);
        assert_eq!(measurements.responses_5xx, 1);
        assert_eq!(measurements.rate_limited_total, 2);
    }

    #[test]
    fn all_stages_completed_reconciles_missing_stage_lifecycle_states() {
        let observed = StageId::new();
        let missing = StageId::new();
        let failed = StageId::new();

        let mut stage_metadata = HashMap::new();
        for stage_id in [observed, missing, failed] {
            stage_metadata.insert(
                stage_id,
                StageMetadata {
                    name: format!("stage-{stage_id}"),
                    stage_type: StageType::Transform,
                    reference_mode: None,
                    flow_name: "test_flow".to_string(),
                    flow_id: None,
                },
            );
        }

        let mut store = MetricsStore::default();
        store
            .stage_lifecycle_states
            .insert((observed, "completed".to_string()), true);
        store
            .stage_lifecycle_states
            .insert((failed, "failed".to_string()), true);

        assert!(!store.all_stages_terminal(&stage_metadata));

        store.mark_known_stages_completed(stage_metadata.keys().copied());

        assert!(store.all_stages_terminal(&stage_metadata));
        assert_eq!(
            store
                .stage_lifecycle_states
                .get(&(missing, "completed".to_string())),
            Some(&true)
        );
        assert_eq!(
            store
                .stage_lifecycle_states
                .get(&(failed, "completed".to_string())),
            None
        );
    }

    #[test]
    fn build_app_metrics_snapshot_uses_errors_by_kind_from_store() {
        let stage_id = StageId::new();

        // Seed MetricsStore with a single stage entry.
        let mut store = MetricsStore::default();
        let errors_by_kind = HashMap::from([(ErrorKind::Domain, 2), (ErrorKind::Remote, 1)]);
        let stage_metrics = StageMetrics {
            errors_by_kind,
            latest_events_processed_total: Some(42),
            latest_errors_total: Some(3),
            latest_data_outputs_by_event_type: HashMap::from([(
                crate::testing::causal_fixture::fact_descriptor("checkout.completed", 1),
                5,
            )]),
            event_loops_total: Some(10),
            event_loops_with_work_total: Some(7),
            ..Default::default()
        };
        store.stage_metrics.insert(stage_id, stage_metrics);

        // Minimal stage metadata so flow aggregation can classify the stage.
        let mut stage_metadata = std::collections::HashMap::new();
        stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "test_stage".to_string(),
                stage_type: StageType::Sink,
                reference_mode: None,
                flow_name: "test_flow".to_string(),
                flow_id: None,
            },
        );

        // Local NoopJournal implementation for the system_journal field; it is never used
        // by build_app_metrics_snapshot but satisfies the context type.
        struct NoopJournal<T: JournalEvent> {
            id: obzenflow_core::id::JournalId,
            owner: Option<JournalOwner>,
            _marker: PhantomData<T>,
        }

        impl<T: JournalEvent> NoopJournal<T> {
            fn new(owner: JournalOwner) -> Self {
                Self {
                    id: obzenflow_core::id::JournalId::new(),
                    owner: Some(owner),
                    _marker: PhantomData,
                }
            }
        }

        struct NoopReader;

        #[async_trait]
        impl<T: JournalEvent + 'static> obzenflow_core::journal::JournalStorage<T> for NoopJournal<T> {
            fn storage_id(&self) -> &obzenflow_core::id::JournalId {
                &self.id
            }

            fn storage_owner(&self) -> Option<&JournalOwner> {
                self.owner.as_ref()
            }

            async fn storage_append(
                &self,
                _event: T,
                _options: obzenflow_core::journal::AppendOptions<T>,
            ) -> Result<JournalRecord<T::Payload>, JournalError> {
                Err(JournalError::Implementation {
                    message: "noop journal".to_string(),
                    source: "noop".into(),
                })
            }

            async fn storage_read_all_unordered(
                &self,
            ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
                Ok(Vec::new())
            }

            async fn storage_read_event(
                &self,
                _event_id: &obzenflow_core::EventId,
            ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
                Ok(None)
            }

            async fn storage_reader_from(
                &self,
                _position: u64,
            ) -> Result<Box<dyn JournalReader<T>>, JournalError> {
                Ok(Box::new(NoopReader))
            }

            async fn storage_read_last_n(
                &self,
                _count: usize,
            ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
                Ok(Vec::new())
            }
        }

        #[async_trait]
        impl<T: JournalEvent + 'static> obzenflow_core::journal::JournalStorageReader<T> for NoopReader {
            async fn storage_next(
                &mut self,
            ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
                Ok(None)
            }

            fn storage_position(&self) -> u64 {
                0
            }

            fn storage_is_at_end(&self) -> bool {
                true
            }
        }

        // Build a context with only the fields required by build_app_metrics_snapshot.
        let downstream = StageId::new();
        let ctx: MetricsAggregatorContext = crate::metrics::fsm::MetricsAggregatorResources {
            journals: super::super::builder::MetricsJournals {
                system_id: obzenflow_core::SystemId::new(),
                coordination: Arc::new(NoopJournal::<obzenflow_core::event::SystemEvent>::new(
                    JournalOwner::system(obzenflow_core::SystemId::new()),
                )),
                export: Arc::new(NoopJournal::<obzenflow_core::event::SystemEvent>::new(
                    JournalOwner::system(obzenflow_core::SystemId::new()),
                )),
            },
            system_journal: Arc::new(NoopJournal::<obzenflow_core::event::SystemEvent>::new(
                JournalOwner::system(obzenflow_core::SystemId::new()),
            )),
            stage_data_journals: HashMap::new(),
            stage_error_journals: HashMap::new(),
            backpressure_registry: None,
            include_error_journals: true,
            metrics_exporter: Arc::new(crate::metrics::RecordingSnapshots::default()),
            metrics_store: store,
            export_interval: std::time::Duration::from_secs(10),
            system_id: obzenflow_core::SystemId::new(),
            pipeline_writer: None,
            stage_metadata,
            composite_boundaries: vec![obzenflow_core::metrics::CompositeBoundary {
                composite_id: obzenflow_core::id::CompositeId::new("saga:checkout"),
                members: vec![stage_id],
                inputs: Vec::new(),
                outputs: vec![obzenflow_core::metrics::CompositeBoundarySpec {
                    name: "completed".to_string(),
                    member: stage_id,
                    payload_event_types: vec![EventType::from("checkout.completed")],
                }],
                edges: vec![obzenflow_core::metrics::CompositeBoundaryEdge {
                    name: "completed".to_string(),
                    direction: obzenflow_core::metrics::BoundaryDirection::Outbound,
                    member: stage_id,
                    peer: downstream,
                    upstream: stage_id,
                    downstream,
                }],
            }],
            execution: None,
        }
        .into();

        let snapshot = ctx.build_app_metrics_snapshot();

        // Stage-level totals should reflect the seeded store.
        assert_eq!(snapshot.error_counts.get(&stage_id), Some(&3));
        let by_kind = snapshot
            .error_counts_by_kind
            .get(&stage_id)
            .expect("per-kind breakdown should be present");
        assert_eq!(by_kind.get(&ErrorKind::Domain), Some(&2));
        assert_eq!(by_kind.get(&ErrorKind::Remote), Some(&1));

        // Stage metadata should be carried through.
        assert!(snapshot.stage_metadata.contains_key(&stage_id));
        assert_eq!(snapshot.composite_boundary_traffic.len(), 1);
        assert_eq!(snapshot.composite_boundary_traffic[0].events_total, 5);
        assert_eq!(snapshot.composite_member_health.len(), 1);
        assert_eq!(snapshot.composite_member_health[0].member_errors_total, 3);
    }

    fn transition_context() -> MetricsAggregatorContext {
        use crate::stages::source::finite::fsm::tests::TestJournal;
        let system_id = obzenflow_core::SystemId::new();
        let journal = || {
            Arc::new(TestJournal::<obzenflow_core::event::SystemEvent>::new(
                JournalOwner::system(system_id),
            ))
        };
        MetricsAggregatorResources {
            journals: super::super::builder::MetricsJournals {
                system_id,
                coordination: journal(),
                export: journal(),
            },
            system_journal: journal(),
            stage_data_journals: HashMap::new(),
            stage_error_journals: HashMap::new(),
            backpressure_registry: None,
            include_error_journals: true,
            metrics_exporter: Arc::new(crate::metrics::RecordingSnapshots::default()),
            metrics_store: MetricsStore::default(),
            export_interval: std::time::Duration::from_secs(10),
            system_id,
            pipeline_writer: None,
            stage_metadata: HashMap::new(),
            composite_boundaries: Vec::new(),
            execution: None,
        }
        .into()
    }

    fn policy_snapshot(
        execution: crate::execution::RuntimeExecution,
        stage_id: StageId,
    ) -> obzenflow_core::metrics::AppMetricsSnapshot {
        let mut ctx = transition_context();
        ctx.stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "authorize_payment".to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_name: "payment_gateway_resilience_demo".to_string(),
                flow_id: None,
            },
        );
        ctx.execution = Some(execution);
        ctx.build_app_metrics_snapshot()
    }

    #[test]
    fn heartbeat_policy_resume_crossing_exports_active() {
        use obzenflow_core::event::context::HeartbeatExecutionPolicy;
        use obzenflow_core::ReaderGeneration;
        let stage_id = StageId::new();
        let execution = crate::execution::RuntimeExecution::resume_for_test(ReaderGeneration(1));
        let dormant = policy_snapshot(execution.clone(), stage_id);
        execution
            .resume_control()
            .expect("a resume has its control")
            .record_generation_boundary(stage_id, ReaderGeneration(1));

        let crossed = policy_snapshot(execution, stage_id);

        assert_eq!(
            dormant.stage_heartbeat_policy.get(&stage_id),
            Some(&HeartbeatExecutionPolicy::DormantUntilLive)
        );
        assert_eq!(
            crossed.stage_heartbeat_policy.get(&stage_id),
            Some(&HeartbeatExecutionPolicy::Active)
        );
    }

    #[test]
    fn heartbeat_policy_replay_exports_suppressed() {
        use obzenflow_core::event::context::HeartbeatExecutionPolicy;
        let stage_id = StageId::new();

        let snapshot = policy_snapshot(
            crate::execution::RuntimeExecution::new(crate::execution::RuntimeMode::Replay, None),
            stage_id,
        );

        assert_eq!(
            snapshot.stage_heartbeat_policy.get(&stage_id),
            Some(&HeartbeatExecutionPolicy::Suppressed)
        );
    }

    async fn run_aggregator(
        events: Vec<MetricsAggregatorEvent>,
    ) -> (Vec<(N, V, N)>, MetricsAggregatorState) {
        use crate::supervised_base::handler_supervised::SupervisorAction;
        let mut ctx = transition_context();
        let mut machine = build_metrics_aggregator_fsm();
        let mut facts = Vec::new();
        for event in events {
            let actions = machine.handle(event, &mut ctx).await.unwrap();
            facts.extend(actions.iter().filter_map(|action| match action {
                MetricsAggregatorAction::Host(SupervisorAction::RecordTransition(fact)) => {
                    Some((fact.from_state, fact.event, fact.to_state))
                }
                _ => None,
            }));
        }
        (facts, machine.state().clone())
    }

    #[tokio::test]
    async fn metrics_transitions_write_ordered_facts() {
        use MetricsAggregatorEvent as E;
        let started = [
            (N::Created, V::Initialize, N::Initializing),
            (N::Initializing, V::InitializationCompleted, N::Starting),
            (N::Starting, V::StartRunning, N::Running),
        ];
        let start = || vec![E::Initialize, E::InitializationCompleted, E::StartRunning];
        let (drained, _) = run_aggregator(
            [
                start(),
                vec![
                    E::ExportMetrics,
                    E::ExportCompleted,
                    E::ExportMetrics,
                    E::StartDraining,
                    E::ExportCompleted,
                    E::ExportMetrics,
                    E::ExportCompleted,
                    E::FlowTerminal,
                    E::FinalizationCompleted,
                ],
            ]
            .concat(),
        )
        .await;
        assert_eq!(
            drained,
            [
                &started[..],
                &[
                    (N::Exporting, V::StartDraining, N::DrainingExport),
                    (N::DrainingExport, V::ExportCompleted, N::Draining),
                    (N::Draining, V::ExportMetrics, N::DrainingExport),
                    (N::DrainingExport, V::ExportCompleted, N::Draining),
                    (N::Draining, V::FlowTerminal, N::Finalizing),
                ],
            ]
            .concat()
        );
        let (cancelled, _) = run_aggregator(
            [
                start(),
                vec![
                    E::StartDraining,
                    E::Cancel,
                    E::Error("lost".into()),
                    E::TerminationSettled,
                ],
            ]
            .concat(),
        )
        .await;
        assert_eq!(
            cancelled,
            [
                &started[..],
                &[
                    (N::Running, V::StartDraining, N::Draining),
                    (N::Draining, V::Cancel, N::Cancelling),
                ],
            ]
            .concat()
        );
        let (failed, _) = run_aggregator(
            [
                start(),
                vec![E::Error("lost".into()), E::TerminationSettled],
            ]
            .concat(),
        )
        .await;
        assert_eq!(
            failed,
            [&started[..], &[(N::Running, V::Error, N::Failing)]].concat()
        );
    }

    #[tokio::test]
    async fn metrics_export_omits_transition_fact() {
        use MetricsAggregatorEvent as E;
        let (facts, state) = run_aggregator(vec![
            E::Initialize,
            E::InitializationCompleted,
            E::StartRunning,
            E::ExportMetrics,
            E::ExportCompleted,
        ])
        .await;
        assert!(!facts
            .iter()
            .any(|(from, _, to)| *from == N::Exporting || *to == N::Exporting));
        assert_eq!(state, MetricsAggregatorState::Running);
    }
}
