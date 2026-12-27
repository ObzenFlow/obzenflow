// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! FSM instrumentation for HandlerSupervised stages

mod runtime_capture;
pub(crate) use runtime_capture::{CaptureProjection, MeasurementCarrier, RuntimeCapture};

use super::unit_calls::{CallCounter, UnitCalls};
use crate::effects::EffectDeclaration;
use crate::execution::RuntimeExecution;
use crate::messaging::record_descriptor;
use hdrhistogram::Histogram;
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::identity::journal_writer_id::JournalWriterId;
use obzenflow_core::event::journal_record::JournalRecord;
use obzenflow_core::event::observability::{FlowLatency, LatencyPopulation, TimingPopulation};
use obzenflow_core::event::payloads::execution_payload::{ExecutionPayload, RecoveryFact};
use obzenflow_core::event::provenance::{
    ControlAccounting, EventTypeCountContext, UpstreamEventTypeCountContext,
};
use obzenflow_core::event::status::processing_status::ProcessingStatus;
use obzenflow_core::event::types::SeqNo;
use obzenflow_core::event::vector_clock::VectorClock;
use obzenflow_core::event::ChainPayload;
use obzenflow_core::metrics::{ControlSurface, WorkStatus};
use obzenflow_core::time::MetricsDuration;
use obzenflow_core::{
    ChainEvent, EventId, FlowId, JournalPayload, MiddlewareExecutionScope, StageId, WriterId,
};
use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::constants::{HISTOGRAM_MAX_MS, HISTOGRAM_MIN_MS, HISTOGRAM_SIGFIGS, QUANTILE_P99};

/// Configuration for stage instrumentation
#[derive(Debug, Clone)]
pub struct InstrumentationConfig {
    pub enable_histograms: bool,
    pub enable_utilization: bool,
    pub enable_anomaly_detection: bool,
}

impl Default for InstrumentationConfig {
    fn default() -> Self {
        Self {
            enable_histograms: true,
            enable_utilization: true,
            enable_anomaly_detection: true,
        }
    }
}

#[derive(Debug, Default)]
struct AuthoredDataFrontier {
    writer_seq: u64,
    writer_seq_by_event_type: HashMap<obzenflow_core::EventDescriptor, u64>,
    last_event_id: Option<EventId>,
}

pub(crate) struct ProcessingTimes {
    anomaly: Histogram<u64>,
    populations: ByStatus<TimingPopulation>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ByStatus<P> {
    pub(crate) success: P,
    pub(crate) error: P,
}

impl<P> ByStatus<P> {
    pub(crate) fn of_mut(&mut self, status: WorkStatus) -> &mut P {
        match status {
            WorkStatus::Success => &mut self.success,
            WorkStatus::Error => &mut self.error,
        }
    }
}

impl ByStatus<LatencyPopulation> {
    pub(crate) fn is_empty(&self) -> bool {
        self.success.flow_latency_count == 0 && self.error.flow_latency_count == 0
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        self.success.merge(&other.success);
        self.error.merge(&other.error);
    }
}

/// Stage instrumentation that tracks metrics alongside FSM state
pub struct StageInstrumentation {
    observation_owner: OnceLock<super::observations::ObservationOwner>,
    call_counters: OnceLock<Vec<Arc<CallCounter>>>,
    measurement_started_at_ms: u64,
    last_processing_time_available: AtomicBool,
    pub(crate) processing_times: RwLock<ProcessingTimes>,
    pub(crate) latency_samples: RwLock<ByStatus<LatencyPopulation>>,
    // Gauge metrics - current values
    pub in_flight_count: AtomicU32,
    /// Join-only gauge (Live join): number of reference events processed since the last stream event.
    ///
    /// Defaults to 0 for non-join stages.
    pub join_reference_since_last_stream: AtomicU64,

    // Counter metrics - monotonic, let Prometheus compute rates
    pub events_processed_total: AtomicU64,
    /// Total input events accumulated into internal state (stateful/join stages).
    pub events_accumulated_total: AtomicU64,
    /// Total output events emitted by the stage (data/delivery; excludes observability-only events).
    pub events_emitted_total: AtomicU64,
    pub errors_total: AtomicU64,
    pub failures_total: AtomicU64,              // Critical failures
    pub event_loops_total: AtomicU64,           // Total event loop iterations
    pub event_loops_with_work_total: AtomicU64, // Loops that had work
    pub anomalies_total: AtomicU64,             // Outliers detected
    pub amendments_total: AtomicU64,            // Config changes

    /// Most-recent per-invocation processing duration (nanoseconds). Set by
    /// `record_processing_time`; read by the output committer to stamp each stage
    /// output's `processing_info.processing_time` (FLOWIP-115f, replacing the
    /// deleted `TimingMiddleware`). Stages process one input at a time, so at
    /// commit this is the current invocation's duration.
    pub last_processing_time_nanos: AtomicU64,

    // FSM state tracking
    pub current_state: RwLock<String>,
    pub state_entered_at: RwLock<Instant>,

    // Observability positions
    pub reader_seq: AtomicU64,
    pub writer_seq: AtomicU64,
    pub last_consumed_event_id: RwLock<Option<EventId>>,
    pub last_consumed_writer: RwLock<Option<JournalWriterId>>,
    pub last_consumed_vector_clock: RwLock<Option<VectorClock>>,
    pub last_emitted_event_id: RwLock<Option<EventId>>,
    pub last_emitted_writer: RwLock<Option<WriterId>>,
    authored_data_frontier: RwLock<AuthoredDataFrontier>,
    pub data_reader_seq_by_upstream_event_type:
        RwLock<HashMap<(StageId, obzenflow_core::EventDescriptor), u64>>,

    /// Error breakdown by kind
    pub errors_by_kind: RwLock<
        std::collections::HashMap<
            obzenflow_core::event::status::processing_status::ErrorKind,
            AtomicU64,
        >,
    >,

    control_by_unit: RwLock<Vec<ControlAccounting>>,

    // Configuration
    config: InstrumentationConfig,
}

impl Default for StageInstrumentation {
    fn default() -> Self {
        Self::new()
    }
}

impl StageInstrumentation {
    pub fn new() -> Self {
        Self::new_with_config(InstrumentationConfig::default())
    }

    pub fn new_with_config(config: InstrumentationConfig) -> Self {
        Self {
            observation_owner: OnceLock::new(),
            call_counters: OnceLock::new(),
            measurement_started_at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            last_processing_time_available: AtomicBool::new(false),
            processing_times: RwLock::new(ProcessingTimes {
                anomaly: Histogram::new_with_bounds(
                    HISTOGRAM_MIN_MS,
                    HISTOGRAM_MAX_MS,
                    HISTOGRAM_SIGFIGS,
                )
                .expect("Failed to create histogram"),
                populations: ByStatus::default(),
            }),
            latency_samples: RwLock::new(ByStatus::default()),
            // Gauges
            in_flight_count: AtomicU32::new(0),
            join_reference_since_last_stream: AtomicU64::new(0),

            // Counters
            events_processed_total: AtomicU64::new(0),
            events_accumulated_total: AtomicU64::new(0),
            events_emitted_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
            failures_total: AtomicU64::new(0),
            event_loops_total: AtomicU64::new(0),
            event_loops_with_work_total: AtomicU64::new(0),
            anomalies_total: AtomicU64::new(0),
            amendments_total: AtomicU64::new(0),

            // Most-recent per-invocation duration (FLOWIP-115f processing_time stamp)
            last_processing_time_nanos: AtomicU64::new(0),

            // State
            current_state: RwLock::new("Created".to_string()),
            state_entered_at: RwLock::new(Instant::now()),

            // Observability positions
            reader_seq: AtomicU64::new(0),
            writer_seq: AtomicU64::new(0),
            last_consumed_event_id: RwLock::new(None),
            last_consumed_writer: RwLock::new(None),
            last_consumed_vector_clock: RwLock::new(None),
            last_emitted_event_id: RwLock::new(None),
            last_emitted_writer: RwLock::new(None),
            authored_data_frontier: RwLock::new(AuthoredDataFrontier::default()),
            data_reader_seq_by_upstream_event_type: RwLock::new(HashMap::new()),

            errors_by_kind: RwLock::new(std::collections::HashMap::new()),

            control_by_unit: RwLock::new(Vec::new()),

            config,
        }
    }

    /// `StageInstrumentation::snapshot` returns the protected accounting of the stage. It takes
    /// none of the locks that `capture_observability` takes, and it offers no observation.
    pub fn snapshot(&self) -> RuntimeProvenance {
        RuntimeProvenance {
            accounting: ExecutionAccounting {
                events_processed_total: self.events_processed_total.load(Ordering::Relaxed),
                events_accumulated_total: self.events_accumulated_total.load(Ordering::Relaxed),
                events_emitted_total: self.events_emitted_total.load(Ordering::Relaxed),
                errors_total: self.errors_total.load(Ordering::Relaxed),
                failures_total: self.failures_total.load(Ordering::Relaxed),
                errors_by_kind: self
                    .errors_by_kind
                    .read()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.load(Ordering::Relaxed)))
                    .collect(),
                data_outputs_by_event_type: {
                    let mut counts: Vec<_> = self
                        .authored_data_frontier
                        .read()
                        .unwrap()
                        .writer_seq_by_event_type
                        .iter()
                        .map(|(event_type, total)| EventTypeCountContext {
                            event_type: event_type.event_type.clone(),
                            event_kind: event_type.event_kind,
                            payload_schema_version: event_type.payload_schema_version,
                            total: *total,
                        })
                        .collect();
                    counts.sort_by(|left, right| {
                        (
                            left.event_kind,
                            &left.event_type,
                            left.payload_schema_version,
                        )
                            .cmp(&(
                                right.event_kind,
                                &right.event_type,
                                right.payload_schema_version,
                            ))
                    });
                    counts
                },
                data_inputs_by_upstream_event_type: {
                    let mut counts: Vec<_> = self
                        .data_reader_seq_by_upstream_event_type
                        .read()
                        .unwrap()
                        .iter()
                        .map(
                            |((upstream, event_type), total)| UpstreamEventTypeCountContext {
                                upstream: *upstream,
                                event_type: event_type.event_type.clone(),
                                event_kind: event_type.event_kind,
                                payload_schema_version: event_type.payload_schema_version,
                                total: *total,
                            },
                        )
                        .collect();
                    counts.sort_by(|left, right| {
                        (
                            left.upstream,
                            left.event_kind,
                            left.event_type.as_str(),
                            left.payload_schema_version,
                        )
                            .cmp(&(
                                right.upstream,
                                right.event_kind,
                                right.event_type.as_str(),
                                right.payload_schema_version,
                            ))
                    });
                    counts
                },
                control_by_unit: self.control_by_unit.read().unwrap().clone(),
            },
        }
    }

    /// `StageInstrumentation::capture_observability` captures the measurements of the stage.
    /// Contention omits the affected family. Each population is read under its own lock.
    pub fn capture_observability(&self, reason: CaptureReason) -> Option<ObservabilityContext> {
        let owner = self.observation_owner.get()?;
        self.capture_measurements(
            owner.capture(reason)?,
            MeasurementCarrier::Output,
            &ByStatus::default(),
        )
    }

    fn capture_measurements(
        &self,
        mut packet: ObservabilityContext,
        carrier: MeasurementCarrier,
        pending: &ByStatus<LatencyPopulation>,
    ) -> Option<ObservabilityContext> {
        let window = MeasurementWindow {
            started_at_ms: self.measurement_started_at_ms,
            ended_at_ms: packet.capture.observed_at_ms,
        };
        let timing = self
            .processing_times
            .try_read()
            .ok()
            .map(|times| TimingMeasurements {
                success: times.populations.success,
                error: (times.populations.error.processing_time_count > 0)
                    .then_some(times.populations.error),
                window,
            });
        let latency = self.latency_samples.try_read().ok().and_then(|live| {
            let mut samples = *live;
            samples.merge(pending);
            (!samples.is_empty()).then_some(FlowLatency {
                success: samples.success,
                error: (samples.error.flow_latency_count > 0).then_some(samples.error),
                window,
            })
        });
        let runtime = RuntimeObservability {
            in_flight: Some(self.in_flight_count.load(Ordering::Relaxed)),
            join_reference_since_last_stream: Some(
                self.join_reference_since_last_stream
                    .load(Ordering::Relaxed),
            ),
            time_in_state_ms: self
                .state_entered_at
                .try_read()
                .ok()
                .map(|at| at.elapsed().as_millis() as u64),
            event_loops_total: self
                .config
                .enable_utilization
                .then(|| self.event_loops_total.load(Ordering::Relaxed)),
            event_loops_with_work_total: self
                .config
                .enable_utilization
                .then(|| self.event_loops_with_work_total.load(Ordering::Relaxed)),
            timing,
            latency,
        };
        packet.runtime = Some(runtime);
        packet.processing_time = match carrier {
            MeasurementCarrier::Output => self.last_processing_time(),
            MeasurementCarrier::Report => None,
        };
        packet.validated()
    }

    pub fn bind_observations(
        self: &Arc<Self>,
        flow_id: FlowId,
        writer: WriterId,
        execution: &RuntimeExecution,
    ) {
        let scope = super::observations::scope(execution, flow_id);
        execution.observations().activate_scope(scope);
        let owner = execution
            .observations()
            .capture_owner(scope, writer, execution.clone());
        self.observation_owner.get_or_init(|| owner);
        execution.observations().register_stage(writer, self);
        self.offer_capture(CaptureReason::Initial);
    }

    /// `StageInstrumentation::bind_unit_calls` binds the counts of `calls` to each effect in
    /// `declarations` that a bound system answers. It has no effect before
    /// `StageInstrumentation::bind_observations`.
    pub fn bind_unit_calls(
        &self,
        calls: &UnitCalls,
        stage_type: StageType,
        declarations: &[EffectDeclaration],
    ) {
        if let Some(owner) = self.observation_owner.get() {
            self.call_counters
                .get_or_init(|| calls.counters(owner, stage_type, declarations));
        }
    }

    pub(crate) fn call_counter(&self, effect_type: &str) -> Option<Arc<CallCounter>> {
        self.call_counters
            .get()?
            .iter()
            .find(|counter| counter.effect_type() == effect_type)
            .cloned()
    }

    /// Read only the processing counter, after checking this stage's execution
    /// authority. Replay reads cannot establish a live throughput baseline.
    pub(crate) fn live_counter_sample(
        &self,
    ) -> Option<(obzenflow_core::event::observability::CaptureScope, u64)> {
        let owner = self.observation_owner.get()?;
        if !owner.measurements_allowed() {
            return None;
        }
        let count = self.events_processed_total.load(Ordering::Relaxed);
        owner
            .measurements_allowed()
            .then_some((owner.scope(), count))
    }

    pub fn observation_recorder(&self) -> Arc<dyn ObservationRecorder> {
        self.observation_owner
            .get()
            .map(|owner| Arc::new(owner.clone()) as Arc<dyn ObservationRecorder>)
            .unwrap_or_else(|| Arc::new(NoObservations))
    }

    pub fn observe(&self, record: ObservationRecord) {
        self.observation_recorder().observe(record);
    }

    /// `StageInstrumentation::capture_for_record` offers one capture of the stage to the latest
    /// observation map. It returns that capture with the latest measurement record of each unit
    /// of the stage, and each measurement record keeps the stamp of its own capture. The offer
    /// cannot change the journal append.
    pub fn capture_for_record(&self) -> Option<ObservabilityContext> {
        let mut packet = self.capture_observability(CaptureReason::Record)?;
        if let Some(owner) = self.observation_owner.get() {
            owner.offer(packet.clone());
            owner.attach_unit_measurements(&mut packet);
        }
        Some(packet)
    }

    /// Incomplete replay may execute missing effects live while its handler
    /// remains in reconstruction. Use the existing boundary execution scope
    /// for that capture, without enabling historical handler measurements.
    pub(crate) fn capture_for_record_in_scope(
        &self,
        scope: MiddlewareExecutionScope,
        carrier: MeasurementCarrier,
    ) -> Option<ObservabilityContext> {
        let owner = self.observation_owner.get()?;
        let mut packet = self.capture_measurements(
            owner.capture_in_scope(CaptureReason::Record, scope)?,
            carrier,
            &ByStatus::default(),
        )?;
        owner.offer(packet.clone());
        owner.attach_unit_measurements(&mut packet);
        Some(packet)
    }

    pub(crate) fn capture_pending_in_scope(
        &self,
        scope: MiddlewareExecutionScope,
        pending: &ByStatus<LatencyPopulation>,
    ) -> Option<ObservabilityContext> {
        let owner = self.observation_owner.get()?;
        let mut packet = self.capture_measurements(
            owner.capture_in_scope(CaptureReason::Record, scope)?,
            MeasurementCarrier::Output,
            pending,
        )?;
        owner.attach_unit_measurements(&mut packet);
        Some(packet)
    }

    pub fn offer_capture(&self, reason: CaptureReason) {
        if let (Some(owner), Some(packet)) = (
            self.observation_owner.get(),
            self.capture_observability(reason),
        ) {
            owner.offer(packet);
        }
    }

    /// Note a consumed envelope so downstream events capture reader position and origin.
    pub fn record_consumed<P: JournalPayload>(
        &self,
        envelope: &JournalRecord<P>,
        upstream_stage: StageId,
    ) {
        self.reader_seq.fetch_add(1, Ordering::Relaxed);
        *self.last_consumed_event_id.write().unwrap() = Some(*envelope.id());
        *self.last_consumed_writer.write().unwrap() =
            Some(envelope.envelope.provenance.journal.journal_writer_id);
        *self.last_consumed_vector_clock.write().unwrap() =
            Some(envelope.envelope.provenance.journal.vector_clock.clone());
        if let Some(record) = (envelope as &dyn Any).downcast_ref::<JournalRecord<ChainPayload>>() {
            if record.consumes_data_credit() {
                let event_type = record_descriptor(record);
                let mut counts = self.data_reader_seq_by_upstream_event_type.write().unwrap();
                *counts.entry((upstream_stage, event_type)).or_insert(0) += 1;
            }
        }
    }

    /// Note an emitted record for wide-event observability.
    pub fn record_emitted(&self, record: &JournalRecord<ChainPayload>) {
        self.writer_seq.fetch_add(1, Ordering::Relaxed);
        *self.last_emitted_event_id.write().unwrap() = Some(*record.id());
        *self.last_emitted_writer.write().unwrap() = Some(*record.writer_id());
    }

    /// Note a committed output record and increment the emitted counter.
    ///
    /// Use this for data/delivery records that represent a stage's outputs. Do not
    /// use it for observability-only records (e.g. metrics heartbeats).
    pub fn record_output_event(&self, record: &JournalRecord<ChainPayload>) {
        self.record_emitted(record);
        if record.consumes_data_credit() {
            let event_type = record_descriptor(record);
            let mut frontier = self.authored_data_frontier.write().unwrap();
            frontier.writer_seq = frontier.writer_seq.saturating_add(1);
            *frontier
                .writer_seq_by_event_type
                .entry(event_type)
                .or_insert(0) += 1;
            frontier.last_event_id = Some(*record.id());
        }
        self.events_emitted_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Note a physically committed Data row whose durable author is another
    /// stage. Forwarded pre-error rows remain emitted journal evidence and
    /// telemetry, but cannot advance this stage's authored transport frontier.
    pub fn record_forwarded_output_event(&self, record: &JournalRecord<ChainPayload>) {
        self.record_emitted(record);
        self.events_emitted_total.fetch_add(1, Ordering::Relaxed);
    }

    /// `StageInstrumentation::record_error_journal_output_event` counts a Data
    /// output that goes to the error journal as an emitted event of the stage.
    /// The typed counters of the data journal do not hold it. The counts of
    /// composite inputs and outputs come from those counters.
    pub fn record_error_journal_output_event(&self, record: &JournalRecord<ChainPayload>) {
        self.record_emitted(record);
        self.events_emitted_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn data_writer_seq_by_event_type(
        &self,
    ) -> BTreeMap<obzenflow_core::EventDescriptor, obzenflow_core::event::types::SeqNo> {
        self.authored_data_frontier
            .read()
            .unwrap()
            .writer_seq_by_event_type
            .iter()
            .map(|(event_type, count)| {
                (
                    event_type.clone(),
                    obzenflow_core::event::types::SeqNo(*count),
                )
            })
            .collect()
    }

    /// Snapshot the exact committed Data prefix authored by this stage.
    ///
    /// All three coordinates come from one lock acquisition so a terminal can
    /// never combine a count, per-type map, and last event from different
    /// frontiers.
    pub fn authored_data_frontier(
        &self,
    ) -> (
        SeqNo,
        BTreeMap<obzenflow_core::EventDescriptor, SeqNo>,
        Option<EventId>,
    ) {
        let frontier = self.authored_data_frontier.read().unwrap();
        (
            SeqNo(frontier.writer_seq),
            frontier
                .writer_seq_by_event_type
                .iter()
                .map(|(event_type, count)| (event_type.clone(), SeqNo(*count)))
                .collect(),
            frontier.last_event_id,
        )
    }

    /// `StageInstrumentation::invocation_started` marks the last processing duration
    /// unavailable, so a capture inside an invocation carries no duration of an earlier input.
    pub fn invocation_started(&self) {
        self.last_processing_time_available
            .store(false, Ordering::Relaxed);
    }

    pub(crate) fn measurements_refused(&self) -> bool {
        self.observation_owner
            .get()
            .is_some_and(|owner| !owner.measurements_allowed())
    }

    /// `StageInstrumentation::record_processing_time` counts one duration of the work of the
    /// stage on an input, in nanoseconds, in the population of `status`.
    pub fn record_processing_time(&self, duration: Duration, status: WorkStatus) {
        self.invocation_started();
        if self.measurements_refused() {
            return;
        }
        let mut times = self
            .processing_times
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let nanos = duration.as_nanos().min(u128::from(u64::MAX)) as u64;
        if self.config.enable_histograms {
            let millis =
                (duration.as_millis().min(u128::from(u64::MAX)) as u64).min(HISTOGRAM_MAX_MS);
            times.anomaly.saturating_record(millis);
        }
        times
            .populations
            .of_mut(status)
            .record(MetricsDuration::from_nanos(nanos));
        drop(times);
        self.last_processing_time_nanos
            .store(nanos, Ordering::Relaxed);
        self.last_processing_time_available
            .store(true, Ordering::Relaxed);
    }

    pub(crate) fn record_latency(&self, sample: MetricsDuration, status: WorkStatus) {
        if self.measurements_refused() {
            return;
        }
        self.latency_samples
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .of_mut(status)
            .record(sample);
    }

    pub(crate) fn settle_latency(&self, pending: &ByStatus<LatencyPopulation>) {
        if pending.is_empty() || self.measurements_refused() {
            return;
        }
        self.latency_samples
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .merge(pending);
    }

    /// The most-recent per-invocation processing duration. The output committer
    /// reads this to stamp `processing_info.processing_time` on a stage's outputs
    /// (FLOWIP-115f), replacing the deleted `TimingMiddleware` observer.
    pub fn last_processing_time(&self) -> Option<MetricsDuration> {
        self.last_processing_time_available
            .load(Ordering::Relaxed)
            .then(|| {
                MetricsDuration::from_nanos(self.last_processing_time_nanos.load(Ordering::Relaxed))
            })
    }

    /// Update the state label used in runtime snapshots, without driving the FSM.
    /// Re-observing the same state preserves its original entry time.
    pub fn transition_to_state(&self, new_state: &str) {
        let mut state = self.current_state.write().unwrap();
        let mut entered_at = self.state_entered_at.write().unwrap();
        let changed = state.as_str() != new_state;
        if changed {
            *state = new_state.to_string();
            *entered_at = Instant::now();
        }
        drop(entered_at);
        drop(state);
        if changed
            && matches!(
                new_state,
                "Completed" | "Drained" | "Failed" | "Cancelled" | "Terminated"
            )
        {
            self.offer_capture(CaptureReason::Final);
            for counter in self.call_counters.get().into_iter().flatten() {
                counter.offer_final();
            }
        }
    }

    /// Check if a duration is an anomaly (outlier)
    pub fn check_anomaly(&self, duration: Duration) -> bool {
        if !self.config.enable_anomaly_detection {
            return false;
        }

        let duration_ms = duration.as_millis() as u64;
        let times = self.processing_times.read().unwrap();
        let p99 = times.anomaly.value_at_quantile(QUANTILE_P99);

        // Consider it an anomaly if it's more than 3x the p99
        duration_ms > p99 * 3
    }

    /// Record an error occurrence with a specific ErrorKind.
    pub fn record_error(&self, kind: obzenflow_core::event::status::processing_status::ErrorKind) {
        self.errors_total.fetch_add(1, Ordering::Relaxed);
        let mut by_kind = self.errors_by_kind.write().unwrap();
        by_kind
            .entry(kind)
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_recovery_fact(&self, surface: &ControlSurface, fact: &RecoveryFact) {
        let mut units = self.control_by_unit.write().unwrap();
        ControlAccounting::entry(&mut units, surface)
            .retry
            .record(fact);
    }

    pub(crate) fn record_reproduced_control_fact(&self, payload: &ExecutionPayload) {
        let mut units = self.control_by_unit.write().unwrap();
        match payload {
            ExecutionPayload::CircuitBreaker(fact) => {
                ControlAccounting::entry(&mut units, fact.surface())
                    .circuit_breaker
                    .record(fact);
            }
            ExecutionPayload::RateLimiter(fact) => {
                ControlAccounting::entry(&mut units, fact.surface())
                    .rate_limiter
                    .record(fact);
            }
            _ => {}
        }
    }
}

use obzenflow_core::event::observability::{
    CaptureReason, MeasurementWindow, NoObservations, ObservabilityContext, ObservationRecord,
    ObservationRecorder, RuntimeObservability, TimingMeasurements,
};
use obzenflow_core::event::provenance::{ExecutionAccounting, RuntimeProvenance};
use std::error::Error;
/// Higher-order function for instrumented event processing
use std::future::Future;
use std::sync::Arc;

#[derive(Debug, Clone, Copy)]
pub(crate) struct HeldInput {
    since: Instant,
    status: WorkStatus,
}

impl HeldInput {
    pub(crate) fn new(since: Instant, status: WorkStatus) -> Self {
        Self { since, status }
    }

    pub(crate) fn release(self, instrumentation: &StageInstrumentation) {
        record_duration(instrumentation, self.since.elapsed(), self.status);
    }

    pub(crate) fn fail(self, instrumentation: &StageInstrumentation) {
        record_duration(instrumentation, self.since.elapsed(), WorkStatus::Error);
    }
}

pub(crate) fn work_status(outputs: &[ChainEvent]) -> WorkStatus {
    if outputs
        .iter()
        .any(|event| matches!(event.processing.status, ProcessingStatus::Error { .. }))
    {
        WorkStatus::Error
    } else {
        WorkStatus::Success
    }
}

pub(crate) fn latency_since(entry_time_ns: u64) -> Option<MetricsDuration> {
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64;
    now_ns
        .checked_sub(entry_time_ns)
        .map(MetricsDuration::from_nanos)
}

pub(crate) fn record_duration(
    instrumentation: &StageInstrumentation,
    duration: Duration,
    status: WorkStatus,
) {
    instrumentation.record_processing_time(duration, status);
    if instrumentation.check_anomaly(duration) {
        instrumentation
            .anomalies_total
            .fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) async fn process_with_instrumentation<T, F, Fut>(
    instrumentation: &Arc<StageInstrumentation>,
    f: F,
) -> Result<T, Box<dyn Error + Send + Sync>>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, Box<dyn Error + Send + Sync>>>,
{
    instrumentation.invocation_started();
    instrumentation
        .in_flight_count
        .fetch_add(1, Ordering::Relaxed);
    let result = f().await;
    instrumentation
        .in_flight_count
        .fetch_sub(1, Ordering::Relaxed);
    if result.is_ok() {
        instrumentation
            .events_processed_total
            .fetch_add(1, Ordering::Relaxed);
    }
    result
}

pub(crate) async fn process_input_with_instrumentation<T, F, Fut>(
    instrumentation: &Arc<StageInstrumentation>,
    stage_type: obzenflow_core::event::context::StageType,
    f: F,
) -> Result<T, Box<dyn Error + Send + Sync>>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, Box<dyn Error + Send + Sync>>>,
{
    if stage_type != obzenflow_core::event::context::StageType::Sink {
        return process_with_instrumentation(instrumentation, f).await;
    }
    instrumentation.invocation_started();
    instrumentation
        .events_processed_total
        .fetch_add(1, Ordering::Relaxed);
    instrumentation
        .in_flight_count
        .fetch_add(1, Ordering::Relaxed);
    let result = f().await;
    instrumentation
        .in_flight_count
        .fetch_sub(1, Ordering::Relaxed);
    result
}

/// Terminal accounting comes from the stage owner at the terminal boundary.
pub fn snapshot_stage_accounting(instrumentation: &StageInstrumentation) -> ExecutionAccounting {
    instrumentation.snapshot().accounting
}

#[cfg(test)]
mod tests {
    use super::{latency_since, StageInstrumentation};
    use crate::execution::{RuntimeExecution, RuntimeMode};
    use obzenflow_core::event::identity::JournalWriterId;
    use obzenflow_core::event::observability::CaptureReason;
    use obzenflow_core::event::status::processing_status::ErrorKind;
    use obzenflow_core::event::{ChainEventFactory, ChainPayload};
    use obzenflow_core::metrics::{DurationBuckets, WorkStatus};
    use obzenflow_core::time::MetricsDuration;
    use obzenflow_core::{
        EventType, FlowId, JournalId, JournalRecord, ReaderGeneration, StageId, WriterId,
    };
    use std::sync::Arc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn bound(execution: &RuntimeExecution) -> Arc<StageInstrumentation> {
        let instrumentation = Arc::new(StageInstrumentation::new());
        instrumentation.bind_observations(FlowId::new(), StageId::new().into(), execution);
        instrumentation
    }

    fn now_ns() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    #[test]
    fn timing_capture_fixed_durations_returns_counts() {
        let instrumentation = bound(&RuntimeExecution::new(RuntimeMode::Live, None));
        for duration in [
            Duration::from_micros(44),
            Duration::from_micros(900),
            Duration::from_micros(5_900),
            Duration::from_millis(14_900),
            Duration::from_secs(61),
            Duration::from_secs(601),
        ] {
            instrumentation.record_processing_time(duration, WorkStatus::Success);
        }
        let timing = instrumentation
            .capture_observability(CaptureReason::Record)
            .unwrap()
            .runtime
            .unwrap()
            .timing
            .unwrap();
        let mut expected = [0u64; DurationBuckets::LEN];
        expected[0] = 1;
        expected[2] = 1;
        expected[4] = 1;
        expected[14] = 1;
        expected[16] = 1;
        assert_eq!(timing.success.processing_time_buckets.counts(), &expected);
        assert_eq!(timing.success.processing_time_count, 6);
        assert_eq!(
            timing.success.processing_time_sum_nanos,
            (44 + 900 + 5_900) * 1_000 + (14_900 + 61_000 + 601_000) * 1_000_000
        );
        assert!(timing.error.is_none());
    }

    #[test]
    fn latency_earlier_process_entry_counts_sample() {
        let instrumentation = bound(&RuntimeExecution::new(RuntimeMode::Live, None));
        let sample = latency_since(now_ns() - 61_000_000_000).unwrap();
        assert!(sample >= MetricsDuration::from_secs(61));
        instrumentation.record_latency(sample, WorkStatus::Success);
        let latency = instrumentation
            .capture_observability(CaptureReason::Record)
            .unwrap()
            .runtime
            .unwrap()
            .latency
            .unwrap();
        assert_eq!(latency.success.flow_latency_count, 1);
        assert_eq!(latency.success.flow_latency_buckets.counts()[16], 1);
    }

    #[test]
    fn latency_backward_clock_counts_nothing() {
        assert!(latency_since(now_ns() + 60_000_000_000).is_none());
    }

    #[test]
    fn latency_reconstructing_stage_counts_nothing() {
        let instrumentation = bound(&RuntimeExecution::resume_for_test(ReaderGeneration(1)));
        instrumentation.record_latency(MetricsDuration::from_millis(3), WorkStatus::Success);
        assert!(instrumentation.latency_samples.read().unwrap().is_empty());
        instrumentation.record_processing_time(Duration::from_millis(3), WorkStatus::Success);
        assert_eq!(
            instrumentation
                .processing_times
                .read()
                .unwrap()
                .populations
                .success
                .processing_time_count,
            0
        );
    }

    #[test]
    fn repeated_state_observation_preserves_state_age() {
        use std::time::{Duration, Instant};

        let instrumentation = StageInstrumentation::new();
        let entered = Instant::now() - Duration::from_secs(60);
        *instrumentation.state_entered_at.write().unwrap() = entered;
        instrumentation.transition_to_state("Created");
        assert_eq!(*instrumentation.state_entered_at.read().unwrap(), entered);
        assert_eq!(*instrumentation.current_state.read().unwrap(), "Created");
        assert!(
            instrumentation
                .state_entered_at
                .read()
                .unwrap()
                .elapsed()
                .as_millis()
                >= 60_000
        );

        let before_transition = Instant::now();
        instrumentation.transition_to_state("Running");
        assert!(*instrumentation.state_entered_at.read().unwrap() >= before_transition);
        assert_eq!(*instrumentation.current_state.read().unwrap(), "Running");
    }

    #[test]
    fn record_error_updates_totals_and_by_kind() {
        let instrumentation = StageInstrumentation::new();

        // No errors initially
        let initial = instrumentation.snapshot();
        assert_eq!(initial.accounting.errors_total, 0);
        assert!(initial.accounting.errors_by_kind.is_empty());

        // Record one Domain error and two Timeout errors
        instrumentation.record_error(ErrorKind::Domain);
        instrumentation.record_error(ErrorKind::Timeout);
        instrumentation.record_error(ErrorKind::Timeout);

        let snapshot = instrumentation.snapshot();
        assert_eq!(snapshot.accounting.errors_total, 3);
        assert_eq!(
            snapshot.accounting.errors_by_kind.get(&ErrorKind::Domain),
            Some(&1)
        );
        assert_eq!(
            snapshot.accounting.errors_by_kind.get(&ErrorKind::Timeout),
            Some(&2)
        );
    }

    #[test]
    fn consumed_type_counter_uses_the_delivering_reader_not_the_preserved_event_author() {
        let instrumentation = StageInstrumentation::new();
        let author = StageId::new();
        let physical_upstream = StageId::new();
        let event = ChainEventFactory::data_event(
            WriterId::from(author),
            "checkout.command",
            std::num::NonZeroU32::MIN,
            serde_json::json!({}),
        );
        let envelope =
            JournalRecord::<ChainPayload>::new(JournalWriterId::from(JournalId::new()), event);

        instrumentation.record_consumed(&envelope, physical_upstream);

        assert_eq!(
            instrumentation
                .snapshot()
                .accounting
                .data_inputs_by_upstream_event_type,
            vec![
                obzenflow_core::event::provenance::UpstreamEventTypeCountContext {
                    event_kind: obzenflow_core::event::payloads::chain_payload::EventKind::Fact,
                    payload_schema_version: std::num::NonZeroU32::MIN,
                    upstream: physical_upstream,
                    event_type: EventType::from("checkout.command"),
                    total: 1,
                }
            ]
        );
    }

    #[test]
    fn error_journal_data_is_excluded_from_typed_data_output_counters() {
        let instrumentation = StageInstrumentation::new();
        let event = ChainEventFactory::data_event(
            WriterId::from(StageId::new()),
            "checkout.failed",
            std::num::NonZeroU32::MIN,
            serde_json::json!({}),
        );

        instrumentation
            .record_error_journal_output_event(&JournalRecord::new(JournalWriterId::new(), event));

        let snapshot = instrumentation.snapshot();
        assert_eq!(snapshot.accounting.events_emitted_total, 1);
        assert!(snapshot.accounting.data_outputs_by_event_type.is_empty());
    }
}
