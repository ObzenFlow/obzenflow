// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! This module contains the optional observation packets. Live handoff and committed attachments
//! carry these packets.

use super::payloads::execution_payload::CircuitState;
use super::types::DurationMs;
use crate::ai::LlmObservability;
use crate::id::FlowId;
use crate::metrics::ControlSurface;
use crate::time::MetricsDuration;
use crate::{EventId, ReaderGeneration, StageId, StageKey, WriterId};
use serde::{Deserialize, Serialize};

mod validation;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureScope {
    pub flow_id: FlowId,
    pub resume_generation: ReaderGeneration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CaptureSeq(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CaptureReason {
    Record,
    Initial,
    Periodic,
    Final,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureStamp {
    pub capture_scope: CaptureScope,
    pub observer: WriterId,
    pub capture_seq: CaptureSeq,
    pub capture_reason: CaptureReason,
    pub observed_at_ms: u64,
}

/// Forwarding preserves the capture stamp of the existing measurement families.
/// The runtime snapshot carries its own stamp because the appending stage can
/// differ from that owner. Backend views select each populated family separately.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservabilityContext {
    pub capture: CaptureStamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime: Option<RuntimeObservability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_snapshot: Option<RuntimeSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub processing_time: Option<MetricsDuration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<MetricsSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sli: Option<SliSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub records: Vec<ObservationRecord>,
}

impl ObservabilityContext {
    pub fn new(capture: CaptureStamp) -> Self {
        Self {
            capture,
            runtime: None,
            runtime_snapshot: None,
            processing_time: None,
            metrics: None,
            sli: None,
            records: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.runtime.is_none()
            && self.runtime_snapshot.is_none()
            && self.processing_time.is_none()
            && self.metrics.is_none()
            && self.sli.is_none()
            && self.records.is_empty()
    }

    /// Retain only evidence captured by the requested owner. The surrounding
    /// packet's owner does not determine ownership of its runtime snapshot.
    pub fn for_observer(&self, observer: WriterId) -> Option<Self> {
        let snapshot = self
            .runtime_snapshot
            .as_ref()
            .filter(|snapshot| snapshot.capture.observer == observer);
        let mut packet = if self.capture.observer == observer {
            self.clone()
        } else {
            Self::new(snapshot?.capture)
        };
        packet.runtime_snapshot = snapshot.cloned();
        (!packet.is_empty()).then_some(packet)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, strum_macros::IntoStaticStr)]
#[strum(prefix = "records.")]
#[serde(
    tag = "observation_type",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum ObservationRecord {
    Llm {
        metadata: LlmObservability,
    },
    CircuitBreakerMeasurements(CircuitBreakerMeasurements),
    RateLimiterMeasurements(RateLimiterMeasurements),
    EffectCallMeasurements(EffectCallMeasurements),
    CircuitBreakerSummary {
        unit: StageKey,
        #[serde(flatten)]
        surface: ControlSurface,
        window_duration_s: u64,
        requests_processed: u64,
        requests_rejected: u64,
        observed_state: CircuitState,
        rejection_rate: f64,
    },
    RateLimiterActivity {
        unit: StageKey,
        #[serde(flatten)]
        surface: ControlSurface,
        window_ms: u64,
        delayed_events: u64,
        delay_ms_total: u64,
        delay_ms_max: u64,
        limit_rate: f64,
    },
    RateLimiterUtilisation {
        unit: StageKey,
        #[serde(flatten)]
        surface: ControlSurface,
        utilization_percent: f64,
        events_in_window: u64,
        window_size_ms: u64,
    },
    ResourceUsage {
        cpu_percent: f64,
        memory_bytes: u64,
        thread_count: Option<u32>,
    },
    HttpPull(self::http::HttpPullMeasurements),
    SourceRemaining(self::http::SourceRemaining),
    AiChunkingWork {
        rerender_attempts_total: u64,
        max_decomposition_depth_reached: u32,
        budget_overhead_tokens: u64,
        excluded_items: Vec<usize>,
    },
    StageHeartbeat {
        activity: StageActivity,
        handler_blocked_ms: Option<DurationMs>,
        last_consumed_event_id: Option<EventId>,
        last_output_event_id: Option<EventId>,
    },
    HttpSurface {
        snapshot: self::http::HttpSurfaceMetricsSnapshot,
    },
}

impl ObservationRecord {
    pub(crate) fn capture(&self) -> Option<CaptureStamp> {
        match self {
            Self::CircuitBreakerMeasurements(measurements) => measurements.capture,
            Self::RateLimiterMeasurements(measurements) => measurements.capture,
            Self::EffectCallMeasurements(measurements) => measurements.capture,
            _ => None,
        }
    }

    /// `ObservationRecord::with_capture` returns a copy of the record with the stamp `capture`.
    /// Only the measurement records of a unit take the stamp.
    pub fn with_capture(&self, capture: Option<CaptureStamp>) -> Self {
        let mut record = self.clone();
        match &mut record {
            Self::CircuitBreakerMeasurements(measurements) => measurements.capture = capture,
            Self::RateLimiterMeasurements(measurements) => measurements.capture = capture,
            Self::EffectCallMeasurements(measurements) => measurements.capture = capture,
            _ => {}
        }
        record
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StageActivity {
    /// Supervisor is polling for events (dispatch loop is running normally).
    Polling,
    /// Handler is processing an event.
    Processing {
        event_id: EventId,
        elapsed_ms: DurationMs,
    },
    /// `Calling` is the activity of a stage while its handler waits for the reply of a bound
    /// system to a call. The handler holds its input during the call.
    Calling {
        event_id: EventId,
        elapsed_ms: DurationMs,
    },
    /// The canonical deterministic merge is waiting on a quiet input
    /// (FLOWIP-095d). This is idle-by-rule, never hung: an ordered fan-in
    /// delivers nothing while any non-exhausted input has no head. `upstream`
    /// names an input being waited on so operators can debug rate coupling.
    WaitingOnQuietInput { upstream: Option<StageId> },
    /// An effect call is waiting before its next attempt, on an open circuit
    /// breaker or a retry backoff. The wait is deliberate and adds no blocked
    /// time.
    WaitingToRetry,
    /// The stage waits for the permit of a rate limiter. This wait adds no
    /// blocked time.
    WaitingForLimiter,
    /// The stage waits for downstream credits before an append.
    Backpressured,
    /// Stage is draining.
    Draining,
    /// Stage has completed.
    Completed,
}

impl StageActivity {
    pub fn kind(&self) -> StageActivityKind {
        match self {
            Self::Polling => StageActivityKind::Polling,
            Self::Processing { .. } => StageActivityKind::Processing,
            Self::Calling { .. } => StageActivityKind::Calling,
            Self::WaitingOnQuietInput { .. } => StageActivityKind::WaitingOnQuietInput,
            Self::WaitingToRetry => StageActivityKind::WaitingToRetry,
            Self::WaitingForLimiter => StageActivityKind::WaitingForLimiter,
            Self::Backpressured => StageActivityKind::Backpressured,
            Self::Draining => StageActivityKind::Draining,
            Self::Completed => StageActivityKind::Completed,
        }
    }
}

/// `StageActivityKind` is the state of a stage without its details. Its code is
/// the value of `obzenflow_stage_activity_state`. Its label is the `state` label
/// of `obzenflow_stage_activity_seconds_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StageActivityKind {
    Polling,
    Processing,
    Draining,
    Completed,
    WaitingOnQuietInput,
    WaitingToRetry,
    WaitingForLimiter,
    Backpressured,
    Calling,
}

impl StageActivityKind {
    pub const ALL: [Self; 9] = [
        Self::Polling,
        Self::Processing,
        Self::Draining,
        Self::Completed,
        Self::WaitingOnQuietInput,
        Self::WaitingToRetry,
        Self::WaitingForLimiter,
        Self::Backpressured,
        Self::Calling,
    ];

    pub fn code(self) -> u8 {
        match self {
            Self::Polling => 0,
            Self::Processing => 1,
            Self::Draining => 2,
            Self::Completed => 3,
            Self::WaitingOnQuietInput => 4,
            Self::WaitingToRetry => 5,
            Self::WaitingForLimiter => 6,
            Self::Backpressured => 7,
            Self::Calling => 8,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Polling => "polling",
            Self::Processing => "processing",
            Self::Draining => "draining",
            Self::Completed => "completed",
            Self::WaitingOnQuietInput => "waiting_on_quiet_input",
            Self::WaitingToRetry => "waiting_to_retry",
            Self::WaitingForLimiter => "waiting_for_limiter",
            Self::Backpressured => "backpressured",
            Self::Calling => "calling",
        }
    }
}

/// `StageActivitySeconds` holds the seconds that a stage spent in each state
/// since it started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct StageActivitySeconds {
    seconds: [f64; 9],
}

impl StageActivitySeconds {
    pub fn from_fn(mut seconds_of: impl FnMut(StageActivityKind) -> f64) -> Self {
        Self {
            seconds: StageActivityKind::ALL.map(&mut seconds_of),
        }
    }

    pub fn get(&self, kind: StageActivityKind) -> f64 {
        self.seconds[usize::from(kind.code())]
    }

    pub fn iter(&self) -> impl Iterator<Item = (StageActivityKind, f64)> + '_ {
        StageActivityKind::ALL
            .into_iter()
            .map(|kind| (kind, self.get(kind)))
    }
}

/// `StageLivenessState` is the liveness of a stage at a heartbeat tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StageLivenessState {
    /// `Healthy` is the state when the handler holds no input longer than the warning threshold.
    Healthy,
    /// `Suspect` is the state when the handler holds one input longer than the warning threshold.
    Suspect,
    /// `Stalled` is the state when the handler holds one input longer than the stall threshold.
    Stalled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeLivenessState {
    /// Edge is healthy: data is flowing or the edge is idle within expected bounds.
    Healthy,
    /// Edge is idle: no data observed recently, but the stage is alive.
    Idle,
    /// `Suspect` is the state when the handler of the reader holds one input longer than the
    /// warning threshold.
    Suspect,
    /// Edge appears stalled: handler may be hung or upstream may be down.
    Stalled,
}

/// Offering a sample has no journal, acknowledgement, or publication capability.
pub trait ObservationSink: Send + Sync {
    fn offer(&self, observation: ObservabilityContext) -> ObservationOffer;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationOffer {
    Accepted,
    Dropped,
}

/// A runtime-owner capability installed on existing handler/middleware seams.
/// It stamps and offers optional evidence without publication or acknowledgement.
pub trait ObservationRecorder: Send + Sync + std::fmt::Debug {
    fn observe(&self, record: ObservationRecord);
    fn observe_with_reason(&self, record: ObservationRecord, _reason: CaptureReason) {
        self.observe(record);
    }
}

#[derive(Debug, Default)]
pub struct NoObservations;
impl ObservationRecorder for NoObservations {
    fn observe(&self, _record: ObservationRecord) {}
}

pub trait ObservationSource: Send + Sync {
    fn active_scope(&self) -> Option<CaptureScope> {
        None
    }
    fn snapshot(&self) -> Vec<ObservabilityContext>;
}

pub mod call_measurements;
pub mod control_measurements;
pub mod families;
pub mod http;
pub mod measurement_snapshots;
pub mod runtime_observability;
pub mod runtime_snapshot;

pub use call_measurements::{CallDurations, EffectCallMeasurements};
pub use control_measurements::{CircuitBreakerMeasurements, RateLimiterMeasurements};
pub use families::{observation_families, ObservationFamily, ObservationSubject};
pub use http::*;

impl From<SourceRemaining> for ObservationRecord {
    fn from(remaining: SourceRemaining) -> Self {
        Self::SourceRemaining(remaining)
    }
}
pub use measurement_snapshots::{MetricsSnapshot, SliSnapshot};
pub use runtime_observability::{
    FlowLatency, LatencyPopulation, MeasurementWindow, RuntimeObservability, TimingMeasurements,
    TimingPopulation,
};
pub use runtime_snapshot::{ExecutionProgress, RuntimeSnapshot};
