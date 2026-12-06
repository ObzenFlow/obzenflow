// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Protected execution accounting. These counts survive observation omission.

use crate::event::payloads::execution_payload::{
    CircuitBreakerFact, CircuitBreakerHealthClassification, ControlSurface, ControlSurfaceLabel,
    RateLimiterFact, RecoveryFact, RetryStopReason,
};
use crate::event::status::processing_status::ErrorKind;
use crate::{EventType, StageId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeProvenance {
    pub accounting: ExecutionAccounting,
}

/// Counts retain their existing physical input/output populations. In particular,
/// composite protocol and framework effect rows are not erased by the `fact` kind.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionAccounting {
    pub events_processed_total: u64,
    pub events_accumulated_total: u64,
    pub events_emitted_total: u64,
    pub errors_total: u64,
    pub failures_total: u64,
    pub errors_by_kind: HashMap<ErrorKind, u64>,
    pub data_outputs_by_event_type: Vec<EventTypeCountContext>,
    pub data_inputs_by_upstream_event_type: Vec<UpstreamEventTypeCountContext>,
    pub control_by_unit: Vec<ControlAccounting>,
}

impl ExecutionAccounting {
    /// `ExecutionAccounting::control_mut` gives the counts of the unit on `surface`, and adds an
    /// empty entry for that unit when the stage has none. The entries stay in the order of their
    /// surfaces.
    pub fn control_mut(&mut self, surface: &ControlSurface) -> &mut ControlAccounting {
        let index = match self
            .control_by_unit
            .binary_search_by(|entry| entry.surface.cmp(surface))
        {
            Ok(index) => index,
            Err(index) => {
                self.control_by_unit
                    .insert(index, ControlAccounting::new(surface.clone()));
                index
            }
        };
        &mut self.control_by_unit[index]
    }
}

/// `ControlAccounting` holds the counts of the committed control facts of one protected unit of a
/// stage. The breaker and limiter counts hold only the facts that a run reproduces from its
/// recording.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "ControlAccountingWire")]
pub struct ControlAccounting {
    pub surface: ControlSurface,
    pub retry: RetryAccounting,
    pub circuit_breaker: CircuitBreakerAccounting,
    pub rate_limiter: RateLimiterAccounting,
}

impl ControlAccounting {
    /// `ControlAccounting::new` gives the zero counts of the unit on `surface`.
    pub fn new(surface: ControlSurface) -> Self {
        Self {
            surface,
            retry: RetryAccounting::default(),
            circuit_breaker: CircuitBreakerAccounting::default(),
            rate_limiter: RateLimiterAccounting::default(),
        }
    }

    /// `ControlAccounting::is_empty` is true when no fact has been counted.
    pub fn is_empty(&self) -> bool {
        self.retry.is_empty() && self.circuit_breaker.is_empty() && self.rate_limiter.is_empty()
    }

    /// `ControlAccounting::add_counts` adds the counts of `other` to these counts.
    pub fn add_counts(&mut self, other: &Self) {
        self.retry.add_counts(&other.retry);
        self.circuit_breaker.add_counts(&other.circuit_breaker);
        self.rate_limiter.add_counts(&other.rate_limiter);
    }
}

impl Serialize for ControlAccounting {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeStruct};
        if let Some(refusal) = self.surface.write_refusal() {
            return Err(S::Error::custom(refusal));
        }
        let mut state = serializer.serialize_struct("ControlAccounting", 5)?;
        state.serialize_field("surface", self.surface.label())?;
        state.serialize_field("effect_type", self.surface.effect_type_label())?;
        state.serialize_field("retry", &self.retry)?;
        state.serialize_field("circuit_breaker", &self.circuit_breaker)?;
        state.serialize_field("rate_limiter", &self.rate_limiter)?;
        state.end()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlAccountingWire {
    surface: ControlSurfaceLabel,
    effect_type: String,
    retry: RetryAccounting,
    circuit_breaker: CircuitBreakerAccounting,
    rate_limiter: RateLimiterAccounting,
}

impl TryFrom<ControlAccountingWire> for ControlAccounting {
    type Error = String;

    fn try_from(wire: ControlAccountingWire) -> Result<Self, Self::Error> {
        Ok(Self {
            surface: ControlSurface::from_fields(wire.surface, wire.effect_type)?,
            retry: wire.retry,
            circuit_breaker: wire.circuit_breaker,
            rate_limiter: wire.rate_limiter,
        })
    }
}

/// `CircuitBreakerAccounting` holds the counts of the `opened` and `call_classified` facts of one
/// breaker.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircuitBreakerAccounting {
    pub opened_total: u64,
    pub calls_by_health: BTreeMap<CircuitBreakerHealthClassification, u64>,
    pub slow_total: u64,
}

impl CircuitBreakerAccounting {
    /// `CircuitBreakerAccounting::record` adds one breaker fact to the counts.
    pub fn record(&mut self, fact: &CircuitBreakerFact) {
        match fact {
            CircuitBreakerFact::Opened { .. } => {
                self.opened_total = self.opened_total.saturating_add(1);
            }
            CircuitBreakerFact::AttemptSettled {
                health_classification,
                slow,
                ..
            } => {
                let total = self
                    .calls_by_health
                    .entry(*health_classification)
                    .or_insert(0);
                *total = total.saturating_add(1);
                if *slow {
                    self.slow_total = self.slow_total.saturating_add(1);
                }
            }
            CircuitBreakerFact::Closed { .. }
            | CircuitBreakerFact::Rejected { .. }
            | CircuitBreakerFact::HalfOpen { .. }
            | CircuitBreakerFact::StateChanged { .. } => {}
        }
    }

    /// `CircuitBreakerAccounting::calls` gives the calls that the breaker classified as `health`.
    pub fn calls(&self, health: CircuitBreakerHealthClassification) -> u64 {
        self.calls_by_health.get(&health).copied().unwrap_or(0)
    }

    /// `CircuitBreakerAccounting::requests_total` gives the classified calls of every class.
    pub fn requests_total(&self) -> u64 {
        self.calls_by_health
            .values()
            .fold(0, |total, calls| total.saturating_add(*calls))
    }

    /// `CircuitBreakerAccounting::successes_total` gives the calls classified as a success.
    pub fn successes_total(&self) -> u64 {
        self.calls(CircuitBreakerHealthClassification::Success)
    }

    /// `CircuitBreakerAccounting::failures_total` gives the calls classified as a transient or a
    /// permanent failure.
    pub fn failures_total(&self) -> u64 {
        self.calls(CircuitBreakerHealthClassification::TransientFailure)
            .saturating_add(self.calls(CircuitBreakerHealthClassification::PermanentFailure))
    }

    /// `CircuitBreakerAccounting::is_empty` is true when no breaker fact has been counted.
    pub fn is_empty(&self) -> bool {
        self.opened_total == 0 && self.calls_by_health.is_empty() && self.slow_total == 0
    }

    /// `CircuitBreakerAccounting::add_counts` adds the counts of `other` to these counts.
    pub fn add_counts(&mut self, other: &Self) {
        self.opened_total = self.opened_total.saturating_add(other.opened_total);
        self.slow_total = self.slow_total.saturating_add(other.slow_total);
        for (health, total) in &other.calls_by_health {
            let current = self.calls_by_health.entry(*health).or_insert(0);
            *current = current.saturating_add(*total);
        }
    }
}

/// `RateLimiterAccounting` holds the counts of the `wait_started` facts of one limiter, and the
/// sum of the first wait in milliseconds that each fact records.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimiterAccounting {
    pub delayed_total: u64,
    pub delay_ms_total: u64,
}

impl RateLimiterAccounting {
    /// `RateLimiterAccounting::record` adds one limiter fact to the counts.
    pub fn record(&mut self, fact: &RateLimiterFact) {
        match fact {
            RateLimiterFact::Delayed { delay_ms, .. } => {
                self.delayed_total = self.delayed_total.saturating_add(1);
                self.delay_ms_total = self.delay_ms_total.saturating_add(*delay_ms);
            }
            RateLimiterFact::ModeChange { .. } | RateLimiterFact::ConfigChanged { .. } => {}
        }
    }

    /// `RateLimiterAccounting::is_empty` is true when no limiter fact has been counted.
    pub fn is_empty(&self) -> bool {
        self.delayed_total == 0 && self.delay_ms_total == 0
    }

    /// `RateLimiterAccounting::add_counts` adds the counts of `other` to these counts.
    pub fn add_counts(&mut self, other: &Self) {
        self.delayed_total = self.delayed_total.saturating_add(other.delayed_total);
        self.delay_ms_total = self.delay_ms_total.saturating_add(other.delay_ms_total);
    }
}

/// Counts of the retry facts a stage committed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryAccounting {
    pub scheduled_total: u64,
    pub calls_by_outcome: BTreeMap<RetryCallOutcome, u64>,
    pub backoff_ms_total: u64,
}

impl RetryAccounting {
    /// Adds one committed recovery fact to the counts.
    pub fn record(&mut self, fact: &RecoveryFact) {
        match fact {
            RecoveryFact::RetryScheduled { .. } => {
                self.scheduled_total = self.scheduled_total.saturating_add(1);
            }
            RecoveryFact::RetrySucceeded { .. } => self.count_call(RetryCallOutcome::Succeeded),
            RecoveryFact::RetryStoppedNonRetryable { .. } => {
                self.count_call(RetryCallOutcome::NotRetryable)
            }
            RecoveryFact::RetryExhausted { reason, .. } => {
                self.count_call(RetryCallOutcome::GaveUp(*reason))
            }
            RecoveryFact::RecoveryCompleted {
                backoff_elapsed_ms, ..
            } => {
                self.backoff_ms_total = self.backoff_ms_total.saturating_add(*backoff_elapsed_ms);
            }
            RecoveryFact::AttemptCompleted { .. } => {}
        }
    }

    /// Calls that ended in `outcome`.
    pub fn calls(&self, outcome: RetryCallOutcome) -> u64 {
        self.calls_by_outcome.get(&outcome).copied().unwrap_or(0)
    }

    /// True when no retry fact has been counted.
    pub fn is_empty(&self) -> bool {
        self.scheduled_total == 0 && self.calls_by_outcome.is_empty() && self.backoff_ms_total == 0
    }

    /// Adds `other`'s counts to these.
    pub fn add_counts(&mut self, other: &Self) {
        self.scheduled_total = self.scheduled_total.saturating_add(other.scheduled_total);
        self.backoff_ms_total = self.backoff_ms_total.saturating_add(other.backoff_ms_total);
        for (outcome, total) in &other.calls_by_outcome {
            let current = self.calls_by_outcome.entry(*outcome).or_insert(0);
            *current = current.saturating_add(*total);
        }
    }

    fn count_call(&mut self, outcome: RetryCallOutcome) {
        let total = self.calls_by_outcome.entry(outcome).or_insert(0);
        *total = total.saturating_add(1);
    }
}

/// How a call that retried, waited or gave up ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryCallOutcome {
    Succeeded,
    NotRetryable,
    #[serde(untagged)]
    GaveUp(RetryStopReason),
}

impl RetryCallOutcome {
    pub const ALL: [Self; 6] = [
        Self::Succeeded,
        Self::NotRetryable,
        Self::GaveUp(RetryStopReason::AttemptLimit),
        Self::GaveUp(RetryStopReason::AttemptStartWindow),
        Self::GaveUp(RetryStopReason::CircuitNoLongerClosed),
        Self::GaveUp(RetryStopReason::OutageWaitLimit),
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::NotRetryable => "not_retryable",
            Self::GaveUp(reason) => reason.as_str(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventTypeCountContext {
    pub event_type: EventType,
    pub event_kind: crate::event::EventKind,
    pub payload_schema_version: std::num::NonZeroU32,
    pub total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpstreamEventTypeCountContext {
    pub upstream: StageId,
    pub event_type: EventType,
    pub event_kind: crate::event::EventKind,
    pub payload_schema_version: std::num::NonZeroU32,
    pub total: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_accounting_round_trip_returns_equal() {
        let mut accounting = ExecutionAccounting::default();
        let effect = ControlSurface::Effect {
            effect_type: "payment.authorize".into(),
        };
        let entry = accounting.control_mut(&effect);
        entry.retry.scheduled_total = 3;
        entry.retry.backoff_ms_total = 5_463;
        entry.circuit_breaker.opened_total = 1;
        entry
            .circuit_breaker
            .calls_by_health
            .insert(CircuitBreakerHealthClassification::Success, 22);
        entry.circuit_breaker.slow_total = 4;
        entry.rate_limiter.delayed_total = 19;
        entry.rate_limiter.delay_ms_total = 15_943;
        accounting
            .control_mut(&ControlSurface::SourcePoll)
            .retry
            .scheduled_total = 1;
        let encoded = serde_json::to_value(&accounting).unwrap();
        assert_eq!(encoded["control_by_unit"][0]["surface"], "source_poll");
        assert_eq!(encoded["control_by_unit"][0]["effect_type"], "");
        assert_eq!(encoded["control_by_unit"][1]["surface"], "effect");
        assert_eq!(
            serde_json::from_value::<ExecutionAccounting>(encoded).unwrap(),
            accounting
        );
    }

    #[test]
    fn retry_outcomes_round_trip_as_labels() {
        let accounting = RetryAccounting {
            scheduled_total: 1,
            calls_by_outcome: RetryCallOutcome::ALL.into_iter().zip(1..).collect(),
            backoff_ms_total: 250,
        };
        let json = serde_json::to_value(&accounting).unwrap();
        let mut keys: Vec<&str> = json["calls_by_outcome"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let mut labels = RetryCallOutcome::ALL.map(RetryCallOutcome::as_str);
        keys.sort_unstable();
        labels.sort_unstable();
        assert_eq!(keys, labels);
        assert_eq!(
            serde_json::from_value::<RetryAccounting>(json).unwrap(),
            accounting
        );
    }
}
