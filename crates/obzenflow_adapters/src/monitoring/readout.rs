// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::middleware::control::ControlPolicySamples;
use obzenflow_core::event::payloads::execution_payload::CircuitState;
use obzenflow_core::event::provenance::{CircuitBreakerAccounting, RateLimiterAccounting};
use obzenflow_core::metrics::{AppMetricsSnapshot, ControlUnit};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct BreakerCounts {
    pub(crate) requests_total: u64,
    pub(crate) opened_total: u64,
    pub(crate) successes_total: u64,
    pub(crate) failures_total: u64,
    pub(crate) slow_total: u64,
}

impl BreakerCounts {
    fn recorded(counts: &CircuitBreakerAccounting) -> Self {
        Self {
            requests_total: counts.requests_total(),
            opened_total: counts.opened_total,
            successes_total: counts.successes_total(),
            failures_total: counts.failures_total(),
            slow_total: counts.slow_total,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct BreakerLive {
    pub(crate) rejections_total: u64,
    pub(crate) rejection_rate: f64,
    pub(crate) consecutive_failures: u64,
    pub(crate) time_in_closed_seconds: f64,
    pub(crate) time_in_open_seconds: f64,
    pub(crate) time_in_half_open_seconds: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct BreakerReadout {
    pub(crate) state: Option<CircuitState>,
    pub(crate) counts: Option<BreakerCounts>,
    pub(crate) live: Option<BreakerLive>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct LimiterCounts {
    pub(crate) delayed_total: u64,
    pub(crate) delay_ms_total: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct LimiterLive {
    pub(crate) events_total: u64,
    pub(crate) tokens_consumed_total: f64,
    pub(crate) utilization: Option<f64>,
    pub(crate) bucket_tokens: f64,
    pub(crate) bucket_capacity: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct LimiterReadout {
    pub(crate) counts: Option<LimiterCounts>,
    pub(crate) live: Option<LimiterLive>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ControlReadout {
    pub(crate) breakers: BTreeMap<ControlUnit, BreakerReadout>,
    pub(crate) limiters: BTreeMap<ControlUnit, LimiterReadout>,
}

pub(crate) fn control_readout(
    app: &AppMetricsSnapshot,
    samples: Option<&ControlPolicySamples>,
) -> ControlReadout {
    let mut readout = ControlReadout::default();
    let mut sampled = BTreeSet::new();
    for (unit, sample) in samples.iter().flat_map(|samples| &samples.breakers) {
        sampled.insert(unit.clone());
        let Some(sample) = sample else {
            continue;
        };
        let recorded = app
            .circuit_breaker_metrics
            .get(unit)
            .map(BreakerCounts::recorded);
        let recorded = |pick: fn(&BreakerCounts) -> u64| recorded.as_ref().map_or(0, pick);
        readout.breakers.insert(
            unit.clone(),
            BreakerReadout {
                state: Some(sample.state),
                counts: Some(BreakerCounts {
                    requests_total: sample
                        .requests_total
                        .saturating_add(recorded(|counts| counts.requests_total)),
                    opened_total: sample
                        .opened_total
                        .saturating_add(recorded(|counts| counts.opened_total)),
                    successes_total: sample
                        .successes_total
                        .saturating_add(recorded(|counts| counts.successes_total)),
                    failures_total: sample
                        .failures_total
                        .saturating_add(recorded(|counts| counts.failures_total)),
                    slow_total: sample
                        .slow_total
                        .saturating_add(recorded(|counts| counts.slow_total)),
                }),
                live: Some(BreakerLive {
                    rejections_total: sample.rejections_total,
                    rejection_rate: sample.rejection_rate,
                    consecutive_failures: sample.consecutive_failures,
                    time_in_closed_seconds: sample.time_in_closed_seconds,
                    time_in_open_seconds: sample.time_in_open_seconds,
                    time_in_half_open_seconds: sample.time_in_half_open_seconds,
                }),
            },
        );
    }
    let recorded_breakers: BTreeSet<&ControlUnit> = app
        .circuit_breaker_metrics
        .keys()
        .chain(app.circuit_breaker_state.keys())
        .collect();
    for unit in recorded_breakers {
        if sampled.contains(unit) {
            continue;
        }
        readout.breakers.insert(
            unit.clone(),
            BreakerReadout {
                state: app.circuit_breaker_state.get(unit).copied(),
                counts: app
                    .circuit_breaker_metrics
                    .get(unit)
                    .map(BreakerCounts::recorded),
                live: None,
            },
        );
    }

    let mut sampled = BTreeSet::new();
    for (unit, sample) in samples.iter().flat_map(|samples| &samples.limiters) {
        sampled.insert(unit.clone());
        let Some(sample) = sample else {
            continue;
        };
        let recorded = app
            .rate_limiter_metrics
            .get(unit)
            .copied()
            .unwrap_or_default();
        readout.limiters.insert(
            unit.clone(),
            LimiterReadout {
                counts: Some(LimiterCounts {
                    delayed_total: sample.delayed_total.saturating_add(recorded.delayed_total),
                    delay_ms_total: sample
                        .delay_ms_total
                        .saturating_add(recorded.delay_ms_total),
                }),
                live: Some(LimiterLive {
                    events_total: sample.events_total,
                    tokens_consumed_total: sample.tokens_consumed_total,
                    utilization: sample.utilization,
                    bucket_tokens: sample.bucket_tokens,
                    bucket_capacity: sample.bucket_capacity,
                }),
            },
        );
    }
    for (unit, recorded) in &app.rate_limiter_metrics {
        if sampled.contains(unit) {
            continue;
        }
        readout.limiters.insert(
            unit.clone(),
            LimiterReadout {
                counts: Some(limiter_counts(recorded)),
                live: None,
            },
        );
    }
    readout
}

fn limiter_counts(recorded: &RateLimiterAccounting) -> LimiterCounts {
    LimiterCounts {
        delayed_total: recorded.delayed_total,
        delay_ms_total: recorded.delay_ms_total,
    }
}
