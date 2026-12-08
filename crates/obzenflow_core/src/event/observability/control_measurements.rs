// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! This module contains the records that a breaker or limiter policy offers for its unit.

use super::CaptureStamp;
use crate::metrics::ControlSurface;
use crate::StageKey;
use serde::{Deserialize, Serialize};

/// `CircuitBreakerMeasurements` holds the totals and gauges of one breaker unit at one
/// measurement of its policy. Only committed transition facts set the breaker state of a unit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircuitBreakerMeasurements {
    pub unit: StageKey,
    #[serde(flatten)]
    pub surface: ControlSurface,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture: Option<CaptureStamp>,
    pub requests_total: u64,
    pub successes_total: u64,
    pub failures_total: u64,
    pub slow_total: u64,
    pub rejections_total: u64,
    pub opened_total: u64,
    pub consecutive_failures: u64,
    pub time_closed_seconds: f64,
    pub time_open_seconds: f64,
    pub time_half_open_seconds: f64,
}

/// `RateLimiterMeasurements` holds the totals and gauges of one limiter unit at one measurement
/// of its policy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimiterMeasurements {
    pub unit: StageKey,
    #[serde(flatten)]
    pub surface: ControlSurface,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture: Option<CaptureStamp>,
    pub events_total: u64,
    pub delayed_total: u64,
    pub tokens_consumed_total: f64,
    pub delay_seconds_total: f64,
    pub bucket_tokens: f64,
    pub bucket_capacity: f64,
    pub utilization: f64,
}
