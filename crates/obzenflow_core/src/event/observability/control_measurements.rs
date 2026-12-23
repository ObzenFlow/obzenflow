// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! This module contains the records that a breaker or limiter policy offers for its unit.

use super::CaptureStamp;
use crate::metrics::ControlSurface;
use crate::StageKey;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

/// `CircuitBreakerMeasurements` holds the totals and gauges of one breaker unit at one
/// measurement of its policy. Only committed transition facts set the breaker state of a unit.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircuitBreakerMeasurements {
    pub unit: StageKey,
    #[serde(flatten)]
    pub surface: ControlSurface,
    #[serde(default)]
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
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimiterMeasurements {
    pub unit: StageKey,
    #[serde(flatten)]
    pub surface: ControlSurface,
    #[serde(default)]
    pub capture: Option<CaptureStamp>,
    pub events_total: u64,
    pub delayed_total: u64,
    pub tokens_consumed_total: f64,
    pub delay_seconds_total: f64,
    pub bucket_tokens: f64,
    pub bucket_capacity: f64,
    pub utilization: f64,
}

pub(super) fn unit_fields<S: SerializeStruct>(
    fields: &mut S,
    unit: &StageKey,
    surface: &ControlSurface,
    capture: Option<&CaptureStamp>,
) -> Result<(), S::Error> {
    fields.serialize_field("unit", unit)?;
    fields.serialize_field("surface", surface.label())?;
    fields.serialize_field("effect_type", surface.effect_type_label())?;
    match capture {
        Some(capture) => fields.serialize_field("capture", capture),
        None => fields.skip_field("capture"),
    }
}

impl Serialize for CircuitBreakerMeasurements {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_struct("CircuitBreakerMeasurements", 14)?;
        unit_fields(
            &mut fields,
            &self.unit,
            &self.surface,
            self.capture.as_ref(),
        )?;
        fields.serialize_field("requests_total", &self.requests_total)?;
        fields.serialize_field("successes_total", &self.successes_total)?;
        fields.serialize_field("failures_total", &self.failures_total)?;
        fields.serialize_field("slow_total", &self.slow_total)?;
        fields.serialize_field("rejections_total", &self.rejections_total)?;
        fields.serialize_field("opened_total", &self.opened_total)?;
        fields.serialize_field("consecutive_failures", &self.consecutive_failures)?;
        fields.serialize_field("time_closed_seconds", &self.time_closed_seconds)?;
        fields.serialize_field("time_open_seconds", &self.time_open_seconds)?;
        fields.serialize_field("time_half_open_seconds", &self.time_half_open_seconds)?;
        fields.end()
    }
}

impl Serialize for RateLimiterMeasurements {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_struct("RateLimiterMeasurements", 11)?;
        unit_fields(
            &mut fields,
            &self.unit,
            &self.surface,
            self.capture.as_ref(),
        )?;
        fields.serialize_field("events_total", &self.events_total)?;
        fields.serialize_field("delayed_total", &self.delayed_total)?;
        fields.serialize_field("tokens_consumed_total", &self.tokens_consumed_total)?;
        fields.serialize_field("delay_seconds_total", &self.delay_seconds_total)?;
        fields.serialize_field("bucket_tokens", &self.bucket_tokens)?;
        fields.serialize_field("bucket_capacity", &self.bucket_capacity)?;
        fields.serialize_field("utilization", &self.utilization)?;
        fields.end()
    }
}
