// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Optional runtime measurements. A missing value never represents measured zero.

use crate::metrics::DurationBuckets;
use crate::time::MetricsDuration;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeObservability {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_flight: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub join_reference_since_last_stream: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_in_state_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_loops_total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_loops_with_work_total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timing: Option<TimingMeasurements>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency: Option<FlowLatency>,
}

/// `TimingPopulation` holds the count, the sum and the counted buckets of one population
/// of processing durations. The buckets never hold more durations than the count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimingPopulation {
    pub processing_time_count: u64,
    pub processing_time_sum_nanos: u64,
    pub processing_time_buckets: DurationBuckets,
}

impl TimingPopulation {
    /// `TimingPopulation::record` counts one duration in the population.
    pub fn record(&mut self, duration: MetricsDuration) {
        self.processing_time_count = self.processing_time_count.saturating_add(1);
        self.processing_time_sum_nanos = self
            .processing_time_sum_nanos
            .saturating_add(duration.as_nanos());
        self.processing_time_buckets.record(duration);
    }

    /// `TimingPopulation::is_valid` is false when the buckets hold more durations than the
    /// count, or when an empty population has a sum.
    pub fn is_valid(&self) -> bool {
        balanced(
            self.processing_time_count,
            self.processing_time_sum_nanos,
            &self.processing_time_buckets,
        )
    }
}

/// `LatencyPopulation` holds the count, the sum and the counted buckets of one population
/// of end-to-end latency samples. The buckets never hold more samples than the count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LatencyPopulation {
    pub flow_latency_count: u64,
    pub flow_latency_sum_nanos: u64,
    pub flow_latency_buckets: DurationBuckets,
}

impl LatencyPopulation {
    /// `LatencyPopulation::record` counts one latency sample in the population.
    pub fn record(&mut self, sample: MetricsDuration) {
        self.flow_latency_count = self.flow_latency_count.saturating_add(1);
        self.flow_latency_sum_nanos = self
            .flow_latency_sum_nanos
            .saturating_add(sample.as_nanos());
        self.flow_latency_buckets.record(sample);
    }

    /// `LatencyPopulation::merge` adds the samples of `other` to the population.
    pub fn merge(&mut self, other: &Self) {
        self.flow_latency_count = self
            .flow_latency_count
            .saturating_add(other.flow_latency_count);
        self.flow_latency_sum_nanos = self
            .flow_latency_sum_nanos
            .saturating_add(other.flow_latency_sum_nanos);
        self.flow_latency_buckets.merge(&other.flow_latency_buckets);
    }

    /// `LatencyPopulation::is_valid` is false when the buckets hold more samples than the
    /// count, or when an empty population has a sum.
    pub fn is_valid(&self) -> bool {
        balanced(
            self.flow_latency_count,
            self.flow_latency_sum_nanos,
            &self.flow_latency_buckets,
        )
    }
}

fn balanced(count: u64, sum_nanos: u64, buckets: &DurationBuckets) -> bool {
    buckets.total() <= count && (count > 0 || sum_nanos == 0)
}

/// `TimingMeasurements` holds the processing durations of a stage, captured together.
/// `success` counts served work. `error` counts failed work, and a capture carries it
/// only when the stage has failed work.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimingMeasurements {
    pub success: TimingPopulation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<TimingPopulation>,
    pub window: MeasurementWindow,
}

/// `FlowLatency` holds the end-to-end latency samples of a sink or an
/// accumulation, captured together. `success` counts served work. `error` counts failed
/// work, and a capture carries it only when the stage has failed work.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowLatency {
    pub success: LatencyPopulation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<LatencyPopulation>,
    pub window: MeasurementWindow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MeasurementWindow {
    pub started_at_ms: u64,
    pub ended_at_ms: u64,
}

impl MeasurementWindow {
    fn is_valid(&self) -> bool {
        self.started_at_ms <= self.ended_at_ms
    }
}

impl TimingMeasurements {
    /// `TimingMeasurements::is_valid` is false when the window ends before it starts, when
    /// a population is malformed, or when an `error` population is empty.
    pub fn is_valid(&self) -> bool {
        self.window.is_valid()
            && self.success.is_valid()
            && self
                .error
                .is_none_or(|error| error.processing_time_count > 0 && error.is_valid())
    }
}

impl FlowLatency {
    /// `FlowLatency::is_valid` is false when the window ends before it starts, when
    /// a population is malformed, or when an `error` population is empty.
    pub fn is_valid(&self) -> bool {
        self.window.is_valid()
            && self.success.is_valid()
            && self
                .error
                .is_none_or(|error| error.flow_latency_count > 0 && error.is_valid())
    }
}
