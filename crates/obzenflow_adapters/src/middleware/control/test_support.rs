// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::event::observability::{
    CircuitBreakerMeasurements, ObservationRecord, ObservationRecorder, ObservationSource,
    RateLimiterMeasurements,
};
use obzenflow_core::{FlowId, StageId, WriterId};
use obzenflow_runtime::execution::{RuntimeExecution, RuntimeMode};
use std::sync::{Arc, Mutex};

#[derive(Debug, Default)]
pub(super) struct OfferedRecords {
    offered: Mutex<Vec<ObservationRecord>>,
}

impl ObservationRecorder for OfferedRecords {
    fn observe(&self, record: ObservationRecord) {
        self.offered.lock().unwrap().push(record);
    }
}

impl OfferedRecords {
    pub(super) fn records(&self) -> Vec<ObservationRecord> {
        self.offered.lock().unwrap().clone()
    }

    pub(super) fn breakers(&self) -> Vec<CircuitBreakerMeasurements> {
        self.records()
            .into_iter()
            .filter_map(breaker_measurements)
            .collect()
    }

    pub(super) fn limiters(&self) -> Vec<RateLimiterMeasurements> {
        self.records()
            .into_iter()
            .filter_map(limiter_measurements)
            .collect()
    }
}

pub(super) struct UnitRecords {
    execution: RuntimeExecution,
    flow_id: FlowId,
}

impl UnitRecords {
    pub(super) fn new() -> Self {
        Self {
            execution: RuntimeExecution::new(RuntimeMode::Live, None),
            flow_id: FlowId::new(),
        }
    }

    pub(super) fn recorder(&self, stage_id: StageId) -> Arc<dyn ObservationRecorder> {
        self.execution
            .observation_recorder(self.flow_id, WriterId::from(stage_id))
    }

    pub(super) fn breaker(&self, stage_id: StageId) -> Option<CircuitBreakerMeasurements> {
        self.latest(stage_id)
            .into_iter()
            .rev()
            .find_map(breaker_measurements)
    }

    pub(super) fn limiter(&self, stage_id: StageId) -> Option<RateLimiterMeasurements> {
        self.latest(stage_id)
            .into_iter()
            .rev()
            .find_map(limiter_measurements)
    }

    fn latest(&self, stage_id: StageId) -> Vec<ObservationRecord> {
        self.execution
            .observations()
            .snapshot()
            .into_iter()
            .filter(|packet| packet.capture.observer == WriterId::from(stage_id))
            .flat_map(|packet| {
                let capture = Some(packet.capture);
                packet
                    .records
                    .into_iter()
                    .map(move |record| record.with_capture(capture))
            })
            .collect()
    }
}

fn breaker_measurements(record: ObservationRecord) -> Option<CircuitBreakerMeasurements> {
    match record {
        ObservationRecord::CircuitBreakerMeasurements(measurements) => Some(measurements),
        _ => None,
    }
}

fn limiter_measurements(record: ObservationRecord) -> Option<RateLimiterMeasurements> {
    match record {
        ObservationRecord::RateLimiterMeasurements(measurements) => Some(measurements),
        _ => None,
    }
}
