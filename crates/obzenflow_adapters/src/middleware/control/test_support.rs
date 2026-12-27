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

#[cfg(feature = "test-support")]
pub(super) mod ticking_stage {
    use obzenflow_core::event::observability::StageActivityKind;
    use obzenflow_core::metrics::{ControlUnit, ControlUnitOwner, UnitActivity};
    use obzenflow_core::StageId;
    use obzenflow_runtime::effects::InputHolds;
    use obzenflow_runtime::execution::{RuntimeExecution, RuntimeMode};
    use obzenflow_runtime::metrics::instrumentation::StageInstrumentation;
    use obzenflow_runtime::stages::{new_liveness_snapshots, HeartbeatConfig, LivenessSnapshots};
    use obzenflow_runtime::testing::{spawn_heartbeat, HeartbeatHandle, HeartbeatState};
    use std::sync::Arc;
    use std::time::Duration;

    pub(in crate::middleware::control) struct TickingStage {
        stage: StageId,
        snapshots: LivenessSnapshots,
        pub(in crate::middleware::control) holds: InputHolds,
        _heartbeat: HeartbeatHandle,
    }

    impl TickingStage {
        pub(in crate::middleware::control) fn new() -> Self {
            let stage = StageId::new();
            let snapshots = new_liveness_snapshots();
            let state = HeartbeatState::new(Vec::new());
            let heartbeat = spawn_heartbeat(
                stage,
                "stage".to_string(),
                Arc::new(StageInstrumentation::new()),
                snapshots.clone(),
                state.clone(),
                HeartbeatConfig {
                    interval: Duration::from_secs(1),
                    ..HeartbeatConfig::default()
                },
                RuntimeExecution::new(RuntimeMode::Live, None),
            );
            Self {
                stage,
                snapshots,
                holds: InputHolds::new(Vec::new(), Some(state)),
                _heartbeat: heartbeat,
            }
        }

        fn unit(&self, activity: UnitActivity) -> Option<(ControlUnit, bool)> {
            self.snapshots
                .get(self.stage)?
                .unit_activity
                .into_iter()
                .find_map(|((unit, measured), open)| (measured == activity).then_some((unit, open)))
        }

        pub(in crate::middleware::control) fn reading(
            &self,
            activity: UnitActivity,
        ) -> Option<bool> {
            self.unit(activity).map(|(_, open)| open)
        }

        pub(in crate::middleware::control) fn unit_owner(
            &self,
            activity: UnitActivity,
        ) -> Option<ControlUnitOwner> {
            self.unit(activity).map(|(unit, _)| unit.owner)
        }

        pub(in crate::middleware::control) fn seconds(&self, activity: StageActivityKind) -> f64 {
            self.snapshots
                .get(self.stage)
                .map_or(0.0, |snapshot| snapshot.activity_seconds.get(activity))
        }
    }

    pub(in crate::middleware::control) async fn ticks(count: u32) {
        for _ in 0..count {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
    }
}
