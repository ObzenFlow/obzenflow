// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! This module counts the physical calls of each unit and the waits of its policies.

use super::observations::ObservationOwner;
use crate::effects::{EffectDeclaration, PhysicalCallOutcome};
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::observability::{
    CallDurations, CaptureReason, EffectCallMeasurements, ObservationRecord, ObservationRecorder,
};
use obzenflow_core::event::EffectType;
use obzenflow_core::metrics::{ControlSurface, DurationBuckets};
use obzenflow_core::time::MetricsDuration;
use obzenflow_core::{MiddlewareExecutionScope, StageKey};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Debug, Default)]
struct CallPopulation {
    calls: u64,
    buckets: DurationBuckets,
    duration: MetricsDuration,
}

impl CallPopulation {
    fn record(&mut self, elapsed: Duration) {
        let elapsed = MetricsDuration::from(elapsed);
        self.calls = self.calls.saturating_add(1);
        self.buckets.record(elapsed);
        self.duration = self.duration.saturating_add(elapsed);
    }

    fn durations(&self) -> CallDurations {
        CallDurations {
            duration_buckets: self.buckets,
            duration_seconds_total: self.duration.as_secs_f64(),
        }
    }
}

#[derive(Debug, Default)]
struct CallCounts {
    in_flight: u64,
    succeeded: CallPopulation,
    failed: CallPopulation,
    unresolved: u64,
    waited: MetricsDuration,
}

impl CallCounts {
    fn start(&mut self) {
        self.in_flight = self.in_flight.saturating_add(1);
    }

    fn end(&mut self, outcome: PhysicalCallOutcome, elapsed: Duration) {
        self.in_flight = self.in_flight.saturating_sub(1);
        match outcome {
            PhysicalCallOutcome::Succeeded => self.succeeded.record(elapsed),
            PhysicalCallOutcome::Failed => self.failed.record(elapsed),
        }
    }

    fn drop_call(&mut self) {
        self.in_flight = self.in_flight.saturating_sub(1);
        self.unresolved = self.unresolved.saturating_add(1);
    }

    fn add_wait(&mut self, waited: Duration) {
        self.waited = self.waited.saturating_add(MetricsDuration::from(waited));
    }
}

/// `UnitCalls` holds the counts of the calls that a stage makes to its bound systems, for each
/// unit. The members of a composite hold the same counts.
#[derive(Debug, Clone)]
pub struct UnitCalls {
    unit: StageKey,
    by_surface: Arc<Mutex<BTreeMap<ControlSurface, Arc<Mutex<CallCounts>>>>>,
}

impl UnitCalls {
    /// `UnitCalls::new` returns counts at zero for the stage or the composite `unit`.
    pub fn new(unit: StageKey) -> Self {
        Self {
            unit,
            by_surface: Arc::default(),
        }
    }

    pub(crate) fn counters(
        &self,
        owner: &ObservationOwner,
        stage_type: StageType,
        declarations: &[EffectDeclaration],
    ) -> Vec<Arc<CallCounter>> {
        declarations
            .iter()
            .filter(|declaration| declaration.port().is_some())
            .map(|declaration| self.counter(owner, stage_type, declaration.effect_type()))
            .collect()
    }

    fn counter(
        &self,
        owner: &ObservationOwner,
        stage_type: StageType,
        effect_type: &'static str,
    ) -> Arc<CallCounter> {
        let surface = ControlSurface::of_call(stage_type, &EffectType::from(effect_type));
        let counts = self
            .by_surface
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(surface.clone())
            .or_default()
            .clone();
        Arc::new(CallCounter {
            effect_type,
            unit: self.unit.clone(),
            surface,
            counts,
            owner: owner.clone(),
        })
    }
}

#[derive(Debug)]
pub(crate) struct CallCounter {
    effect_type: &'static str,
    unit: StageKey,
    surface: ControlSurface,
    counts: Arc<Mutex<CallCounts>>,
    owner: ObservationOwner,
}

impl CallCounter {
    pub(crate) fn effect_type(&self) -> &'static str {
        self.effect_type
    }

    pub(crate) fn start_call(self: &Arc<Self>) -> CountedCall {
        self.change(CallCounts::start);
        CountedCall {
            open: Some(self.clone()),
        }
    }

    pub(crate) fn start_wait(self: &Arc<Self>) -> CountedWait {
        CountedWait {
            counter: self.clone(),
            since: Instant::now(),
        }
    }

    pub(crate) fn offer_final(&self) {
        let counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        self.owner
            .observe_with_reason(self.record(&counts), CaptureReason::Final);
    }

    fn change(&self, change: impl FnOnce(&mut CallCounts)) {
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        change(&mut counts);
        self.owner.observe_in_scope(
            self.record(&counts),
            CaptureReason::Record,
            MiddlewareExecutionScope::LiveEffectBoundary,
        );
    }

    fn record(&self, counts: &CallCounts) -> ObservationRecord {
        ObservationRecord::EffectCallMeasurements(EffectCallMeasurements {
            succeeded_total: counts.succeeded.calls,
            failed_total: counts.failed.calls,
            unresolved_total: counts.unresolved,
            in_flight: counts.in_flight,
            succeeded: counts.succeeded.durations(),
            failed: (counts.failed.calls > 0).then(|| Box::new(counts.failed.durations())),
            wait_seconds_total: counts.waited.as_secs_f64(),
            ..EffectCallMeasurements::new(self.unit.clone(), self.surface.clone())
        })
    }
}

#[derive(Debug)]
pub(crate) struct CountedCall {
    open: Option<Arc<CallCounter>>,
}

impl CountedCall {
    pub(crate) fn end(mut self, outcome: PhysicalCallOutcome, elapsed: Duration) {
        if let Some(counter) = self.open.take() {
            counter.change(|counts| counts.end(outcome, elapsed));
        }
    }
}

impl Drop for CountedCall {
    fn drop(&mut self) {
        if let Some(counter) = self.open.take() {
            counter.change(CallCounts::drop_call);
        }
    }
}

#[derive(Debug)]
pub(crate) struct CountedWait {
    counter: Arc<CallCounter>,
    since: Instant,
}

impl Drop for CountedWait {
    fn drop(&mut self) {
        let waited = self.since.elapsed();
        self.counter.change(|counts| counts.add_wait(waited));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::{RuntimeExecution, RuntimeMode};
    use crate::metrics::observations::scope;
    use obzenflow_core::event::observability::ObservationSource;
    use obzenflow_core::{FlowId, StageId};

    fn digest_counters<const N: usize>() -> ([Arc<CallCounter>; N], RuntimeExecution) {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let scope = scope(&execution, FlowId::new());
        execution.observations().activate_scope(scope);
        let digest = UnitCalls::new("digest".into());
        let counters = std::array::from_fn(|_| {
            let owner = execution.observations().capture_owner(
                scope,
                StageId::new().into(),
                execution.clone(),
            );
            digest.counter(&owner, StageType::Transform, "obzenflow.ai.chat_completion")
        });
        (counters, execution)
    }

    fn offered(execution: &RuntimeExecution) -> Vec<EffectCallMeasurements> {
        execution
            .observations()
            .snapshot()
            .into_iter()
            .flat_map(|packet| packet.records)
            .map(|record| match record {
                ObservationRecord::EffectCallMeasurements(calls) => calls,
                other => panic!("unexpected record {other:?}"),
            })
            .collect()
    }

    #[test]
    fn effect_call_dropped_counts_unresolved() {
        let ([counter], execution) = digest_counters();
        counter
            .start_call()
            .end(PhysicalCallOutcome::Succeeded, Duration::from_millis(40));

        drop(counter.start_call());

        let [calls] = offered(&execution).try_into().unwrap();
        assert_eq!((calls.in_flight, calls.unresolved_total), (0, 1));
        assert_eq!(calls.succeeded.duration_buckets.total(), 1);
        assert_eq!(calls.failed, None);
    }

    #[tokio::test]
    async fn composite_members_count_in_one_unit() {
        use crate::id_conversions::StageIdExt;
        use crate::stages::resources_builder::StageResourcesBuilder;
        use crate::stages::source::finite::fsm::tests::TestJournal;
        use obzenflow_core::journal::{journal_owner::JournalOwner, Journal};
        use obzenflow_core::{ChainEvent, SystemId};
        use obzenflow_topology::{
            DirectedEdge, EdgeKind, StageInfo, StageSubgraphMembership,
            StageType as TopologyStageType, Topology,
        };

        let members = [(1_u128, "map"), (2, "reduce")].map(|(id, role)| {
            StageInfo::new(
                obzenflow_topology::StageId::from_bytes(id.to_be_bytes()),
                format!("digest__{role}"),
                TopologyStageType::Transform,
            )
            .with_subgraph(StageSubgraphMembership::new(
                "digest", "ai", "digest", role, 0, false, false,
            ))
        });
        let ids = members
            .clone()
            .map(|member| StageId::from_topology_id(member.id));
        let edge = DirectedEdge::new(members[0].id, members[1].id, EdgeKind::Forward);
        let topology = Topology::new_unvalidated(members.into(), vec![edge]).unwrap();
        let journals = || {
            ids.map(|id| {
                let journal: Arc<dyn Journal<ChainEvent>> =
                    Arc::new(TestJournal::new(JournalOwner::stage(id)));
                (id, journal)
            })
            .into()
        };
        let mut resources = StageResourcesBuilder::new(
            FlowId::new(),
            SystemId::new(),
            Arc::new(topology),
            Arc::new(TestJournal::new(JournalOwner::stage(ids[0]))),
            journals(),
            journals(),
        )
        .build()
        .await
        .unwrap();

        let [map, reduce] = ids.map(|id| resources.take_stage_resources(id).unwrap().unit_calls);

        assert!(Arc::ptr_eq(&map.by_surface, &reduce.by_surface));
    }

    #[test]
    fn unit_record_concurrent_marks_returns_newest() {
        const CALLS: u64 = 200;
        let (counters, execution) = digest_counters::<4>();
        std::thread::scope(|threads| {
            for counter in &counters {
                threads.spawn(move || {
                    for _ in 0..CALLS {
                        counter
                            .start_call()
                            .end(PhysicalCallOutcome::Succeeded, Duration::from_millis(1));
                    }
                });
            }
        });

        let newest = offered(&execution)
            .into_iter()
            .reduce(|newest, calls| {
                if calls.supersedes(&newest) {
                    calls
                } else {
                    newest
                }
            })
            .unwrap();

        assert_eq!((newest.in_flight, newest.succeeded_total), (0, 4 * CALLS));
    }
}
