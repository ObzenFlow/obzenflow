// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Latest observation maps and registration of observation producers.
//! This module has no journal, publication scope, credit, or settlement capability.

use crate::execution::RuntimeExecution;
use obzenflow_core::event::observability::families::{
    any_observation_family, observation_families as split, ObservationFamily,
};
#[cfg(test)]
use obzenflow_core::event::observability::RuntimeObservability;
use obzenflow_core::event::observability::*;
use obzenflow_core::{FlowId, MiddlewareExecutionScope, WriterId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_KEYS: usize = 4096;
const MAX_OWNERS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    observer: WriterId,
    kind: ObservationFamily,
}

#[derive(Debug, Default)]
struct CaptureEntry {
    sequence: AtomicU64,
    unit_offered: AtomicBool,
}

fn is_unit_measurement(record: &ObservationRecord) -> bool {
    matches!(
        record,
        ObservationRecord::CircuitBreakerMeasurements(_)
            | ObservationRecord::RateLimiterMeasurements(_)
            | ObservationRecord::EffectCallMeasurements(_)
    )
}

#[derive(Debug, Clone, Copy)]
enum Contention {
    Wait,
    DropSample,
}

impl Contention {
    fn of(record: &ObservationRecord, reason: CaptureReason) -> Self {
        match reason {
            CaptureReason::Final => Self::DropSample,
            CaptureReason::Record | CaptureReason::Initial | CaptureReason::Periodic => {
                if is_unit_measurement(record) {
                    Self::Wait
                } else {
                    Self::DropSample
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
struct View {
    active_scope: Option<CaptureScope>,
    latest: HashMap<Key, ObservabilityContext>,
    unit_keys: HashMap<WriterId, Vec<Key>>,
}

impl View {
    fn can_replace(&self, key: &Key, capture: CaptureStamp, recorded: bool) -> bool {
        let scope = capture.capture_scope;
        if let Some(active) = self.active_scope {
            if (!recorded && scope != active)
                || (scope.flow_id == active.flow_id
                    && scope.resume_generation > active.resume_generation)
            {
                return false;
            }
        }
        if let Some(previous) = self.latest.get(key) {
            if previous.capture.capture_scope == scope {
                return previous.capture.capture_seq < capture.capture_seq;
            }
            if self.active_scope != Some(scope) {
                let previous_scope = previous.capture.capture_scope;
                return recorded
                    && previous_scope.flow_id == scope.flow_id
                    && previous_scope.resume_generation < scope.resume_generation;
            }
        }
        true
    }
}

/// A bounded, mutex-protected hash map of the latest observation per observer
/// and measurement family/subject. A newer capture replaces that key's value;
/// sequence gaps are allowed and reading the map does not consume its entries.
#[derive(Debug, Default)]
pub struct LatestObservationMap {
    view: Mutex<View>,
    dropped: AtomicU64,
}

/// Run-owned capture-sequence and stage-instrumentation registries, together
/// with the latest observations offered by those producers.
#[derive(Debug, Default)]
pub struct ObservationRegistry {
    latest: LatestObservationMap,
    capture_sequences: Mutex<HashMap<(CaptureScope, WriterId), Arc<CaptureEntry>>>,
    stages: Mutex<HashMap<WriterId, Weak<super::instrumentation::StageInstrumentation>>>,
}

impl ObservationRegistry {
    pub fn latest(&self) -> &LatestObservationMap {
        &self.latest
    }

    pub(crate) fn live_counters(&self) -> HashMap<obzenflow_core::StageId, (CaptureScope, u64)> {
        let stages: Vec<_> = self
            .stages
            .try_lock()
            .map(|stages| {
                stages
                    .iter()
                    .map(|(writer, stage)| (*writer, stage.clone()))
                    .collect()
            })
            .unwrap_or_default();
        stages
            .into_iter()
            .filter_map(|(writer, weak)| {
                let stage_id = *writer.as_stage()?;
                Some((stage_id, weak.upgrade()?.live_counter_sample()?))
            })
            .collect()
    }

    pub fn activate_scope(&self, scope: CaptureScope) {
        self.latest.activate_scope(scope);
    }

    pub(crate) fn register_stage(
        &self,
        writer: WriterId,
        stage: &Arc<super::instrumentation::StageInstrumentation>,
    ) {
        if let Ok(mut stages) = self.stages.lock() {
            if stages.len() < MAX_OWNERS || stages.contains_key(&writer) {
                stages.insert(writer, Arc::downgrade(stage));
            }
        }
    }

    /// Explicit live-only capture. Journal-derived exports do not call this;
    /// it neither records an attachment nor consumes a journal allowance.
    pub fn capture_registered(&self, reason: CaptureReason) {
        let stages: Vec<_> = self
            .stages
            .try_lock()
            .map(|stages| stages.values().cloned().collect())
            .unwrap_or_default();
        for stage in stages.into_iter().filter_map(|stage| stage.upgrade()) {
            stage.offer_capture(reason);
        }
    }

    pub(crate) fn capture_owner(
        self: &Arc<Self>,
        scope: CaptureScope,
        observer: WriterId,
        execution: RuntimeExecution,
    ) -> ObservationOwner {
        let entry = self.capture_sequences.lock().ok().and_then(|mut entries| {
            if !entries.contains_key(&(scope, observer)) && entries.len() >= MAX_OWNERS {
                return None;
            }
            Some(entries.entry((scope, observer)).or_default().clone())
        });
        ObservationOwner {
            scope,
            observer,
            entry,
            registry: self.clone(),
            execution,
        }
    }
}

impl ObservationSink for ObservationRegistry {
    fn offer(&self, observation: ObservabilityContext) -> ObservationOffer {
        self.latest.offer(observation)
    }
}

impl ObservationSource for ObservationRegistry {
    fn active_scope(&self) -> Option<CaptureScope> {
        self.latest.active_scope()
    }

    fn snapshot(&self) -> Vec<ObservabilityContext> {
        self.latest.snapshot()
    }
}

impl LatestObservationMap {
    pub fn activate_scope(&self, scope: CaptureScope) {
        if let Ok(mut view) = self.view.lock() {
            view.active_scope = Some(scope);
        }
    }

    fn drop_sample(&self) -> ObservationOffer {
        self.dropped.fetch_add(1, Ordering::Relaxed);
        ObservationOffer::Dropped
    }

    fn lock_view(&self, contention: Contention) -> Result<MutexGuard<'_, View>, ObservationOffer> {
        match contention {
            Contention::Wait => self.view.lock().map_err(|_| self.drop_sample()),
            Contention::DropSample => self.view.try_lock().map_err(|_| self.drop_sample()),
        }
    }

    fn offer_under(
        &self,
        observation: ObservabilityContext,
        contention: Contention,
    ) -> ObservationOffer {
        match self.could_update(&observation, false, contention) {
            Ok(false) => return ObservationOffer::Accepted,
            Err(dropped) => return dropped,
            Ok(true) => {}
        }
        match self.select_inner(observation, false, false, contention) {
            Ok(_) => ObservationOffer::Accepted,
            Err(dropped) => dropped,
        }
    }

    /// Restore only evidence already admitted through a consumer's journal cut.
    /// Recorded attachments never activate an execution generation.
    pub(crate) fn offer_recorded(&self, packet: &ObservabilityContext) {
        if self
            .could_update(packet, true, Contention::DropSample)
            .unwrap_or(false)
        {
            if let Err(offer) =
                self.select_inner(packet.clone(), true, false, Contention::DropSample)
            {
                tracing::trace!(?offer, "recorded observation was not selected");
            }
        }
    }

    fn could_update(
        &self,
        packet: &ObservabilityContext,
        recorded: bool,
        contention: Contention,
    ) -> Result<bool, ObservationOffer> {
        let view = self.lock_view(contention)?;
        Ok(any_observation_family(packet, |kind, capture| {
            view.can_replace(
                &Key {
                    observer: capture.observer,
                    kind,
                },
                capture,
                recorded,
            )
        }))
    }

    pub(crate) fn unit_measurements(
        &self,
        observer: WriterId,
        scope: CaptureScope,
        records: &mut Vec<ObservationRecord>,
    ) {
        let Ok(view) = self.view.lock() else {
            return;
        };
        let Some(keys) = view.unit_keys.get(&observer) else {
            return;
        };
        records.extend(
            keys.iter()
                .filter_map(|key| view.latest.get(key))
                .filter(|packet| packet.capture.capture_scope == scope)
                .flat_map(|packet| {
                    packet
                        .records
                        .iter()
                        .map(|record| record.with_capture(Some(packet.capture)))
                }),
        );
    }

    /// An independent copy of the retained values and active scope.
    pub fn retained_copy(&self) -> Self {
        let view = self
            .view
            .lock()
            .map(|view| view.clone())
            .unwrap_or_default();
        Self {
            view: Mutex::new(view),
            ..Default::default()
        }
    }

    /// Select the changed families for an existing backend consumer. All
    /// callers use the same scope and per-subject ordering rule.
    pub fn select(
        &self,
        observation: ObservabilityContext,
    ) -> Result<Vec<ObservabilityContext>, ObservationOffer> {
        self.select_inner(observation, false, true, Contention::DropSample)
    }

    pub fn select_recorded(
        &self,
        observation: ObservabilityContext,
    ) -> Result<Vec<ObservabilityContext>, ObservationOffer> {
        self.select_inner(observation, true, true, Contention::DropSample)
    }

    fn select_inner(
        &self,
        observation: ObservabilityContext,
        recorded: bool,
        include_deltas: bool,
        contention: Contention,
    ) -> Result<Vec<ObservabilityContext>, ObservationOffer> {
        let Some(observation) = observation.validated() else {
            return Err(self.drop_sample());
        };
        let Some(families) = split(observation) else {
            return Err(self.drop_sample());
        };
        let mut view = self.lock_view(contention)?;
        let mut selected = Vec::new();
        let mut retained = false;
        let mut capacity_dropped = false;
        for (kind, packet) in families {
            let key = Key {
                observer: packet.capture.observer,
                kind,
            };
            // Validation runs outside the lock. Recheck against concurrent live captures.
            if !view.can_replace(&key, packet.capture, recorded) {
                continue;
            }
            let first = !view.latest.contains_key(&key);
            if first && view.latest.len() >= MAX_KEYS {
                self.drop_sample();
                capacity_dropped = true;
                continue;
            }
            if include_deltas {
                selected.push(packet.clone());
            }
            retained = true;
            if first && matches!(packet.records.as_slice(), [record] if is_unit_measurement(record))
            {
                view.unit_keys
                    .entry(key.observer)
                    .or_default()
                    .push(key.clone());
            }
            view.latest.insert(key, packet);
        }
        if !retained && capacity_dropped {
            Err(ObservationOffer::Dropped)
        } else {
            Ok(selected)
        }
    }
}

impl ObservationSink for LatestObservationMap {
    fn offer(&self, observation: ObservabilityContext) -> ObservationOffer {
        self.offer_under(observation, Contention::DropSample)
    }
}

impl ObservationSource for LatestObservationMap {
    fn active_scope(&self) -> Option<CaptureScope> {
        match self.view.lock() {
            Ok(view) => view.active_scope,
            Err(_) => None,
        }
    }
    fn snapshot(&self) -> Vec<ObservabilityContext> {
        let mut packets: Vec<_> = match self.view.lock() {
            Ok(view) => view.latest.values().cloned().collect(),
            Err(_) => return Vec::new(),
        };
        // Families are independently retained; overlapping projected fields
        // apply in capture order, never HashMap iteration order.
        packets.sort_by_key(|packet| {
            (
                packet.capture.capture_scope.resume_generation,
                packet.capture.capture_seq,
            )
        });
        packets
    }
}

/// Sequence ownership survives capture-helper recreation and spans the owner's
/// data, error, and system records. Allocating it never allocates an EventId.
#[derive(Debug, Clone)]
pub struct ObservationOwner {
    scope: CaptureScope,
    observer: WriterId,
    entry: Option<Arc<CaptureEntry>>,
    registry: Arc<ObservationRegistry>,
    execution: RuntimeExecution,
}

impl ObservationOwner {
    pub(crate) fn scope(&self) -> CaptureScope {
        self.scope
    }

    pub fn measurements_allowed(&self) -> bool {
        match self.observer.as_stage() {
            Some(stage) => !self.execution.stage_scope(*stage).is_deterministic_replay(),
            None => self.execution.host_observations_allowed(),
        }
    }

    pub fn capture(&self, reason: CaptureReason) -> Option<ObservabilityContext> {
        if !self.measurements_allowed() {
            return None;
        }
        self.allocate_capture(reason)
    }

    pub(crate) fn capture_in_scope(
        &self,
        reason: CaptureReason,
        scope: MiddlewareExecutionScope,
    ) -> Option<ObservabilityContext> {
        if scope.is_deterministic_replay() || !self.execution.host_observations_allowed() {
            return None;
        }
        self.allocate_capture(reason)
    }

    fn allocate_capture(&self, reason: CaptureReason) -> Option<ObservabilityContext> {
        let sequence = self
            .entry
            .as_ref()?
            .sequence
            .try_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |current_capture_seq| current_capture_seq.checked_add(1),
            )
            .ok()?
            + 1;
        Some(ObservabilityContext::new(CaptureStamp {
            capture_scope: self.scope,
            observer: self.observer,
            capture_seq: CaptureSeq(sequence),
            capture_reason: reason,
            observed_at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_millis() as u64,
        }))
    }

    pub fn offer(&self, packet: ObservabilityContext) {
        self.registry.offer(packet);
    }

    pub(crate) fn observe_in_scope(
        &self,
        record: ObservationRecord,
        reason: CaptureReason,
        scope: MiddlewareExecutionScope,
    ) {
        if let Some(packet) = self.capture_in_scope(reason, scope) {
            self.offer_record(packet, record);
        }
    }

    fn offer_record(&self, mut packet: ObservabilityContext, record: ObservationRecord) {
        if let Some(entry) = self.entry.as_ref().filter(|entry| {
            is_unit_measurement(&record) && !entry.unit_offered.load(Ordering::Relaxed)
        }) {
            entry.unit_offered.store(true, Ordering::Relaxed);
        }
        let contention = Contention::of(&record, packet.capture.capture_reason);
        packet.records.push(record);
        self.registry.latest.offer_under(packet, contention);
    }

    pub(crate) fn attach_unit_measurements(&self, packet: &mut ObservabilityContext) {
        if self
            .entry
            .as_ref()
            .is_some_and(|entry| entry.unit_offered.load(Ordering::Relaxed))
        {
            self.registry
                .latest
                .unit_measurements(self.observer, self.scope, &mut packet.records);
        }
    }
}

impl ObservationRecorder for ObservationOwner {
    fn observe(&self, record: ObservationRecord) {
        self.observe_with_reason(record, CaptureReason::Record);
    }
    fn observe_with_reason(&self, record: ObservationRecord, reason: CaptureReason) {
        if let Some(packet) = self.capture(reason) {
            self.offer_record(packet, record);
        }
    }
}

pub(crate) fn scope(execution: &RuntimeExecution, flow_id: FlowId) -> CaptureScope {
    CaptureScope {
        flow_id,
        resume_generation: execution
            .resume_control()
            .map(|control| control.resume_generation())
            .unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::RuntimeMode;
    use crate::metrics::instrumentation::StageInstrumentation;
    use obzenflow_core::event::observability::{MeasurementWindow, TimingMeasurements};
    use obzenflow_core::event::ChainEventFactory;
    use obzenflow_core::metrics::WorkStatus;
    use obzenflow_core::{JournalRecord, JournalWriterId, ReaderGeneration, StageId};
    use std::time::Duration;

    fn packet(
        scope: CaptureScope,
        observer: WriterId,
        sequence: u64,
        in_flight: u32,
    ) -> ObservabilityContext {
        let mut packet = ObservabilityContext::new(CaptureStamp {
            capture_scope: scope,
            observer,
            capture_seq: CaptureSeq(sequence),
            capture_reason: CaptureReason::Record,
            observed_at_ms: sequence,
        });
        packet.runtime = Some(RuntimeObservability {
            in_flight: Some(in_flight),
            ..Default::default()
        });
        packet
    }

    fn limiter_record(effect_type: &str) -> ObservationRecord {
        ObservationRecord::RateLimiterMeasurements(RateLimiterMeasurements {
            unit: "stage".into(),
            surface: obzenflow_core::metrics::ControlSurface::of_call(
                obzenflow_core::event::context::StageType::Transform,
                &effect_type.into(),
            ),
            capture: None,
            events_total: 1,
            delayed_total: 0,
            tokens_consumed_total: 1.0,
            delay_seconds_total: 0.0,
            bucket_tokens: 1.0,
            bucket_capacity: 2.0,
            utilization: 0.5,
        })
    }

    fn bound_stage(execution: &RuntimeExecution, flow_id: FlowId) -> Arc<StageInstrumentation> {
        let instrumentation = Arc::new(StageInstrumentation::new());
        instrumentation.bind_observations(flow_id, StageId::new().into(), execution);
        instrumentation
    }

    #[test]
    fn capture_many_units_offers_runtime() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let stage = bound_stage(&execution, FlowId::new());
        let recorder = stage.observation_recorder();
        for unit in 0..128 {
            recorder.observe(limiter_record(&format!("effect.{unit}")));
        }

        let captured = stage.capture_for_record().expect("the stage captures");

        let offered = execution
            .observations()
            .snapshot()
            .into_iter()
            .find(|latest| {
                latest
                    .runtime
                    .as_ref()
                    .is_some_and(|runtime| runtime.in_flight.is_some())
            })
            .expect("the map keeps the runtime family of the capture");
        assert_eq!(offered.capture, captured.capture);
        assert_eq!(captured.records.len(), 128);
    }

    #[test]
    fn attachment_foreign_units_ignored() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let flow_id = FlowId::new();
        let stages: Vec<_> = (0..60).map(|_| bound_stage(&execution, flow_id)).collect();
        let (two_units, one_unit, no_unit) = (&stages[0], &stages[1], &stages[2]);
        two_units
            .observation_recorder()
            .observe(limiter_record("notify.email"));
        two_units
            .observation_recorder()
            .observe(limiter_record("notify.sms"));
        one_unit
            .observation_recorder()
            .observe(limiter_record("notify.email"));
        let observer = two_units
            .capture_observability(CaptureReason::Periodic)
            .expect("the stage captures")
            .capture
            .observer;
        let mut restored = ObservabilityContext::new(CaptureStamp {
            capture_scope: CaptureScope {
                flow_id: FlowId::new(),
                resume_generation: ReaderGeneration(0),
            },
            observer,
            capture_seq: CaptureSeq(1),
            capture_reason: CaptureReason::Record,
            observed_at_ms: 1,
        });
        restored.records.push(limiter_record("notify.restored"));
        execution.observations().latest().offer_recorded(&restored);

        let attached = two_units.capture_for_record().expect("the stage captures");

        let surfaces: Vec<_> = attached
            .records
            .iter()
            .map(|record| match record {
                ObservationRecord::RateLimiterMeasurements(measured) => {
                    let capture = measured
                        .capture
                        .expect("an attached record keeps its stamp");
                    assert_eq!(capture.observer, observer);
                    assert_ne!(capture.capture_seq, attached.capture.capture_seq);
                    measured.surface.effect_type_label().to_owned()
                }
                other => panic!("unexpected record {other:?}"),
            })
            .collect();
        assert_eq!(surfaces, ["notify.email", "notify.sms"]);
        let none = no_unit.capture_for_record().expect("the stage captures");
        assert!(none.records.is_empty());
    }

    #[test]
    fn retained_candidates_use_family_stamps_and_validate_the_whole_packet() {
        use obzenflow_core::event::observability::{ExecutionProgress, RuntimeSnapshot};

        let observations = LatestObservationMap::default();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: ReaderGeneration(0),
        };
        let writer = StageId::new().into();
        let local = StageId::new().into();
        observations.activate_scope(scope);
        observations.offer_recorded(&packet(scope, writer, 100, 4));

        // The outer family is old, but the independently stamped nested family is new.
        let mut carrier = packet(scope, writer, 99, 9);
        carrier.runtime_snapshot = Some(RuntimeSnapshot {
            capture: packet(scope, local, 7, 0).capture,
            progress: ExecutionProgress::default(),
            fsm_state: "Running".into(),
        });
        observations.offer_recorded(&carrier);
        let retained = observations.snapshot();
        assert_eq!(retained.len(), 2);
        assert_eq!(
            retained.iter().find_map(|p| p.runtime.as_ref()?.in_flight),
            Some(4)
        );
        assert_eq!(
            retained
                .iter()
                .find_map(|p| p.runtime_snapshot.as_ref())
                .unwrap()
                .capture
                .capture_seq,
            CaptureSeq(7)
        );

        // Even a stale family must be validated when any part of its original
        // packet is a candidate. Splitting first would wrongly admit in_flight.
        carrier.capture.capture_seq = CaptureSeq(101);
        carrier.runtime_snapshot.as_mut().unwrap().fsm_state = "x".repeat(65_536);
        observations.offer_recorded(&carrier);
        assert_eq!(observations.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(
            serde_json::to_value(observations.snapshot()).unwrap(),
            serde_json::to_value(&retained).unwrap()
        );

        // Entirely superseded optional measurements need no admission validation.
        carrier.capture.capture_seq = CaptureSeq(98);
        observations.offer_recorded(&carrier);
        assert_eq!(observations.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(
            serde_json::to_value(observations.snapshot()).unwrap(),
            serde_json::to_value(retained).unwrap()
        );
    }

    #[test]
    fn runtime_snapshot_uses_its_own_stamp_and_replaces_the_whole_family() {
        use obzenflow_core::event::observability::{ExecutionProgress, RuntimeSnapshot};

        let observations = LatestObservationMap::default();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: ReaderGeneration(0),
        };
        observations.activate_scope(scope);
        let upstream = StageId::new().into();
        let local = StageId::new().into();
        let mut carrier = packet(scope, upstream, 100, 9);
        let local_stamp = packet(scope, local, 5, 0).capture;
        carrier.runtime_snapshot = Some(RuntimeSnapshot {
            capture: local_stamp,
            progress: ExecutionProgress {
                reader_seq: 12,
                last_consumed_event_id: Some(obzenflow_core::EventId::new()),
                ..Default::default()
            },
            fsm_state: "Running".into(),
        });
        assert_eq!(
            observations.select_recorded(carrier.clone()).unwrap().len(),
            2
        );
        let first = observations
            .snapshot()
            .into_iter()
            .find_map(|packet| packet.runtime_snapshot)
            .unwrap();
        assert_eq!(first.capture, local_stamp);
        assert_eq!(first.progress.reader_seq, 12);

        carrier.capture.capture_seq = CaptureSeq(101);
        carrier
            .runtime_snapshot
            .as_mut()
            .unwrap()
            .capture
            .capture_seq = CaptureSeq(4);
        carrier.runtime_snapshot.as_mut().unwrap().fsm_state = "Created".into();
        let selected = observations.select_recorded(carrier).unwrap();
        assert_eq!(selected.len(), 1);
        assert!(selected[0].runtime_snapshot.is_none());

        let mut newer = ObservabilityContext::new(local_stamp);
        newer.runtime_snapshot = Some(RuntimeSnapshot {
            capture: CaptureStamp {
                capture_seq: CaptureSeq(6),
                ..local_stamp
            },
            progress: ExecutionProgress::default(),
            fsm_state: "Drained".into(),
        });
        assert_eq!(
            observations.select_recorded(newer.clone()).unwrap().len(),
            1
        );
        assert!(observations
            .select_recorded(newer.clone())
            .unwrap()
            .is_empty());
        let latest = observations
            .snapshot()
            .into_iter()
            .find_map(|packet| packet.runtime_snapshot)
            .unwrap();
        assert_eq!(latest.capture.capture_seq, CaptureSeq(6));
        assert_eq!(latest.progress.reader_seq, 0);
        assert!(latest.progress.last_consumed_event_id.is_none());
        assert_eq!(latest.fsm_state, "Drained");

        let resumed = CaptureScope {
            resume_generation: ReaderGeneration(1),
            ..scope
        };
        observations.activate_scope(resumed);
        assert!(observations.select(newer.clone()).unwrap().is_empty());
        let snapshot = newer.runtime_snapshot.as_mut().unwrap();
        snapshot.capture.capture_scope = resumed;
        snapshot.capture.capture_seq = CaptureSeq(1);
        assert_eq!(observations.select(newer).unwrap().len(), 1);
        let latest = observations
            .snapshot()
            .into_iter()
            .find_map(|packet| packet.runtime_snapshot)
            .unwrap();
        assert_eq!(latest.capture.capture_scope, resumed);
        assert_eq!(latest.capture.capture_seq, CaptureSeq(1));
    }

    #[test]
    fn recreated_capture_owner_continues_sequence() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let observations = execution.observations();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: ReaderGeneration(0),
        };
        let writer = WriterId::from(StageId::new());
        let first = observations.capture_owner(scope, writer, execution.clone());
        let restarted = observations.capture_owner(scope, writer, execution.clone());
        assert_eq!(
            first
                .capture(CaptureReason::Initial)
                .unwrap()
                .capture
                .capture_seq,
            CaptureSeq(1)
        );
        assert_eq!(
            restarted
                .capture(CaptureReason::Periodic)
                .unwrap()
                .capture
                .capture_seq,
            CaptureSeq(2)
        );
        let held = observations.latest.view.lock().unwrap();
        assert_eq!(
            observations.offer(packet(scope, writer, 3, 4)),
            ObservationOffer::Dropped
        );
        drop(held);
        assert!(observations.snapshot().is_empty());
        assert_eq!(observations.latest.dropped.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn family_freshness_and_active_generation_are_independent_of_arrival_order() {
        let observations = LatestObservationMap::default();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: ReaderGeneration(0),
        };
        let writer = WriterId::from(StageId::new());
        observations.activate_scope(scope);
        assert_eq!(
            observations
                .select(packet(scope, writer, 10, 4))
                .unwrap()
                .len(),
            1
        );
        assert!(observations
            .select(packet(scope, writer, 9, 9))
            .unwrap()
            .is_empty());
        assert!(observations
            .select(packet(scope, writer, 10, 9))
            .unwrap()
            .is_empty());
        let mut timing = packet(scope, writer, 3, 0);
        timing.runtime.as_mut().unwrap().in_flight = None;
        timing.runtime.as_mut().unwrap().timing = Some(TimingMeasurements {
            success: Default::default(),
            error: None,
            window: MeasurementWindow {
                started_at_ms: 0,
                ended_at_ms: 3,
            },
        });
        assert_eq!(observations.select(timing).unwrap().len(), 1);
        assert_eq!(observations.snapshot().len(), 2);
        let resumed = CaptureScope {
            resume_generation: ReaderGeneration(1),
            ..scope
        };
        assert!(
            observations
                .select(packet(resumed, StageId::new().into(), 1, 2))
                .unwrap()
                .is_empty(),
            "an unknown owner cannot activate a future generation"
        );
        assert!(observations
            .select(packet(resumed, writer, 1, 2))
            .unwrap()
            .is_empty());
        observations.activate_scope(resumed);
        assert_eq!(
            observations
                .select(packet(resumed, writer, 1, 2))
                .unwrap()
                .len(),
            1
        );
        assert!(observations
            .select(packet(scope, writer, 100, 9))
            .unwrap()
            .is_empty());
        assert_eq!(
            observations
                .snapshot()
                .iter()
                .filter_map(|packet| packet.runtime.as_ref()?.in_flight)
                .collect::<Vec<_>>(),
            vec![2]
        );
        assert!(
            observations
                .snapshot()
                .iter()
                .any(|packet| packet.capture.capture_scope == scope
                    && packet.runtime.as_ref().unwrap().timing.is_some()),
            "an absent family retains the recorded sample identity"
        );
    }

    #[test]
    fn recorded_generations_restore_without_activating_execution_or_regressing() {
        let observations = LatestObservationMap::default();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: ReaderGeneration(0),
        };
        let resumed = CaptureScope {
            resume_generation: ReaderGeneration(1),
            ..scope
        };
        let writer = StageId::new().into();
        observations.offer_recorded(&packet(resumed, writer, 1, 2));
        observations.offer_recorded(&packet(scope, writer, 1000, 9));
        assert_eq!(observations.active_scope(), None);
        assert_eq!(observations.snapshot()[0].capture.capture_scope, resumed);
        assert_eq!(observations.snapshot()[0].capture.observed_at_ms, 1);
        assert_eq!(
            observations.snapshot()[0]
                .runtime
                .as_ref()
                .unwrap()
                .in_flight,
            Some(2)
        );
    }

    #[test]
    fn capacity_and_unavailable_final_capture_drop_only_optional_samples() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let observations = execution.observations();
        let scope = CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: ReaderGeneration(0),
        };
        observations.activate_scope(scope);
        for _ in 0..MAX_KEYS {
            assert_eq!(
                observations.offer(packet(scope, StageId::new().into(), 1, 0)),
                ObservationOffer::Accepted
            );
        }
        assert_eq!(
            observations.offer(packet(scope, StageId::new().into(), 1, 0)),
            ObservationOffer::Dropped
        );
        assert_eq!(observations.snapshot().len(), MAX_KEYS);
        for _ in 0..MAX_OWNERS {
            assert!(observations
                .capture_owner(scope, StageId::new().into(), execution.clone())
                .capture(CaptureReason::Initial)
                .is_some());
        }
        let stage = StageId::new();
        let instrumentation = Arc::new(StageInstrumentation::new());
        instrumentation.bind_observations(scope.flow_id, stage.into(), &execution);
        instrumentation.record_output_event(&JournalRecord::new(
            JournalWriterId::new(),
            ChainEventFactory::data_event(
                stage.into(),
                "business.fact",
                std::num::NonZeroU32::MIN,
                serde_json::Value::Null,
            ),
        ));
        let before = instrumentation.snapshot();
        assert!(instrumentation
            .capture_observability(CaptureReason::Final)
            .is_none());
        assert_eq!(
            serde_json::to_value(instrumentation.snapshot()).unwrap(),
            serde_json::to_value(before).unwrap()
        );
        assert_eq!(observations.snapshot().len(), MAX_KEYS);
    }

    #[test]
    fn timing_contention_omits_that_family_and_zero_duration_is_a_measurement() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let instrumentation = Arc::new(StageInstrumentation::new());
        instrumentation.bind_observations(FlowId::new(), StageId::new().into(), &execution);
        instrumentation.record_processing_time(Duration::ZERO, WorkStatus::Success);
        let captured = instrumentation
            .capture_observability(CaptureReason::Record)
            .unwrap();
        let timing = captured.runtime.unwrap().timing.unwrap();
        assert_eq!(timing.success.processing_time_count, 1);
        assert_eq!(timing.success.processing_time_sum_nanos, 0);
        assert_eq!(timing.success.processing_time_buckets.counts()[0], 1);
        let held = instrumentation.processing_times.write().unwrap();
        let partial = instrumentation
            .capture_observability(CaptureReason::Periodic)
            .unwrap()
            .runtime
            .unwrap();
        assert!(partial.timing.is_none());
        assert_eq!(partial.in_flight, Some(0));
        drop(held);
    }

    #[test]
    fn strict_replay_does_not_capture_new_measurements() {
        let execution = RuntimeExecution::new(RuntimeMode::Replay, None);
        let instrumentation = Arc::new(StageInstrumentation::new());
        instrumentation.bind_observations(FlowId::new(), StageId::new().into(), &execution);
        instrumentation.record_processing_time(Duration::from_millis(5), WorkStatus::Success);
        assert!(instrumentation
            .capture_observability(CaptureReason::Final)
            .is_none());
        assert!(execution.observations().snapshot().is_empty());
    }

    fn holds_limiter_record(observations: &ObservationRegistry) -> bool {
        observations
            .snapshot()
            .iter()
            .flat_map(|packet| &packet.records)
            .any(|record| matches!(record, ObservationRecord::RateLimiterMeasurements(_)))
    }

    fn after_held_map<T: Send + 'static>(
        observations: &ObservationRegistry,
        step: impl FnOnce() -> T + Send + 'static,
    ) -> T {
        let held = observations.latest.view.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let running = std::thread::spawn(move || tx.send(step()).unwrap());
        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "the step waits for the map"
        );
        drop(held);
        running.join().unwrap();
        rx.recv().unwrap()
    }

    #[test]
    fn unit_offer_held_lock_accepted() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let recorder = bound_stage(&execution, FlowId::new()).observation_recorder();
        let observations = execution.observations();

        after_held_map(observations, move || {
            recorder.observe(limiter_record("payment.authorize"));
        });

        assert!(holds_limiter_record(observations));
    }

    #[test]
    fn effect_offer_held_lock_accepted() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let recorder = bound_stage(&execution, FlowId::new()).observation_recorder();
        let observations = execution.observations();
        let calls = ObservationRecord::EffectCallMeasurements(EffectCallMeasurements::new(
            "authorize_payment".into(),
            obzenflow_core::metrics::ControlSurface::of_call(
                obzenflow_core::event::context::StageType::Transform,
                &"payment.authorize".into(),
            ),
        ));

        after_held_map(observations, move || recorder.observe(calls));

        assert!(observations
            .snapshot()
            .iter()
            .flat_map(|packet| &packet.records)
            .any(|record| matches!(record, ObservationRecord::EffectCallMeasurements(_))));
    }

    #[test]
    fn attach_held_lock_returns_unit_record() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let stage = bound_stage(&execution, FlowId::new());
        stage
            .observation_recorder()
            .observe(limiter_record("payment.authorize"));

        let attached = after_held_map(execution.observations(), move || stage.capture_for_record())
            .expect("the stage captures");

        assert_eq!(attached.records.len(), 1);
    }

    #[test]
    fn snapshot_held_lock_returns_records() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        bound_stage(&execution, FlowId::new())
            .observation_recorder()
            .observe(limiter_record("payment.authorize"));
        let observations = execution.observations();
        let reader = observations.clone();

        let read = after_held_map(observations, move || {
            (reader.active_scope(), reader.snapshot())
        });

        assert!(read.0.is_some());
        assert_eq!(read.1.iter().flat_map(|packet| &packet.records).count(), 1);
    }

    #[test]
    fn unit_final_offer_held_lock_dropped() {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let stage = bound_stage(&execution, FlowId::new());
        let recorder = stage.observation_recorder();
        let observations = execution.observations();
        let held = observations.latest.view.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let offering = std::thread::spawn(move || {
            recorder.observe_with_reason(limiter_record("payment.authorize"), CaptureReason::Final);
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_secs(5)).is_ok(),
            "the final offer does not wait for the map"
        );

        drop(held);
        offering.join().unwrap();

        assert!(!holds_limiter_record(observations));
    }
}
