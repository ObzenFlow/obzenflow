// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Latest-value conformance scenarios exercised against real memory and disk journals.
use super::buffer::TailReaders;
use super::fsm::{
    MetricsAggregatorAction as Action, MetricsAggregatorContext as Context,
    MetricsAggregatorEvent as Event, MetricsAggregatorState as State,
};
use super::supervisor::MetricsAggregatorSupervisor;
use crate::execution::ReproducedTransition;
use crate::supervised_base::{
    ChannelBuilder, HandleBuilder, StandardHandle, SupervisorHandle, SupervisorTaskBuilder,
};
use async_trait::async_trait;
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::observability::ObservationSource;
use obzenflow_core::event::payloads::supervisor_transition::{
    SupervisorEventName as V, SupervisorStateName as N, SupervisorTransitionFact as Fact,
};
use obzenflow_core::event::payloads::system_payload::{
    MetricsCoordinationEvent as MetricsFact, SystemPayload as SystemFact,
};
use obzenflow_core::event::{ChainEventFactory, JournalEvent, SystemEvent, SystemEventFactory};
use obzenflow_core::journal::factory::FlowJournalFactory;
use obzenflow_core::journal::journal_name::JournalName;
use obzenflow_core::journal::{AppendOptions, JournalError, JournalReader, JournalStorage};
use obzenflow_core::metrics::{AppMetricsSnapshot, InfraMetricsSnapshot, MetricsSnapshotExporter};
use obzenflow_core::{
    ChainEvent, EventId, Journal, JournalId, JournalOwner, JournalRecord, StageId, SystemId,
    WriterId,
};
use obzenflow_fsm::FsmAction;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
struct Gate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[derive(Default)]
struct Probe {
    calls: AtomicUsize,
    fail: AtomicBool,
    gate: Mutex<Option<Arc<Gate>>>,
    active: AtomicUsize,
}
struct Reading(Arc<Probe>);
impl Drop for Reading {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}
struct ObservedJournal<T: JournalEvent> {
    inner: Arc<dyn Journal<T>>,
    probe: Arc<Probe>,
    append_gate: Mutex<Option<Arc<Gate>>>,
}
impl<T: JournalEvent> ObservedJournal<T> {
    fn new(inner: Arc<dyn Journal<T>>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            probe: Arc::default(),
            append_gate: Mutex::default(),
        })
    }
}
#[async_trait]
impl<T: JournalEvent> JournalStorage<T> for ObservedJournal<T> {
    fn storage_id(&self) -> &JournalId {
        self.inner.id()
    }
    fn storage_owner(&self) -> Option<&JournalOwner> {
        self.inner.owner()
    }
    async fn storage_committed_position(&self) -> Result<u64, JournalError> {
        self.inner.committed_position().await
    }
    async fn storage_append(
        &self,
        event: T,
        options: AppendOptions<T>,
    ) -> Result<JournalRecord<T::Payload>, JournalError> {
        let gate = self.append_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        self.inner.append(event, options).await
    }
    async fn storage_append_group(
        &self,
        id: &str,
        events: Vec<T>,
        options: AppendOptions<T>,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        self.inner.append_group(id, events, options).await
    }
    async fn storage_read_all_unordered(
        &self,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        self.inner.read_all_unordered().await
    }
    async fn storage_read_event(
        &self,
        id: &EventId,
    ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
        self.inner.read_event(id).await
    }
    async fn storage_reader_from(&self, _: u64) -> Result<Box<dyn JournalReader<T>>, JournalError> {
        panic!("metrics must never create a sequential reader")
    }
    async fn storage_read_last_n(
        &self,
        _: usize,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        panic!("metrics must never expand a backwards history search")
    }
    async fn storage_read_metrics_tail(
        &self,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        self.probe.calls.fetch_add(1, Ordering::SeqCst);
        self.probe.active.fetch_add(1, Ordering::SeqCst);
        let _reading = Reading(self.probe.clone());
        let gate = self.probe.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        if self.probe.fail.load(Ordering::SeqCst) {
            return Err(JournalError::Full);
        }
        self.inner.read_metrics_tail().await
    }
}
#[derive(Default)]
struct Exports(Mutex<Vec<AppMetricsSnapshot>>);
impl MetricsSnapshotExporter for Exports {
    fn publish_app_snapshot(&self, snapshot: AppMetricsSnapshot) {
        self.0.lock().unwrap().push(snapshot);
    }
    fn publish_infra_snapshot(&self, _: InfraMetricsSnapshot) {}
}
fn stage_journal(
    factory: &mut dyn FlowJournalFactory,
    stage: StageId,
    name: &str,
) -> Arc<ObservedJournal<ChainEvent>> {
    ObservedJournal::new(
        factory
            .create_chain_journal(
                JournalName::Stage {
                    id: stage,
                    stage_type: StageType::Transform,
                    name: name.into(),
                },
                JournalOwner::stage(stage),
            )
            .unwrap(),
    )
}
fn fact(stage: StageId, writer: WriterId, total: u64, gauge: u32) -> ChainEvent {
    let mut event = ChainEventFactory::data_event(
        writer,
        "metrics.fact",
        std::num::NonZeroU32::MIN,
        serde_json::json!({"total": total}),
    );
    event.flow_context.stage_id = stage;
    event.runtime = Some(RuntimeProvenance {
        accounting: ExecutionAccounting {
            failures_total: total,
            events_processed_total: total,
            ..Default::default()
        },
    });
    use obzenflow_core::event::observability::*;
    use obzenflow_core::event::provenance::{ExecutionAccounting, RuntimeProvenance};
    use obzenflow_core::metrics::DurationBuckets;
    let mut packet = ObservabilityContext::new(CaptureStamp {
        capture_scope: CaptureScope {
            flow_id: "00000000000000000000000001".parse().unwrap(),
            resume_generation: Default::default(),
        },
        observer: stage.into(),
        capture_seq: CaptureSeq(total),
        capture_reason: CaptureReason::Record,
        observed_at_ms: total,
    });
    packet.runtime = Some(RuntimeObservability {
        in_flight: Some(gauge),
        timing: Some(TimingMeasurements {
            success: TimingPopulation {
                processing_time_count: total,
                processing_time_sum_nanos: total * 10,
                processing_time_buckets: DurationBuckets::from_counts({
                    let mut counts = [0; DurationBuckets::LEN];
                    counts[0] = total;
                    counts
                }),
            },
            error: None,
            window: MeasurementWindow {
                started_at_ms: 0,
                ended_at_ms: total,
            },
        }),
        ..Default::default()
    });
    event.envelope.observability = Some(packet);
    event
}

fn noise(stage: StageId) -> ChainEvent {
    ChainEventFactory::data_event(
        stage.into(),
        "metrics.no_snapshot",
        std::num::NonZeroU32::MIN,
        serde_json::json!({}),
    )
}

async fn context(
    factory: &mut dyn FlowJournalFactory,
    data: Vec<(StageId, Arc<dyn Journal<ChainEvent>>)>,
    errors: Vec<(StageId, Arc<dyn Journal<ChainEvent>>)>,
) -> (Context, Arc<ObservedJournal<SystemEvent>>, Arc<Exports>) {
    let system_id = SystemId::new();
    let system = ObservedJournal::new(
        factory
            .create_system_journal(JournalName::System, JournalOwner::system(system_id))
            .unwrap(),
    );
    let exports = Arc::new(Exports::default());
    let ctx = Context::new(
        super::MetricsInputs::new(data, errors),
        system.clone(),
        super::builder::MetricsJournals {
            system_id,
            coordination: factory
                .create_system_journal(
                    JournalName::MetricsCoordination,
                    JournalOwner::system(system_id),
                )
                .unwrap(),
            export: factory
                .create_system_journal(JournalName::MetricsExport, JournalOwner::system(system_id))
                .unwrap(),
        },
        exports.clone(),
        Duration::from_millis(20),
        HashMap::new(),
        vec![],
    )
    .await
    .unwrap();
    (ctx, system, exports)
}
fn move_watermark(ctx: &mut Context) {
    ctx.metrics_store.causal_watermark.clocks.insert(
        obzenflow_core::event::CausalCoordinate::new(JournalId::new().into()),
        1,
    );
}
async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("latest values should become available promptly");
}
async fn refresh(ctx: &mut Context) {
    let since = tokio::time::Instant::now();
    let mut readers = TailReaders::start(ctx);
    until(|| {
        ctx.metrics_store
            .buffer
            .refreshed_since(since, readers.len())
    })
    .await;
    readers.stop().await;
    Action::ExportMetrics.execute(ctx).await.unwrap();
}
fn run(
    ctx: Context,
) -> (
    StandardHandle<Event, State>,
    crate::supervised_base::builder::EventSender<Event>,
) {
    let (control, receiver, watcher) = ChannelBuilder::new().build(State::Created);
    let supervisor = MetricsAggregatorSupervisor {
        name: obzenflow_core::event::vocabulary::supervisor::METRICS_NAME.into(),
        system_journal: ctx.journals.coordination.clone(),
        system_id: ctx.system_id,
        control: receiver.into(),
        readers: None,
        final_refresh: None,
        state_watcher: watcher.clone(),
        last_state: None,
    };
    (
        HandleBuilder::new()
            .with_event_sender(control.clone())
            .with_state_watcher(watcher)
            .with_supervisor_task(
                SupervisorTaskBuilder::new("metrics-test").spawn_self_supervised(
                    supervisor,
                    State::Created,
                    ctx,
                ),
            )
            .build_standard()
            .unwrap(),
        control,
    )
}

pub async fn metrics_tail_overwrites_and_preserves_sparse_families(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    let stage = StageId::new();
    let data = stage_journal(&mut *factory, stage, "latest");
    let mut first = fact(stage, stage.into(), 1, 9);
    first
        .envelope
        .observability
        .as_mut()
        .unwrap()
        .runtime
        .as_mut()
        .unwrap()
        .event_loops_total = Some(42);
    data.append(first, Default::default()).await.unwrap();
    for seq in 2..=100 {
        data.append(fact(stage, stage.into(), seq, 3), Default::default())
            .await
            .unwrap();
    }
    // History length and attachment-free suffixes cannot alter lookup work.
    for group in 0..51 {
        data.append_group(
            &format!("noise-{group}"),
            (0..1000).map(|_| noise(stage)).collect(),
            Default::default(),
        )
        .await
        .unwrap();
    }
    let selected = data.read_metrics_tail().await.unwrap();
    assert_eq!(
        selected.len(),
        2,
        "one latest packet plus the independently retained sparse family"
    );
    let (mut ctx, _, _) = context(&mut *factory, vec![(stage, data)], vec![]).await;
    refresh(&mut ctx).await;
    let stage_metrics = &ctx.metrics_store.stage_metrics[&stage];
    assert_eq!(stage_metrics.latest_events_processed_total, Some(100));
    assert_eq!(stage_metrics.last_in_flight, Some(3));
    assert_eq!(stage_metrics.event_loops_total, Some(42));
    for _ in 0..3 {
        Action::ExportMetrics.execute(&mut ctx).await.unwrap();
    }
    assert_eq!(
        ctx.metrics_store.stage_metrics[&stage].latest_events_processed_total,
        Some(100)
    );
}

fn breaker_transition(
    stage: StageId,
    stage_name: &str,
    fact: obzenflow_core::event::payloads::execution_payload::CircuitBreakerFact,
    event_time: u64,
) -> ChainEvent {
    use obzenflow_core::event::payloads::execution_payload::ExecutionPayload;
    committed(
        stage,
        stage_name,
        ExecutionPayload::CircuitBreaker(fact),
        event_time,
    )
}

fn committed(
    stage: StageId,
    stage_name: &str,
    payload: obzenflow_core::event::payloads::execution_payload::ExecutionPayload,
    event_time: u64,
) -> ChainEvent {
    let mut event = ChainEventFactory::execution_event(stage.into(), payload);
    event.flow_context.stage_id = stage;
    event.flow_context.stage_name = stage_name.into();
    event.processing.event_time = event_time;
    event
}

fn test_scope() -> obzenflow_core::event::observability::CaptureScope {
    obzenflow_core::event::observability::CaptureScope {
        flow_id: "00000000000000000000000001".parse().unwrap(),
        resume_generation: Default::default(),
    }
}

fn unit_measurements(
    stage: StageId,
    unit: &str,
    capture_seq: u64,
    observed_at_ms: u64,
    successes: u32,
) -> ChainEvent {
    use obzenflow_core::event::observability::*;
    use obzenflow_core::metrics::ControlSurface;
    let mut event = ChainEventFactory::data_event(
        stage.into(),
        "metrics.measurements",
        std::num::NonZeroU32::MIN,
        serde_json::json!({}),
    );
    event.flow_context.stage_id = stage;
    let mut packet = ObservabilityContext::new(CaptureStamp {
        capture_scope: test_scope(),
        observer: stage.into(),
        capture_seq: CaptureSeq(capture_seq),
        capture_reason: CaptureReason::Record,
        observed_at_ms,
    });
    let surface =
        ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into());
    packet
        .records
        .push(ObservationRecord::CircuitBreakerMeasurements(
            CircuitBreakerMeasurements {
                unit: unit.into(),
                surface: surface.clone(),
                capture: None,
                requests_total: u64::from(successes),
                successes_total: u64::from(successes),
                failures_total: 0,
                slow_total: 0,
                rejections_total: 0,
                opened_total: 0,
                consecutive_failures: 0,
                time_closed_seconds: 10.0,
                time_open_seconds: 0.0,
                time_half_open_seconds: 0.0,
            },
        ));
    packet
        .records
        .push(ObservationRecord::RateLimiterMeasurements(
            RateLimiterMeasurements {
                unit: unit.into(),
                surface,
                capture: None,
                events_total: u64::from(successes),
                delayed_total: 0,
                tokens_consumed_total: f64::from(successes),
                delay_seconds_total: 0.0,
                bucket_tokens: 1.0,
                bucket_capacity: 1.0,
                utilization: f64::from(successes) / 100.0,
            },
        ));
    event.envelope.observability = Some(packet);
    event
}

pub async fn metrics_breaker_state_is_one_series_per_protected_unit(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    use obzenflow_core::event::payloads::execution_payload::{
        CircuitBreakerFact, CircuitBreakerOpenTrigger, CircuitState,
    };
    use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
    let surface =
        ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into());
    let opened = |unit: &str| CircuitBreakerFact::Opened {
        unit: unit.into(),
        surface: surface.clone(),
        cooldown_ms: 1,
        error_rate: 1.0,
        failure_count: 1,
        trigger: CircuitBreakerOpenTrigger::ConsecutiveFailures,
        observed_calls: 1,
        slow_call_rate: None,
        slow_call_count: None,
        last_error: None,
    };
    let closed = |unit: &str| CircuitBreakerFact::Closed {
        unit: unit.into(),
        surface: surface.clone(),
        success_count: 1,
        recovery_duration_ms: 1,
    };
    let (map, reduce, other) = (StageId::new(), StageId::new(), StageId::new());
    let map_journal = stage_journal(&mut *factory, map, "digest__map");
    let reduce_journal = stage_journal(&mut *factory, reduce, "digest__reduce");
    let other_journal = stage_journal(&mut *factory, other, "other");
    map_journal
        .append(
            breaker_transition(map, "digest__map", opened("digest"), 10),
            Default::default(),
        )
        .await
        .unwrap();
    reduce_journal
        .append(
            breaker_transition(reduce, "digest__reduce", closed("digest"), 20),
            Default::default(),
        )
        .await
        .unwrap();
    other_journal
        .append(
            breaker_transition(other, "other", opened("other"), 5),
            Default::default(),
        )
        .await
        .unwrap();
    for (journal, measurements) in [
        (&map_journal, unit_measurements(map, "digest", 1, 50, 9)),
        (
            &reduce_journal,
            unit_measurements(reduce, "digest", 99, 40, 7),
        ),
        (&other_journal, unit_measurements(other, "other", 1, 5, 3)),
    ] {
        journal
            .append(measurements, Default::default())
            .await
            .unwrap();
    }
    let (mut ctx, _, _) = context(
        &mut *factory,
        vec![
            (map, map_journal.clone()),
            (reduce, reduce_journal.clone()),
            (other, other_journal),
        ],
        vec![],
    )
    .await;
    ctx.metrics_store.observations.activate_scope(test_scope());
    for (stage, name) in [
        (map, "digest__map"),
        (reduce, "digest__reduce"),
        (other, "other"),
    ] {
        ctx.stage_metadata.insert(
            stage,
            obzenflow_core::metrics::StageMetadata {
                name: name.into(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_name: "hn_ai_digest".into(),
                flow_id: None,
            },
        );
    }
    let digest = ControlUnit::new(
        ControlUnitOwner::Composite("digest".into()),
        surface.clone(),
    );
    let other_unit = ControlUnit::new(ControlUnitOwner::Stage(other), surface.clone());
    ctx.metrics_store
        .seed_control_units(super::control_fold::SeededUnits {
            several_callers: [digest.clone()].into(),
            ..Default::default()
        });
    let sorted = |mut series: Vec<(ControlUnit, CircuitState)>| {
        series.sort_by(|left, right| left.0.cmp(&right.0));
        series
    };
    let series = |ctx: &Context| {
        sorted(
            ctx.build_app_metrics_snapshot()
                .circuit_breaker_state
                .into_iter()
                .collect(),
        )
    };
    let measured = |ctx: &Context| {
        let snapshot = ctx.build_app_metrics_snapshot();
        let mut successes: Vec<_> = snapshot
            .circuit_breaker_successes_total
            .into_iter()
            .collect();
        successes.sort_by(|left, right| left.0.cmp(&right.0));
        let mut utilization: Vec<_> = snapshot.rate_limiter_utilization.into_iter().collect();
        utilization.sort_by(|left, right| left.0.cmp(&right.0));
        (successes, utilization)
    };

    refresh(&mut ctx).await;
    assert_eq!(
        series(&ctx),
        sorted(vec![
            (other_unit.clone(), CircuitState::Open),
            (digest.clone(), CircuitState::Closed),
        ]),
        "both members report one unit, and the newer reduce transition wins"
    );
    let expected = |digest_total: u64, digest_ratio: f64| {
        let mut successes = vec![(other_unit.clone(), 3), (digest.clone(), digest_total)];
        successes.sort_by(|left, right| left.0.cmp(&right.0));
        let mut utilization = vec![(other_unit.clone(), 0.03), (digest.clone(), digest_ratio)];
        utilization.sort_by(|left, right| left.0.cmp(&right.0));
        (successes, utilization)
    };
    assert_eq!(
        measured(&ctx),
        expected(9, 0.09),
        "both members measure one unit, and the measurement observed last wins whatever \
         the capture order"
    );

    reduce_journal
        .append(
            unit_measurements(reduce, "digest", 100, 60, 11),
            Default::default(),
        )
        .await
        .unwrap();
    refresh(&mut ctx).await;
    assert_eq!(measured(&ctx), expected(11, 0.11));

    map_journal
        .append(
            breaker_transition(map, "digest__map", opened("digest"), 30),
            Default::default(),
        )
        .await
        .unwrap();
    refresh(&mut ctx).await;
    assert_eq!(
        series(&ctx),
        sorted(vec![
            (other_unit, CircuitState::Open),
            (digest, CircuitState::Open),
        ])
    );
}

pub async fn breaker_state_tie_follows_journal_order(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::payloads::execution_payload::{CircuitBreakerFact, CircuitState};
    use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
    let stage = StageId::new();
    let journal = stage_journal(&mut *factory, stage, "probe");
    let half_open = CircuitBreakerFact::HalfOpen {
        unit: "probe".into(),
        surface: ControlSurface::SourcePoll,
        test_request_count: 1,
    };
    journal
        .append(
            breaker_transition(stage, "probe", half_open, 10),
            Default::default(),
        )
        .await
        .unwrap();
    let (mut ctx, _, _) = context(&mut *factory, vec![(stage, journal.clone())], vec![]).await;
    refresh(&mut ctx).await;
    let closed = CircuitBreakerFact::Closed {
        unit: "probe".into(),
        surface: ControlSurface::SourcePoll,
        success_count: 1,
        recovery_duration_ms: 1,
    };
    journal
        .append(
            breaker_transition(stage, "probe", closed, 10),
            Default::default(),
        )
        .await
        .unwrap();
    refresh(&mut ctx).await;
    let state = ctx
        .build_app_metrics_snapshot()
        .circuit_breaker_state
        .get(&ControlUnit::new(
            ControlUnitOwner::Stage(stage),
            ControlSurface::SourcePoll,
        ))
        .copied();
    assert_eq!(state, Some(CircuitState::Closed));
}

pub async fn metrics_refresh_failures_retain_values_and_exports_do_no_reads(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    let stage = StageId::new();
    let data = stage_journal(&mut *factory, stage, "retention");
    data.append(fact(stage, stage.into(), 1, 9), Default::default())
        .await
        .unwrap();
    let (mut ctx, _, _) = context(&mut *factory, vec![(stage, data.clone())], vec![]).await;
    refresh(&mut ctx).await;
    data.probe.fail.store(true, Ordering::SeqCst);
    data.append(fact(stage, stage.into(), 2, 4), Default::default())
        .await
        .unwrap();
    refresh(&mut ctx).await;
    assert_eq!(
        ctx.metrics_store.stage_metrics[&stage].latest_events_processed_total,
        Some(1)
    );
    let calls = data.probe.calls.load(Ordering::SeqCst);
    for _ in 0..4 {
        Action::ExportMetrics.execute(&mut ctx).await.unwrap();
    }
    assert_eq!(data.probe.calls.load(Ordering::SeqCst), calls);
    assert_eq!(
        ctx.metrics_store.stage_metrics[&stage].last_in_flight,
        Some(9)
    );
    data.probe.fail.store(false, Ordering::SeqCst);
    refresh(&mut ctx).await;
    assert_eq!(
        ctx.metrics_store.stage_metrics[&stage].latest_events_processed_total,
        Some(2)
    );
    assert_eq!(
        ctx.metrics_store.stage_metrics[&stage].last_in_flight,
        Some(4)
    );
}

pub async fn metrics_pending_refresh_does_not_block_publication_or_other_journals(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    let a = StageId::new();
    let b = StageId::new();
    let slow = stage_journal(&mut *factory, a, "slow");
    let fast = stage_journal(&mut *factory, b, "fast");
    slow.append(fact(a, a.into(), 90, 3), Default::default())
        .await
        .unwrap();
    fast.append(fact(b, b.into(), 200, 1), Default::default())
        .await
        .unwrap();
    let gate = Arc::new(Gate::default());
    *slow.probe.gate.lock().unwrap() = Some(gate.clone());
    let (ctx, system, exports) = context(
        &mut *factory,
        vec![(a, slow.clone()), (b, fast.clone())],
        vec![],
    )
    .await;
    let owned = ctx.journals.clone();
    let (task, _control) = run(ctx);
    gate.entered.notified().await;
    let pending_from = exports.0.lock().unwrap().len();
    until(|| {
        let snapshots = exports.0.lock().unwrap();
        snapshots.len() > pending_from
            && snapshots.last().unwrap().event_counts.get(&b) == Some(&200)
    })
    .await;
    {
        let snapshots = exports.0.lock().unwrap();
        assert!(!snapshots.last().unwrap().event_counts.contains_key(&a));
    }
    fast.append(fact(b, b.into(), 500, 2), Default::default())
        .await
        .unwrap();
    until(|| {
        exports
            .0
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .event_counts
            .get(&b)
            == Some(&500)
    })
    .await;
    // Even finalization uses the available buffer, without waiting for this read.
    system
        .append(
            SystemEventFactory::new(SystemId::new()).pipeline_not_started(),
            Default::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), task.wait_for_completion())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(slow.probe.active.load(Ordering::SeqCst), 0);
    let rows = owned.coordination.read_all_unordered().await.unwrap();
    let payloads: Vec<_> = rows.iter().map(|row| &row.payload).collect();
    let drained = payloads
        .iter()
        .position(|payload| {
            matches!(
                payload,
                SystemFact::MetricsCoordination(MetricsFact::Drained)
            )
        })
        .unwrap();
    let exported = owned.export.read_last_n(1).await.unwrap().pop().unwrap();
    assert!(matches!(
        &exported.payload,
        SystemFact::MetricsCoordination(MetricsFact::Exported { .. })
    ));
    assert!(
        obzenflow_core::event::vector_clock::CausalOrderingService::happened_before(
            &exported.envelope.provenance.journal.vector_clock,
            &rows[drained].envelope.provenance.journal.vector_clock
        )
    );
    assert!(matches!(
        payloads[drained + 1],
        SystemFact::MetricsCoordination(MetricsFact::Shutdown)
    ));
    assert_eq!(
        exports.0.lock().unwrap().last().unwrap().event_counts[&b],
        500
    );
}

pub async fn metrics_cancellation_stops_owned_readers_without_drained(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    let stage = StageId::new();
    let data = stage_journal(&mut *factory, stage, "cancel");
    let gate = Arc::new(Gate::default());
    *data.probe.gate.lock().unwrap() = Some(gate.clone());
    let (ctx, _, _) = context(&mut *factory, vec![(stage, data.clone())], vec![]).await;
    let coordination = ctx.journals.coordination.clone();
    let (task, _control) = run(ctx);
    gate.entered.notified().await;
    task.abort();
    assert!(matches!(
        task.wait_for_completion().await,
        Err(crate::supervised_base::HandleError::SupervisorAborted)
    ));
    until(|| data.probe.active.load(Ordering::SeqCst) == 0).await;
    assert!(!coordination
        .read_all_unordered()
        .await
        .unwrap()
        .iter()
        .any(|row| matches!(
            &row.payload,
            SystemFact::MetricsCoordination(MetricsFact::Drained)
        )));
}

pub async fn metrics_tail_identity_and_accounting_are_idempotent(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    let stage = StageId::new();
    let foreign = StageId::new();
    let data = stage_journal(&mut *factory, stage, "data");
    let errors = stage_journal(&mut *factory, stage, "errors");
    let first = data
        .append(fact(stage, foreign.into(), 1, 9), Default::default())
        .await
        .unwrap();
    let mut second = fact(stage, stage.into(), 2, 5);
    second.id = *first.id();
    let mut third = fact(stage, stage.into(), 3, 2);
    third.id = *first.id();
    data.append_group("duplicate-id", vec![second, third], Default::default())
        .await
        .unwrap();
    // Error accounting can be newer while its optional capture is older.
    let mut error = fact(stage, stage.into(), 4, 7);
    error
        .envelope
        .observability
        .as_mut()
        .unwrap()
        .capture
        .capture_seq = obzenflow_core::event::observability::CaptureSeq(2);
    errors.append(error, Default::default()).await.unwrap();
    let (mut ctx, _, _) = context(&mut *factory, vec![(stage, data)], vec![(stage, errors)]).await;
    refresh(&mut ctx).await;
    for _ in 0..3 {
        Action::ExportMetrics.execute(&mut ctx).await.unwrap();
    }
    assert_eq!(
        ctx.metrics_store.stage_metrics[&stage].latest_events_processed_total,
        Some(4)
    );
    assert_eq!(
        ctx.metrics_store.stage_metrics[&stage].last_in_flight,
        Some(2)
    );
    assert_eq!(
        ctx.metrics_store.stage_vector_clocks[&stage], 3,
        "a forwarded author still advances the same physical journal clock"
    );
    assert!(!ctx.metrics_store.stage_vector_clocks.contains_key(&foreign));
}

pub async fn metrics_terminal_accounting_survives_without_optional_packets(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    use obzenflow_core::event::provenance::ExecutionAccounting;
    let stage = StageId::new();
    let data = stage_journal(&mut *factory, stage, "filtered");
    let (mut ctx, system, exports) =
        context(&mut *factory, vec![(stage, data.clone())], vec![]).await;
    let writer = SystemId::new();
    ctx.pipeline_writer = Some(writer.into());
    let owner = obzenflow_core::event::provenance::FlowContext::new("filtered", stage);
    data.append(
        ChainEventFactory::stage_completed(
            stage.into(),
            stage,
            ExecutionAccounting {
                events_processed_total: 1000,
                events_emitted_total: 0,
                ..Default::default()
            },
        )
        .with_flow_context(owner.clone()),
        Default::default(),
    )
    .await
    .unwrap();
    // A later lifecycle without counters cannot discard the accounting slot.
    data.append(
        ChainEventFactory::stage_drained(stage.into(), stage, None).with_flow_context(owner),
        Default::default(),
    )
    .await
    .unwrap();
    let (task, _control) = run(ctx);
    until(|| {
        exports
            .0
            .lock()
            .unwrap()
            .last()
            .is_some_and(|snapshot| snapshot.event_counts.get(&stage) == Some(&1000))
    })
    .await;
    system
        .append(
            SystemEventFactory::new(writer).pipeline_not_started(),
            Default::default(),
        )
        .await
        .unwrap();
    system
        .append(
            SystemEventFactory::new(writer).pipeline_drained(),
            Default::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), task.wait_for_completion())
        .await
        .unwrap()
        .unwrap();
    let snapshots = exports.0.lock().unwrap();
    let final_snapshot = snapshots.last().unwrap();
    assert_eq!(final_snapshot.event_counts[&stage], 1000);
    assert_eq!(final_snapshot.pipeline_state, "not_started");
}

pub async fn metrics_exports_do_not_create_observations(mut factory: Box<dyn FlowJournalFactory>) {
    let (mut ctx, _, exports) = context(&mut *factory, vec![], vec![]).await;
    let before = serde_json::to_value(ctx.metrics_store.observations.snapshot()).unwrap();
    for _ in 0..3 {
        Action::ExportMetrics.execute(&mut ctx).await.unwrap();
    }
    assert_eq!(
        before,
        serde_json::to_value(ctx.metrics_store.observations.snapshot()).unwrap()
    );
    assert_eq!(exports.0.lock().unwrap().len(), 3);
}

pub async fn metrics_optional_measurements_do_not_invent_missing_accounting(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    let stage = StageId::new();
    let data = stage_journal(&mut *factory, stage, "measurements-only");
    let mut event = fact(stage, stage.into(), 1, 7);
    event.runtime = None;
    data.append(event, Default::default()).await.unwrap();
    let (mut ctx, _, exports) = context(&mut *factory, vec![(stage, data.clone())], vec![]).await;
    refresh(&mut ctx).await;
    {
        let snapshots = exports.0.lock().unwrap();
        let snapshot = snapshots.last().unwrap();
        assert_eq!(snapshot.in_flight[&stage], 7.0);
        assert!(!snapshot.event_counts.contains_key(&stage));
        assert!(!snapshot.error_counts.contains_key(&stage));
        assert!(!snapshot.events_emitted_total.contains_key(&stage));
    }
    data.append(fact(stage, stage.into(), 2, 5), Default::default())
        .await
        .unwrap();
    refresh(&mut ctx).await;
    let snapshots = exports.0.lock().unwrap();
    let snapshot = snapshots.last().unwrap();
    assert_eq!(snapshot.event_counts[&stage], 2);
    assert_eq!(
        snapshot
            .flow_metrics
            .as_ref()
            .unwrap()
            .total_events_processed,
        2
    );
}

pub async fn metrics_manual_export_uses_the_live_control_receiver(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    let (mut ctx, _, exports) = context(&mut *factory, vec![], vec![]).await;
    ctx.export_interval = Duration::from_secs(30);
    let (task, control) = run(ctx);
    until(|| exports.0.lock().unwrap().len() == 1).await;
    control.send(Event::ExportMetrics).await.unwrap();
    until(|| exports.0.lock().unwrap().len() == 2).await;
    task.abort();
    assert!(task.wait_for_completion().await.is_err());
}

pub async fn metrics_exports_settle_accepted_requests_in_their_own_journal(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    async fn wait_for_exports(journal: &dyn Journal<SystemEvent>, expected: usize) {
        let committed = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let position = journal.committed_position().await.unwrap();
                if position >= expected as u64 {
                    break position;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("accepted exports must commit their receipts");
        assert_eq!(committed, expected as u64);
    }

    let (mut ctx, pipeline, exports) = context(&mut *factory, vec![], vec![]).await;
    ctx.export_interval = Duration::from_secs(60);
    move_watermark(&mut ctx);
    let export_journal = ObservedJournal::new(ctx.journals.export.clone());
    let gate = Arc::new(Gate::default());
    *export_journal.append_gate.lock().unwrap() = Some(gate.clone());
    ctx.journals.export = export_journal;
    let journals = ctx.journals.clone();
    let (task, control) = run(ctx);
    tokio::time::timeout(Duration::from_secs(3), gate.entered.notified())
        .await
        .unwrap();
    assert_eq!(exports.0.lock().unwrap().len(), 1);
    assert_eq!(journals.export.committed_position().await.unwrap(), 0);
    let started = journals.coordination.committed_position().await.unwrap();
    gate.release.notify_one();
    wait_for_exports(journals.export.as_ref(), 1).await;
    for volume in [1, 100, 1000] {
        let baseline = exports.0.lock().unwrap().len();
        for _ in 0..volume {
            control.send(Event::ExportMetrics).await.unwrap();
        }
        until(|| exports.0.lock().unwrap().len() == baseline + volume).await;
        assert_eq!(
            journals.export.committed_position().await.unwrap(),
            1,
            "an unchanged watermark appends no snapshot record"
        );
        assert_eq!(
            journals.coordination.committed_position().await.unwrap(),
            started,
            "accepted exports never extend coordination history"
        );
    }
    pipeline
        .append(
            SystemEventFactory::new(SystemId::new()).pipeline_not_started(),
            Default::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), task.wait_for_completion())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        journals.export.committed_position().await.unwrap(),
        2,
        "the final export records its snapshot"
    );
    let rows = journals.coordination.read_all_unordered().await.unwrap();
    let drained: Vec<_> = rows[started as usize..]
        .iter()
        .map(|row| &row.payload)
        .collect();
    assert!(
        matches!(
            drained.as_slice(),
            [
                SystemFact::SupervisorTransition {
                    transition: Fact {
                        from_state: N::Running,
                        event: V::StartDraining,
                        to_state: N::Draining,
                    },
                    ..
                },
                SystemFact::SupervisorTransition {
                    transition: Fact {
                        from_state: N::Draining,
                        event: V::FlowTerminal,
                        to_state: N::Finalizing,
                    },
                    ..
                },
                SystemFact::MetricsCoordination(MetricsFact::Drained),
                SystemFact::MetricsCoordination(MetricsFact::Shutdown),
            ]
        ),
        "{drained:?}"
    );
}

pub async fn metrics_drain_during_export_settles_before_final_refresh(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    let (mut ctx, _, exports) = context(&mut *factory, vec![], vec![]).await;
    ctx.export_interval = Duration::from_secs(60);
    move_watermark(&mut ctx);
    let export_journal = ObservedJournal::new(ctx.journals.export.clone());
    let gate = Arc::new(Gate::default());
    *export_journal.append_gate.lock().unwrap() = Some(gate.clone());
    ctx.journals.export = export_journal;
    let journals = ctx.journals.clone();
    let (task, control) = run(ctx);
    tokio::time::timeout(Duration::from_secs(3), gate.entered.notified())
        .await
        .expect("first export reaches its pending journal append");
    control.send(Event::StartDraining).await.unwrap();
    until(|| task.current_state() == State::DrainingExport).await;
    assert_eq!(exports.0.lock().unwrap().len(), 1);
    assert_eq!(journals.export.committed_position().await.unwrap(), 0);

    // Completing the accepted export changes state again before any queued
    // drain action can run. The final refresh must still begin after settlement.
    gate.release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), task.wait_for_completion())
        .await
        .expect("drain completes after the accepted export settles")
        .unwrap();
    assert!(matches!(task.current_state(), State::Drained { .. }));
    assert_eq!(exports.0.lock().unwrap().len(), 2);
    assert_eq!(journals.export.committed_position().await.unwrap(), 2);
    let rows = journals.coordination.read_all_unordered().await.unwrap();
    let payloads: Vec<_> = rows.iter().map(|row| &row.payload).collect();
    let transitions: Vec<(N, V, N)> = payloads
        .iter()
        .filter_map(|payload| match payload {
            SystemFact::SupervisorTransition { transition, .. } => {
                Some((transition.from_state, transition.event, transition.to_state))
            }
            _ => None,
        })
        .collect();
    assert!(
        matches!(
            payloads.as_slice(),
            [
                SystemFact::SupervisorRegistered { .. },
                SystemFact::SupervisorTransition { .. },
                SystemFact::SupervisorTransition { .. },
                SystemFact::MetricsCoordination(MetricsFact::Ready),
                SystemFact::SupervisorTransition { .. },
                SystemFact::SupervisorTransition { .. },
                SystemFact::SupervisorTransition { .. },
                SystemFact::SupervisorTransition { .. },
                SystemFact::MetricsCoordination(MetricsFact::Drained),
                SystemFact::MetricsCoordination(MetricsFact::Shutdown),
            ]
        ),
        "{payloads:?}"
    );
    assert_eq!(
        transitions,
        [
            (N::Created, V::Initialize, N::Initializing),
            (N::Initializing, V::InitializationCompleted, N::Starting),
            (N::Starting, V::StartRunning, N::Running),
            (N::Exporting, V::StartDraining, N::DrainingExport),
            (N::DrainingExport, V::ExportCompleted, N::Draining),
            (N::Draining, V::FlowTerminal, N::Finalizing),
        ]
    );
}

pub async fn metrics_folds_check_eligibility_before_causal_incorporation(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    use super::fsm::MetricsJournalKind;
    use crate::supervised_base::publication::{capture, with_snapshot};
    use obzenflow_core::event::payloads::execution_payload::{
        ExecutionPayload, StageLifecycleFact,
    };
    use obzenflow_core::event::provenance::{ExecutionAccounting, FlowContext};
    use obzenflow_core::event::{CausalFrontier, ChainPayload, SystemPayload};

    let stage = StageId::new();
    let foreign = StageId::new();
    let data = stage_journal(&mut *factory, stage, "eligible");
    let (mut ctx, system, _) = context(&mut *factory, vec![(stage, data.clone())], vec![]).await;
    let pipeline = SystemId::new();
    ctx.pipeline_writer = Some(pipeline.into());
    let owner = FlowContext::new("eligible", stage);
    let mut ignored = Vec::new();
    for event in [
        ChainEventFactory::data_event(
            stage.into(),
            "ordinary.business",
            std::num::NonZeroU32::MIN,
            serde_json::json!({}),
        ),
        ChainEventFactory::stage_running(foreign.into(), stage),
        ChainEventFactory::stage_running(stage.into(), foreign),
    ] {
        ignored.push(
            data.append(event.with_flow_context(owner.clone()), Default::default())
                .await
                .unwrap(),
        );
    }
    // A buffer tag and even apparently intact serialized provenance grant no
    // authority. Ignored business records must not attempt causal admission.
    ignored[0] = serde_json::from_value(serde_json::to_value(&ignored[0]).unwrap()).unwrap();
    let wrong_pipeline = system
        .append(
            SystemEventFactory::new(SystemId::new()).pipeline_not_started(),
            Default::default(),
        )
        .await
        .unwrap();
    let unused_system = system
        .append(
            SystemEventFactory::new(pipeline).metrics_ready(),
            Default::default(),
        )
        .await
        .unwrap();
    with_snapshot(CausalFrontier::default(), async {
        Action::UpdateMetrics {
            events: ignored.into(),
            journal_kind: MetricsJournalKind::Data,
            journal_stage: stage,
        }
        .execute(&mut ctx)
        .await
        .unwrap();
        ctx.fold_system_record(&wrong_pipeline).unwrap();
        ctx.fold_system_record(&unused_system).unwrap();
        assert_eq!(capture(), CausalFrontier::default());
        assert!(ctx.metrics_store.stage_vector_clocks.is_empty());
        assert!(ctx.metrics_store.system_vector_clocks.is_empty());
        assert!(ctx.metrics_store.pipeline_state.is_empty());
        assert!(ctx.metrics_store.last_event_id.is_none());
    })
    .await;

    let completed = data
        .append(
            ChainEventFactory::stage_completed(
                stage.into(),
                stage,
                ExecutionAccounting {
                    events_processed_total: 7,
                    ..Default::default()
                },
            )
            .with_flow_context(owner),
            Default::default(),
        )
        .await
        .unwrap();
    with_snapshot(CausalFrontier::default(), async {
        Action::UpdateMetrics {
            events: vec![completed.clone()].into(),
            journal_kind: MetricsJournalKind::Data,
            journal_stage: stage,
        }
        .execute(&mut ctx)
        .await
        .unwrap();
        assert_eq!(capture(), CausalFrontier::from_record(&completed).unwrap());
        assert_eq!(
            ctx.metrics_store.stage_metrics[&stage].latest_events_processed_total,
            Some(7)
        );

        let reconstructed =
            serde_json::from_value(serde_json::to_value(&completed).unwrap()).unwrap();
        let mut mutated = completed.clone();
        let ChainPayload::Execution(ExecutionPayload::StageLifecycle(
            StageLifecycleFact::Completed {
                accounting: Some(accounting),
                ..
            },
        )) = &mut mutated.payload
        else {
            unreachable!()
        };
        accounting.events_processed_total = 999;
        for rejected in [reconstructed, mutated] {
            assert!(Action::UpdateMetrics {
                events: vec![rejected].into(),
                journal_kind: MetricsJournalKind::Data,
                journal_stage: stage,
            }
            .execute(&mut ctx)
            .await
            .is_err());
            assert_eq!(
                ctx.metrics_store.stage_metrics[&stage].latest_events_processed_total,
                Some(7),
                "unadmitted data cannot mutate the projection before failing"
            );
        }
    })
    .await;

    let not_started = system
        .append(
            SystemEventFactory::new(pipeline).pipeline_not_started(),
            Default::default(),
        )
        .await
        .unwrap();
    with_snapshot(CausalFrontier::default(), async {
        ctx.fold_system_record(&not_started).unwrap();
        assert_eq!(
            capture(),
            CausalFrontier::from_record(&not_started).unwrap()
        );
        assert_eq!(ctx.metrics_store.pipeline_state, "not_started");
        let reconstructed =
            serde_json::from_value(serde_json::to_value(&not_started).unwrap()).unwrap();
        let mut mutated = not_started.clone();
        mutated.payload = SystemPayload::PipelineLifecycle(
            obzenflow_core::event::PipelineLifecycleEvent::Drained,
        );
        for rejected in [reconstructed, mutated] {
            assert!(ctx.fold_system_record(&rejected).is_err());
            assert_eq!(ctx.metrics_store.pipeline_state, "not_started");
        }
    })
    .await;
}

fn reproduced(
    stage: StageId,
    stage_name: &str,
    payload: obzenflow_core::event::payloads::execution_payload::ExecutionPayload,
) -> ChainEvent {
    let mut event = committed(stage, stage_name, payload, 10);
    let recorded = StageId::new();
    event.writer_id = recorded.into();
    event.replay_context = Some(obzenflow_core::event::provenance::ReplayContext {
        original_event_id: event.id,
        original_flow_id: "recorded".into(),
        original_stage_id: recorded,
    });
    event
}

fn opened_fact(
    unit: &str,
    surface: obzenflow_core::metrics::ControlSurface,
) -> obzenflow_core::event::payloads::execution_payload::ExecutionPayload {
    use obzenflow_core::event::payloads::execution_payload::{
        CircuitBreakerFact, CircuitBreakerOpenTrigger, ExecutionPayload,
    };
    ExecutionPayload::CircuitBreaker(CircuitBreakerFact::Opened {
        unit: unit.into(),
        surface,
        cooldown_ms: 1,
        error_rate: 1.0,
        failure_count: 1,
        trigger: CircuitBreakerOpenTrigger::ConsecutiveFailures,
        observed_calls: 1,
        slow_call_rate: None,
        slow_call_count: None,
        last_error: None,
    })
}

fn mode_fact(
    unit: &str,
    surface: obzenflow_core::metrics::ControlSurface,
) -> obzenflow_core::event::payloads::execution_payload::ExecutionPayload {
    use obzenflow_core::event::payloads::execution_payload::{
        ExecutionPayload, RateLimiterFact, RateLimiterMode,
    };
    ExecutionPayload::RateLimiter(RateLimiterFact::ModeChange {
        unit: unit.into(),
        surface,
        mode_from: RateLimiterMode::Normal,
        mode_to: RateLimiterMode::Limiting,
        limit_rate: 1.0,
    })
}

fn stage_unit(
    stage: StageId,
    surface: obzenflow_core::metrics::ControlSurface,
) -> obzenflow_core::metrics::ControlUnit {
    obzenflow_core::metrics::ControlUnit::new(
        obzenflow_core::metrics::ControlUnitOwner::Stage(stage),
        surface,
    )
}

fn unit_stamp(
    observer: StageId,
    capture_seq: u64,
    capture_reason: obzenflow_core::event::observability::CaptureReason,
) -> obzenflow_core::event::observability::CaptureStamp {
    use obzenflow_core::event::observability::*;
    CaptureStamp {
        capture_scope: test_scope(),
        observer: observer.into(),
        capture_seq: CaptureSeq(capture_seq),
        capture_reason,
        observed_at_ms: capture_seq * 10,
    }
}

fn breaker_record(
    unit: &str,
    surface: obzenflow_core::metrics::ControlSurface,
    requests_total: u64,
) -> obzenflow_core::event::observability::ObservationRecord {
    use obzenflow_core::event::observability::*;
    ObservationRecord::CircuitBreakerMeasurements(CircuitBreakerMeasurements {
        unit: unit.into(),
        surface,
        capture: None,
        requests_total,
        successes_total: requests_total,
        failures_total: 0,
        slow_total: 0,
        rejections_total: 0,
        opened_total: 0,
        consecutive_failures: 0,
        time_closed_seconds: 1.0,
        time_open_seconds: 0.0,
        time_half_open_seconds: 0.0,
    })
}

fn limiter_record(
    unit: &str,
    surface: obzenflow_core::metrics::ControlSurface,
    delayed_total: u64,
    bucket_tokens: f64,
) -> obzenflow_core::event::observability::ObservationRecord {
    use obzenflow_core::event::observability::*;
    let bucket_capacity = 10.0;
    ObservationRecord::RateLimiterMeasurements(RateLimiterMeasurements {
        unit: unit.into(),
        surface,
        capture: None,
        events_total: delayed_total,
        delayed_total,
        tokens_consumed_total: delayed_total as f64,
        delay_seconds_total: 0.0,
        bucket_tokens,
        bucket_capacity,
        utilization: 1.0 - bucket_tokens / bucket_capacity,
    })
}

fn window_record(
    unit: &str,
    surface: obzenflow_core::metrics::ControlSurface,
    utilization_percent: f64,
) -> obzenflow_core::event::observability::ObservationRecord {
    obzenflow_core::event::observability::ObservationRecord::RateLimiterUtilisation {
        unit: unit.into(),
        surface,
        utilization_percent,
        events_in_window: 1,
        window_size_ms: 1_000,
    }
}

fn record_carrier(
    stage: StageId,
    stamp: obzenflow_core::event::observability::CaptureStamp,
    records: Vec<obzenflow_core::event::observability::ObservationRecord>,
) -> ChainEvent {
    let mut event = ChainEventFactory::data_event(
        stage.into(),
        "metrics.measurements",
        std::num::NonZeroU32::MIN,
        serde_json::json!({}),
    );
    event.flow_context.stage_id = stage;
    let mut packet = obzenflow_core::event::observability::ObservabilityContext::new(stamp);
    packet.records = records;
    event.envelope.observability = Some(packet);
    event
}

async fn control_context(
    factory: &mut dyn FlowJournalFactory,
    stages: Vec<(StageId, &str, Arc<ObservedJournal<ChainEvent>>)>,
    reproduced_transition: ReproducedTransition,
    seeded: super::control_fold::SeededUnits,
) -> (Context, Arc<Exports>) {
    let data = stages
        .iter()
        .map(|(stage, _, journal)| (*stage, journal.clone() as Arc<dyn Journal<ChainEvent>>))
        .collect();
    let (mut ctx, _, exports) = context(factory, data, vec![]).await;
    ctx.metrics_store.reproduced_transition = reproduced_transition;
    ctx.metrics_store.seed_control_units(seeded);
    ctx.metrics_store.observations.activate_scope(test_scope());
    for (stage, name, _) in stages {
        ctx.stage_metadata.insert(
            stage,
            obzenflow_core::metrics::StageMetadata {
                name: name.into(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_name: "payment".into(),
                flow_id: None,
            },
        );
    }
    (ctx, exports)
}

async fn published(ctx: &mut Context, exports: &Exports) -> AppMetricsSnapshot {
    refresh(ctx).await;
    exports
        .0
        .lock()
        .unwrap()
        .last()
        .cloned()
        .expect("the export tick publishes a snapshot")
}

pub async fn replay_tail_reproduced_opening_returns_open(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::payloads::execution_payload::CircuitState;
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let surface = ControlSurface::of_call(StageType::Transform, &"payment.authorize".into());
    let journal = stage_journal(&mut *factory, stage, "authorize_payment");
    journal
        .append(
            reproduced(
                stage,
                "authorize_payment",
                opened_fact("authorize_payment", surface.clone()),
            ),
            Default::default(),
        )
        .await
        .unwrap();
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "authorize_payment", journal)],
        ReproducedTransition::Keep,
        Default::default(),
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    assert_eq!(
        snapshot
            .circuit_breaker_state
            .get(&stage_unit(stage, surface))
            .copied(),
        Some(CircuitState::Open)
    );
}

pub async fn breaker_state_reproduced_opening_returns_closed(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    use obzenflow_core::event::payloads::execution_payload::CircuitState;
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let surface = ControlSurface::of_call(StageType::Transform, &"payment.authorize".into());
    let journal = stage_journal(&mut *factory, stage, "authorize_payment");
    journal
        .append(
            reproduced(
                stage,
                "authorize_payment",
                opened_fact("authorize_payment", surface.clone()),
            ),
            Default::default(),
        )
        .await
        .unwrap();
    let unit = stage_unit(stage, surface);
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "authorize_payment", journal)],
        ReproducedTransition::Skip,
        super::control_fold::SeededUnits {
            breakers: [unit.clone()].into(),
            ..Default::default()
        },
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    assert_eq!(
        snapshot.circuit_breaker_state.get(&unit).copied(),
        Some(CircuitState::Closed)
    );
}

pub async fn source_unit_replay_returns_zero_counts(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::payloads::execution_payload::{CircuitState, RateLimiterMode};
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let journal = stage_journal(&mut *factory, stage, "web_orders");
    let poll = stage_unit(stage, ControlSurface::SourcePoll);
    let ingress = stage_unit(stage, ControlSurface::Ingress);
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "web_orders", journal)],
        ReproducedTransition::Keep,
        super::control_fold::SeededUnits {
            breakers: [poll.clone()].into(),
            limiters: [poll.clone(), ingress.clone()].into(),
            ..Default::default()
        },
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    assert_eq!(
        snapshot.circuit_breaker_state.get(&poll).copied(),
        Some(CircuitState::Closed)
    );
    for totals in [
        &snapshot.circuit_breaker_requests_total,
        &snapshot.circuit_breaker_successes_total,
        &snapshot.circuit_breaker_failures_total,
        &snapshot.circuit_breaker_slow_total,
        &snapshot.circuit_breaker_opened_total,
    ] {
        assert_eq!(totals.get(&poll).copied(), Some(0));
    }
    for unit in [&poll, &ingress] {
        assert_eq!(
            snapshot.rate_limiter_delayed_total.get(unit).copied(),
            Some(0)
        );
        assert_eq!(
            snapshot.rate_limiter_delay_seconds_total.get(unit).copied(),
            Some(0.0)
        );
        assert_eq!(
            snapshot.rate_limiter_mode.get(unit).copied(),
            Some(RateLimiterMode::Normal)
        );
        assert!(!snapshot.rate_limiter_events_total.contains_key(unit));
        assert!(!snapshot.rate_limiter_utilization.contains_key(unit));
    }
    assert!(!snapshot
        .circuit_breaker_rejections_total
        .contains_key(&poll));
}

pub async fn mode_fact_committed_sets_mode_gauge(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::payloads::execution_payload::RateLimiterMode;
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let surface = ControlSurface::of_call(StageType::Transform, &"payment.authorize".into());
    let journal = stage_journal(&mut *factory, stage, "authorize_payment");
    journal
        .append(
            committed(
                stage,
                "authorize_payment",
                mode_fact("authorize_payment", surface.clone()),
                10,
            ),
            Default::default(),
        )
        .await
        .unwrap();
    let unit = stage_unit(stage, surface);
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "authorize_payment", journal)],
        ReproducedTransition::Skip,
        super::control_fold::SeededUnits {
            limiters: [unit.clone()].into(),
            ..Default::default()
        },
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    assert_eq!(
        snapshot.rate_limiter_mode.get(&unit).copied(),
        Some(RateLimiterMode::Limiting)
    );
}

pub async fn snapshot_clock_past_transition_returns_state(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    use obzenflow_core::event::payloads::execution_payload::{CircuitState, RateLimiterMode};
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let breaker = ControlSurface::of_call(StageType::Transform, &"payment.authorize".into());
    let limiter = ControlSurface::of_call(StageType::Transform, &"payment.capture".into());
    let journal = stage_journal(&mut *factory, stage, "authorize_payment");
    let mut transitions = Vec::new();
    for (payload, event_time) in [
        (opened_fact("authorize_payment", breaker.clone()), 10),
        (mode_fact("authorize_payment", limiter.clone()), 11),
    ] {
        let record = journal
            .append(
                committed(stage, "authorize_payment", payload, event_time),
                Default::default(),
            )
            .await
            .unwrap();
        transitions.push(record.local_sequence());
    }
    journal
        .append(fact(stage, stage.into(), 1, 0), Default::default())
        .await
        .unwrap();
    let breaker = stage_unit(stage, breaker);
    let limiter = stage_unit(stage, limiter);
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "authorize_payment", journal)],
        ReproducedTransition::Skip,
        super::control_fold::SeededUnits {
            breakers: [breaker.clone()].into(),
            limiters: [limiter.clone()].into(),
            ..Default::default()
        },
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    let clock = snapshot.stage_vector_clocks[&stage];
    assert!(transitions.iter().all(|position| clock > *position));
    assert_eq!(
        (
            snapshot.circuit_breaker_state.get(&breaker).copied(),
            snapshot.rate_limiter_mode.get(&limiter).copied(),
        ),
        (Some(CircuitState::Open), Some(RateLimiterMode::Limiting))
    );
}

pub async fn mode_fact_reproduced_resume_skipped(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::payloads::execution_payload::RateLimiterMode;
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let surface = ControlSurface::of_call(StageType::Transform, &"payment.authorize".into());
    let journal = stage_journal(&mut *factory, stage, "authorize_payment");
    journal
        .append(
            reproduced(
                stage,
                "authorize_payment",
                mode_fact("authorize_payment", surface.clone()),
            ),
            Default::default(),
        )
        .await
        .unwrap();
    let unit = stage_unit(stage, surface);
    for (reproduced_transition, mode) in [
        (ReproducedTransition::Keep, RateLimiterMode::Limiting),
        (ReproducedTransition::Skip, RateLimiterMode::Normal),
    ] {
        let (mut ctx, exports) = control_context(
            &mut *factory,
            vec![(stage, "authorize_payment", journal.clone())],
            reproduced_transition,
            super::control_fold::SeededUnits {
                limiters: [unit.clone()].into(),
                ..Default::default()
            },
        )
        .await;
        let snapshot = published(&mut ctx, &exports).await;
        assert_eq!(
            snapshot.rate_limiter_mode.get(&unit).copied(),
            Some(mode),
            "reproduced transition: {reproduced_transition:?}"
        );
    }
}

pub async fn limiter_start_seeds_normal_mode(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::payloads::execution_payload::RateLimiterMode;
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let journal = stage_journal(&mut *factory, stage, "authorize_payment");
    let unit = stage_unit(
        stage,
        ControlSurface::of_call(StageType::Transform, &"payment.authorize".into()),
    );
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "authorize_payment", journal)],
        ReproducedTransition::Skip,
        super::control_fold::SeededUnits {
            limiters: [unit.clone()].into(),
            ..Default::default()
        },
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    assert_eq!(
        snapshot.rate_limiter_mode.get(&unit).copied(),
        Some(RateLimiterMode::Normal)
    );
}

pub async fn utilization_window_record_keeps_bucket_value(
    mut factory: Box<dyn FlowJournalFactory>,
) {
    use obzenflow_core::event::observability::CaptureReason;
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let surface = ControlSurface::of_call(StageType::Transform, &"payment.authorize".into());
    let journal = stage_journal(&mut *factory, stage, "authorize_payment");
    for (capture_seq, record) in [
        (
            1,
            limiter_record("authorize_payment", surface.clone(), 4, 2.5),
        ),
        (2, window_record("authorize_payment", surface.clone(), 25.0)),
    ] {
        journal
            .append(
                record_carrier(
                    stage,
                    unit_stamp(stage, capture_seq, CaptureReason::Record),
                    vec![record],
                ),
                Default::default(),
            )
            .await
            .unwrap();
    }
    let unit = stage_unit(stage, surface);
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "authorize_payment", journal)],
        ReproducedTransition::Skip,
        Default::default(),
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    assert_eq!(
        snapshot.rate_limiter_bucket_tokens.get(&unit).copied(),
        Some(2.5)
    );
    assert_eq!(
        snapshot.rate_limiter_utilization.get(&unit).copied(),
        Some(0.75)
    );
}

pub async fn window_record_newer_capture_replaces_gauge(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::observability::CaptureReason;
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let surface = ControlSurface::of_call(StageType::Transform, &"payment.authorize".into());
    let journal = stage_journal(&mut *factory, stage, "authorize_payment");
    for (capture_seq, utilization_percent) in [(1, 25.0), (3, 60.0), (2, 40.0)] {
        journal
            .append(
                record_carrier(
                    stage,
                    unit_stamp(stage, capture_seq, CaptureReason::Periodic),
                    vec![window_record(
                        "authorize_payment",
                        surface.clone(),
                        utilization_percent,
                    )],
                ),
                Default::default(),
            )
            .await
            .unwrap();
    }
    let unit = stage_unit(stage, surface);
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "authorize_payment", journal)],
        ReproducedTransition::Skip,
        Default::default(),
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    assert_eq!(
        snapshot.rate_limiter_window_utilization.get(&unit).copied(),
        Some(0.6)
    );
}

pub async fn unit_earlier_final_returns_later_value(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::observability::{CaptureReason, CaptureStamp};
    use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
    let surface =
        ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into());
    let unit = ControlUnit::new(
        ControlUnitOwner::Composite("assistant".into()),
        surface.clone(),
    );
    let (plan, answer) = (StageId::new(), StageId::new());
    let plan_journal = stage_journal(&mut *factory, plan, "assistant__plan");
    let answer_journal = stage_journal(&mut *factory, answer, "assistant__answer");
    plan_journal
        .append(
            record_carrier(
                plan,
                CaptureStamp {
                    observed_at_ms: 50,
                    ..unit_stamp(plan, 7, CaptureReason::Final)
                },
                vec![breaker_record("assistant", surface.clone(), 5)],
            ),
            Default::default(),
        )
        .await
        .unwrap();
    answer_journal
        .append(
            record_carrier(
                answer,
                unit_stamp(answer, 6, CaptureReason::Record),
                vec![breaker_record("assistant", surface.clone(), 9)],
            ),
            Default::default(),
        )
        .await
        .unwrap();
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![
            (plan, "assistant__plan", plan_journal),
            (answer, "assistant__answer", answer_journal),
        ],
        ReproducedTransition::Skip,
        super::control_fold::SeededUnits {
            several_callers: [unit.clone()].into(),
            ..Default::default()
        },
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    assert_eq!(
        snapshot
            .circuit_breaker_requests_total
            .iter()
            .collect::<Vec<_>>(),
        vec![(&unit, &9)]
    );
}

pub async fn unit_record_clock_stepped_back_replaces(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::observability::{CaptureReason, CaptureStamp};
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let journal = stage_journal(&mut *factory, stage, "web_orders");
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "web_orders", journal.clone())],
        ReproducedTransition::Skip,
        Default::default(),
    )
    .await;
    let unit = stage_unit(stage, ControlSurface::SourcePoll);
    for (capture_seq, capture_reason, observed_at_ms, delayed_total) in [
        (41, CaptureReason::Record, 1_000_500, 4),
        (43, CaptureReason::Final, 998_900, 6),
    ] {
        journal
            .append(
                record_carrier(
                    stage,
                    CaptureStamp {
                        observed_at_ms,
                        ..unit_stamp(stage, capture_seq, capture_reason)
                    },
                    vec![limiter_record(
                        "web_orders",
                        ControlSurface::SourcePoll,
                        delayed_total,
                        2.5,
                    )],
                ),
                Default::default(),
            )
            .await
            .unwrap();
        let snapshot = published(&mut ctx, &exports).await;
        assert_eq!(
            snapshot.rate_limiter_delayed_total.get(&unit).copied(),
            Some(delayed_total)
        );
    }
}

pub async fn composite_one_caller_clock_back_replaces(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::observability::{CaptureReason, CaptureStamp};
    use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
    let surface =
        ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into());
    let map = StageId::new();
    let journal = stage_journal(&mut *factory, map, "summary__map");
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(map, "summary__map", journal.clone())],
        ReproducedTransition::Skip,
        Default::default(),
    )
    .await;
    let unit = ControlUnit::new(
        ControlUnitOwner::Composite("summary".into()),
        surface.clone(),
    );
    for (capture_seq, capture_reason, observed_at_ms, requests_total) in [
        (41, CaptureReason::Record, 1_000_500, 4),
        (43, CaptureReason::Final, 998_900, 6),
    ] {
        journal
            .append(
                record_carrier(
                    map,
                    CaptureStamp {
                        observed_at_ms,
                        ..unit_stamp(map, capture_seq, capture_reason)
                    },
                    vec![breaker_record("summary", surface.clone(), requests_total)],
                ),
                Default::default(),
            )
            .await
            .unwrap();
        let snapshot = published(&mut ctx, &exports).await;
        assert_eq!(
            snapshot.circuit_breaker_requests_total.get(&unit).copied(),
            Some(requests_total)
        );
    }
}

pub async fn stage_two_effects_separates_series(mut factory: Box<dyn FlowJournalFactory>) {
    use obzenflow_core::event::observability::CaptureReason;
    use obzenflow_core::event::payloads::execution_payload::{CircuitState, RateLimiterMode};
    use obzenflow_core::metrics::ControlSurface;
    let stage = StageId::new();
    let email = ControlSurface::of_call(StageType::Transform, &"notify.email".into());
    let sms = ControlSurface::of_call(StageType::Transform, &"notify.sms".into());
    let journal = stage_journal(&mut *factory, stage, "notify_customer");
    let carrier = record_carrier(
        stage,
        unit_stamp(stage, 3, CaptureReason::Record),
        [(1, email.clone(), 10, 4), (2, sms.clone(), 7, 2)]
            .into_iter()
            .flat_map(|(capture_seq, surface, delayed_total, requests_total)| {
                let stamp = unit_stamp(stage, capture_seq, CaptureReason::Record);
                [
                    limiter_record("notify_customer", surface.clone(), delayed_total, 0.0),
                    breaker_record("notify_customer", surface, requests_total),
                ]
                .map(|record| record.with_capture(Some(stamp)))
            })
            .collect(),
    );
    journal.append(carrier, Default::default()).await.unwrap();
    for payload in [
        opened_fact("notify_customer", sms.clone()),
        mode_fact("notify_customer", email.clone()),
    ] {
        journal
            .append(
                committed(stage, "notify_customer", payload, 40),
                Default::default(),
            )
            .await
            .unwrap();
    }
    let (mut ctx, exports) = control_context(
        &mut *factory,
        vec![(stage, "notify_customer", journal)],
        ReproducedTransition::Skip,
        Default::default(),
    )
    .await;
    let snapshot = published(&mut ctx, &exports).await;
    let (email, sms) = (stage_unit(stage, email), stage_unit(stage, sms));
    let values = |unit| {
        (
            snapshot.rate_limiter_delayed_total.get(unit).copied(),
            snapshot.circuit_breaker_requests_total.get(unit).copied(),
            snapshot.circuit_breaker_state.get(unit).copied(),
            snapshot.rate_limiter_mode.get(unit).copied(),
        )
    };
    assert_eq!(
        [values(&email), values(&sms)],
        [
            (
                Some(10),
                Some(4),
                Some(CircuitState::Closed),
                Some(RateLimiterMode::Limiting)
            ),
            (
                Some(7),
                Some(2),
                Some(CircuitState::Open),
                Some(RateLimiterMode::Normal)
            ),
        ]
    );
}
