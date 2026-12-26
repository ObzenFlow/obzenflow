// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::execution::{RuntimeExecution, RuntimeMode};
use crate::metrics::control_fold::ControlFold;
use crate::metrics::unit_calls::UnitCalls;
use obzenflow_core::event::observability::{
    CaptureReason, EffectCallMeasurements, ObservabilityContext, ObservationRecord,
    ObservationSource,
};
use obzenflow_core::metrics::{
    AppMetricsSnapshot, ControlSurface, ControlUnit, ControlUnitOwner, DurationBuckets,
};

const WAIT: Duration = Duration::from_secs(4);

struct QuickLedger;

#[async_trait]
impl LedgerPort for QuickLedger {
    async fn write(&self, value: u64) -> Result<LedgerWritten, EffectError> {
        tokio::time::advance(Duration::from_micros(900)).await;
        Ok(LedgerWritten { value: value * 10 })
    }
}

struct SlowRefusingLedger;

#[async_trait]
impl LedgerPort for SlowRefusingLedger {
    async fn write(&self, _: u64) -> Result<LedgerWritten, EffectError> {
        tokio::time::advance(Duration::from_millis(40)).await;
        Err(EffectError::unavailable("ledger", "refused", LedgerRefused))
    }
}

#[derive(Clone, Copy)]
enum PolicyWait {
    AtSinkAdmission,
    BeforeCall,
    BetweenAttempts,
    BeforeRefusal,
}

struct WaitingBoundary(PolicyWait);

#[async_trait]
impl EffectBoundary for WaitingBoundary {
    fn supports_sink_groups(&self) -> bool {
        true
    }

    async fn admit_sink_request(
        &self,
        identity: &EffectIdentity,
        _: &ChainEvent,
        holds: InputHolds,
    ) -> SinkAdmission {
        let surface = ControlSurface::of_call(StageType::Sink, &identity.effect_type.into());
        holds
            .wait_for_limiter(&"effect_stage".into(), &surface, tokio::time::sleep(WAIT))
            .await;
        SinkAdmission::Admitted(SinkPermit {
            closes_group: false,
            started: None,
            finished: None,
        })
    }

    async fn around_repeatable_effect(
        &self,
        identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        let unit = StageKey::from("effect_stage");
        let surface = ControlSurface::of_call(StageType::Transform, &identity.effect_type.into());
        let holds = operation.input_holds();
        let outcome = match self.0 {
            PolicyWait::AtSinkAdmission => {
                EffectBoundaryOutcome::Executed(operation.execute().await)
            }
            PolicyWait::BeforeCall => {
                holds
                    .wait_for_limiter(&unit, &surface, tokio::time::sleep(WAIT))
                    .await;
                EffectBoundaryOutcome::Executed(operation.execute().await)
            }
            PolicyWait::BetweenAttempts => loop {
                let result = operation.execute().await;
                if result.is_ok() {
                    break EffectBoundaryOutcome::Executed(result);
                }
                holds.wait_to_retry(WAIT, Some((&unit, &surface))).await;
            },
            PolicyWait::BeforeRefusal => {
                holds.wait_for_breaker(&unit, &surface, WAIT).await;
                EffectBoundaryOutcome::Aborted(circuit_open())
            }
        };
        EffectBoundaryReport {
            outcome,
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }
}

fn bind_calls(ctx: &mut EffectInvocationContext, calls: &UnitCalls) -> Arc<StageInstrumentation> {
    let stage = stage_mut(ctx);
    let instrumentation = Arc::new(StageInstrumentation::new());
    instrumentation.bind_observations(stage.flow_id, stage.writer_id, &stage.runtime_execution);
    instrumentation.bind_unit_calls(calls, StageType::Transform, &stage.effect_declarations);
    stage.instrumentation = Some(instrumentation.clone());
    instrumentation
}

fn count_calls(ctx: &mut EffectInvocationContext) -> RuntimeExecution {
    let unit = UnitCalls::new(ctx.stage.stage_key.as_str().into());
    bind_calls(ctx, &unit);
    ctx.stage.runtime_execution.clone()
}

fn measured_calls(packet: ObservabilityContext) -> Option<EffectCallMeasurements> {
    packet.records.into_iter().find_map(|record| match record {
        ObservationRecord::EffectCallMeasurements(calls) => Some(EffectCallMeasurements {
            capture: None,
            ..calls
        }),
        _ => None,
    })
}

fn latest_calls(execution: &RuntimeExecution) -> Option<EffectCallMeasurements> {
    execution
        .observations()
        .snapshot()
        .into_iter()
        .find_map(measured_calls)
}

type LedgerEffects = Effects<LedgerWritten, Allowed<(LedgerWrite, ())>>;

fn counted_ledger(
    ledger: Arc<dyn LedgerPort>,
    boundary: Option<Arc<dyn EffectBoundary>>,
) -> (LedgerEffects, RuntimeExecution) {
    let system: Port<dyn LedgerPort> = Port::to(ledger);
    let (mut ctx, _) = calling_context(declaration_for::<Call<LedgerWrite>, _>(&system), boundary);
    let execution = count_calls(&mut ctx);
    (Effects::new(ctx), execution)
}

fn bucket_of(bound: Duration) -> [u64; DurationBuckets::LEN] {
    DurationBuckets::BOUNDS.map(|known| u64::from(known.to_std() == bound))
}

#[tokio::test]
async fn completed_stage_attachment_returns_fold_totals() {
    let execution = RuntimeExecution::new(RuntimeMode::Live, None);
    let flow_id = FlowId::new();
    let digest = UnitCalls::new("digest".into());
    let unit = ControlUnit::new(
        ControlUnitOwner::Composite("digest".into()),
        ControlSurface::of_call(StageType::Transform, &LedgerWrite::EFFECT_TYPE.into()),
    );
    let mut attached = Vec::new();
    for value in [4, 5] {
        let system: Port<dyn LedgerPort> = Port::to(counting_ledger(&Arc::default()));
        let (mut ctx, _) = calling_context(declaration_for::<Call<LedgerWrite>, _>(&system), None);
        let stage = stage_mut(&mut ctx);
        stage.flow_id = flow_id;
        stage.runtime_execution = execution.clone();
        let instrumentation = bind_calls(&mut ctx, &digest);
        LedgerEffects::new(ctx)
            .call(LedgerWrite { value })
            .await
            .expect("the ledger replies");
        instrumentation.transition_to_state("Drained");
        attached.extend(
            instrumentation
                .capture_for_record()
                .and_then(measured_calls),
        );
    }

    let mut fold = ControlFold::default();
    for calls in execution
        .observations()
        .snapshot()
        .into_iter()
        .filter_map(measured_calls)
    {
        fold.observe_effect_calls(unit.clone(), calls);
    }
    let mut parked = AppMetricsSnapshot::default();
    fold.publish(&HashMap::new(), &mut parked);

    let newest = attached
        .into_iter()
        .reduce(|newest, calls| {
            if calls.supersedes(&newest) {
                calls
            } else {
                newest
            }
        })
        .expect("each stage attaches the record of its unit");
    assert_eq!(newest.succeeded_total, 2);
    assert_eq!(parked.effect_calls.get(&unit), Some(&newest));
}

#[tokio::test(start_paused = true)]
async fn effect_call_started_returns_in_flight() {
    let (mut fx, execution) =
        counted_ledger(Arc::new(SlowLedger), Some(test_allow_all_effect_boundary()));
    let probe = async {
        tokio::time::sleep(PROBE).await;
        latest_calls(&execution).expect("the start of the call offers the counts")
    };

    let (reply, during) = tokio::join!(fx.call(LedgerWrite { value: 4 }), probe);

    reply.expect("the slow ledger replies");
    assert_eq!((during.in_flight, during.ended()), (1, 0));
}

#[tokio::test(start_paused = true)]
async fn effect_call_dropped_offers_unresolved() {
    let (mut fx, execution) = counted_ledger(Arc::new(SlowLedger), None);

    let reply = tokio::time::timeout(PROBE, fx.call(LedgerWrite { value: 4 })).await;

    assert!(reply.is_err(), "the stage drops the call before its reply");
    let calls = latest_calls(&execution).expect("the drop of the call offers the counts");
    assert_eq!((calls.in_flight, calls.unresolved_total), (0, 1));
}

#[tokio::test]
async fn effect_call_refused_counts_nothing() {
    let (mut fx, execution) =
        counted_ledger(Arc::new(SlowLedger), Some(Arc::new(AbortingBoundary)));

    let reply = fx.call(LedgerWrite { value: 4 }).await;

    assert!(reply.is_err(), "the boundary refuses the call");
    assert_eq!(latest_calls(&execution), None);
}

#[tokio::test(start_paused = true)]
async fn effect_call_retried_counts_each_attempt() {
    let (mut fx, execution) = counted_ledger(
        Arc::new(FlakySlowLedger::default()),
        Some(Arc::new(WaitingBoundary(PolicyWait::BetweenAttempts))),
    );

    fx.call(LedgerWrite { value: 4 })
        .await
        .expect("the second attempt succeeds");

    let calls = latest_calls(&execution).expect("each attempt offers the counts");
    assert_eq!((calls.failed_total, calls.succeeded_total), (1, 1));
}

#[tokio::test]
async fn call_without_policy_counts_succeeded() {
    let (mut fx, repeatable) = counted_ledger(counting_ledger(&Arc::default()), None);
    fx.call(LedgerWrite { value: 4 })
        .await
        .expect("the ledger replies");

    let calls = latest_calls(&repeatable).expect("the call offers the counts");
    assert_eq!((calls.started(), calls.succeeded_total), (1, 1));
}

#[tokio::test]
async fn transactional_call_counts_succeeded() {
    for boundary in [None, Some(test_allow_all_effect_boundary())] {
        let stage = StageId::new();
        let mut ctx = transactional_invocation_context_with_mode(
            Arc::new(MemoryJournal::new(JournalOwner::stage(stage))),
            parent_envelope(WriterId::from(stage)),
            None,
            EffectRuntimeMode::Live,
            EffectPortRegistry::new(),
            &transactional_ledger(Arc::new(TransactionalCountingPort {
                calls: Arc::default(),
                commit: true,
            })),
        );
        ctx.effect_boundary = boundary;
        let execution = count_calls(&mut ctx);
        EffectsCore::new(ctx)
            .call_request(TransactionalCounting { value: 7 })
            .await
            .expect("the transaction commits");

        let calls = latest_calls(&execution).expect("the call offers the counts");
        assert_eq!((calls.started(), calls.succeeded_total), (1, 1));
    }
}

#[tokio::test(start_paused = true)]
async fn effect_duration_sub_millisecond_keeps_nanos() {
    let (mut fx, execution) = counted_ledger(Arc::new(QuickLedger), None);

    fx.call(LedgerWrite { value: 4 })
        .await
        .expect("the quick ledger replies");

    let succeeded = latest_calls(&execution)
        .expect("the call offers the counts")
        .succeeded;
    assert_eq!(succeeded.duration_seconds_total, 0.0009);
    assert_eq!(
        succeeded.duration_buckets.counts(),
        &bucket_of(Duration::from_millis(1))
    );
}

#[test]
fn call_duration_held_map_excludes_offer() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let clock = runtime.handle().clone();
    let (mut fx, heartbeat, execution) = runtime.block_on(async {
        let system: Port<dyn LedgerPort> = Port::to(Arc::new(QuickLedger));
        let (mut ctx, heartbeat) =
            calling_context(declaration_for::<Call<LedgerWrite>, _>(&system), None);
        let execution = count_calls(&mut ctx);
        (LedgerEffects::new(ctx), heartbeat, execution)
    });
    let held = execution.observations().hold_map();
    let (tx, rx) = std::sync::mpsc::channel();
    let calling = std::thread::spawn(move || {
        runtime
            .block_on(fx.call(LedgerWrite { value: 4 }))
            .expect("the quick ledger replies");
        tx.send(heartbeat.activity_seconds()).unwrap();
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(100)).is_err(),
        "the start of the call waits for the map"
    );
    {
        let _clock = clock.enter();
        futures::executor::block_on(tokio::time::advance(Duration::from_secs(1)));
    }

    drop(held);
    calling.join().unwrap();

    let calls = latest_calls(&execution).expect("the call offers the counts");
    assert_eq!(calls.succeeded.duration_seconds_total, 0.0009);
    assert_eq!(rx.recv().unwrap().get(StageActivityKind::Calling), 0.0009);
}

#[tokio::test(start_paused = true)]
async fn failed_call_duration_counts_failed_object() {
    let (mut fx, execution) = counted_ledger(Arc::new(SlowRefusingLedger), None);

    let reply = fx.call(LedgerWrite { value: 4 }).await;

    assert!(reply.is_err(), "the ledger refuses the write");
    let calls = latest_calls(&execution).expect("the call offers the counts");
    let failed = calls.failed.expect("the call failed");
    assert_eq!(failed.duration_seconds_total, 0.04);
    assert_eq!(
        failed.duration_buckets.counts(),
        &bucket_of(Duration::from_millis(50))
    );
    assert_eq!(calls.succeeded.duration_buckets.total(), 0);
}

#[tokio::test(start_paused = true)]
async fn effect_call_second_attempt_records_wait() {
    let (mut fx, execution) = counted_ledger(
        Arc::new(FlakySlowLedger::default()),
        Some(Arc::new(WaitingBoundary(PolicyWait::BetweenAttempts))),
    );

    fx.call(LedgerWrite { value: 4 })
        .await
        .expect("the second attempt succeeds");

    let calls = latest_calls(&execution).expect("the wait offers the counts");
    assert_eq!(calls.wait_seconds_total, WAIT.as_secs_f64());
}

#[tokio::test(start_paused = true)]
async fn effect_wait_refused_call_counts_seconds() {
    let (mut fx, execution) = counted_ledger(
        Arc::new(SlowLedger),
        Some(Arc::new(WaitingBoundary(PolicyWait::BeforeRefusal))),
    );

    let reply = fx.call(LedgerWrite { value: 4 }).await;

    assert!(reply.is_err(), "the boundary refuses the call");
    let calls = latest_calls(&execution).expect("the wait offers the counts");
    assert_eq!(calls.started(), 0);
    assert_eq!(calls.wait_seconds_total, WAIT.as_secs_f64());
}

#[tokio::test(start_paused = true)]
async fn sink_limiter_wait_counts_seconds() {
    let stage = StageId::new();
    let port = Port::to(CountWrites(Arc::default()));
    let declaration = declaration_for::<Call<SinkWrite>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .expect("the registration of the system collects")
        .into_run_registry();
    let mut ctx = ledger_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(stage))),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    let execution = count_calls(&mut ctx);
    let role = perform(|row: &LedgerWritten| SinkWrite { value: row.value }).through(port);
    let mut group = Box::new(crate::effects::runtime::SinkGroup::new(
        Arc::new(role),
        Arc::new(WaitingBoundary(PolicyWait::AtSinkAdmission)),
    ));

    admit_ledger_rows(group.as_mut(), &ctx, stage, 2).await;
    group.finish().await.expect("the sink delivers");

    let calls = latest_calls(&execution).expect("the waits offer the counts");
    assert_eq!(calls.wait_seconds_total, 2.0 * WAIT.as_secs_f64());
}

#[tokio::test(start_paused = true)]
async fn effect_wait_second_cursor_excludes_handler() {
    let system = rebuild_register(&Arc::default(), 0, false);
    let (mut ctx, _) = calling_context(
        declaration_for::<Call<RebuildRow>, _>(&system),
        Some(Arc::new(WaitingBoundary(PolicyWait::BeforeCall))),
    );
    let execution = count_calls(&mut ctx);
    let mut fx = Effects::<LedgerWritten, Allowed<(RebuildRow, ())>>::new(ctx);

    for value in [4, 5] {
        fx.call(RebuildRow { value })
            .await
            .expect("the register replies");
        tokio::time::sleep(Duration::from_secs(3)).await;
    }

    let calls = latest_calls(&execution).expect("the waits offer the counts");
    assert_eq!(calls.wait_seconds_total, 2.0 * WAIT.as_secs_f64());
}

#[tokio::test(start_paused = true)]
async fn effect_wait_attempt_start_returns_zero() {
    let stage = StageId::new();
    let system: Port<dyn LedgerPort> = Port::to(counting_ledger(&Arc::default()));
    let declaration = declaration_for::<Call<LedgerCharge>, _>(&system);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .expect("the registration of the system collects")
        .into_run_registry();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    *journal.append_takes.lock().unwrap() = WAIT;
    let mut ctx = ledger_context(
        journal,
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    let execution = count_calls(&mut ctx);
    let mut fx = Effects::<LedgerWritten, Allowed<(LedgerCharge, ())>>::new(ctx);
    let began = tokio::time::Instant::now();

    fx.call(LedgerCharge { value: 4 })
        .await
        .expect("the ledger replies");

    assert!(began.elapsed() >= WAIT, "the start of the attempt appends");
    let calls = latest_calls(&execution).expect("the call offers the counts");
    assert_eq!(calls.wait_seconds_total, 0.0);
    assert_eq!(calls.succeeded.duration_seconds_total, 0.0);
}

#[tokio::test]
async fn live_call_reconstructing_stage_offers_measurements() {
    let stage = StageId::new();
    let system: Port<dyn LedgerPort> = Port::to(counting_ledger(&Arc::default()));
    let declaration = declaration_for::<Call<LedgerWrite>, _>(&system);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .expect("the registration of the system collects")
        .into_run_registry();
    let context = |journal: Arc<MemoryJournal<ChainEvent>>, history| {
        ledger_context(
            journal,
            stage,
            registry.clone(),
            vec![declaration.runtime_projection()],
            history,
        )
    };
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    LedgerEffects::new(context(journal.clone(), None))
        .call(LedgerWrite { value: 4 })
        .await
        .expect("the live run records the call");
    let records = effect_records(&journal);
    let history = EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
        .expect("index the live history");
    let mut ctx = context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(stage))),
        Some(Arc::new(history)),
    );
    let rebuilt = ctx.stage.stage_id;
    stage_mut(&mut ctx).runtime_execution = RuntimeExecution::new(
        RuntimeMode::Rebuild {
            stages: vec![rebuilt],
        },
        None,
    );
    let execution = count_calls(&mut ctx);
    let instrumentation = ctx.stage.instrumentation.clone().unwrap();

    LedgerEffects::new(ctx)
        .call(LedgerWrite { value: 4 })
        .await
        .expect("the rebuild calls the ledger again");

    assert!(
        instrumentation
            .capture_observability(CaptureReason::Record)
            .is_none(),
        "the stage of a rebuild captures nothing"
    );
    let calls = latest_calls(&execution).expect("the live call offers the counts");
    assert_eq!(calls.succeeded_total, 1);
}
