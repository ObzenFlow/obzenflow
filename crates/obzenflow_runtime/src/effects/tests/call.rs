// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::commands::{perform, AnswersEffect};
use crate::effects::SystemPortEvidence;
use crate::effects::{AtLeastOnce, EffectName, ExactlyOnceIdempotent, ExactlyOnceKeyed, Keyed};
use crate::systems::Port;
use obzenflow_core::event::observability::StageActivityKind;

mod unit_calls;

#[derive(Debug, thiserror::Error)]
#[error("the ledger refused the write")]
struct LedgerRefused;

#[crate::effects::port]
#[async_trait]
trait LedgerPort: Send + Sync {
    async fn write(&self, value: u64) -> Result<LedgerWritten, EffectError>;
}

struct CountingLedger {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl LedgerPort for CountingLedger {
    async fn write(&self, value: u64) -> Result<LedgerWritten, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(LedgerWritten { value: value * 10 })
    }
}

struct RefusingLedger;

#[async_trait]
impl LedgerPort for RefusingLedger {
    async fn write(&self, _: u64) -> Result<LedgerWritten, EffectError> {
        Err(EffectError::unavailable("ledger", "refused", LedgerRefused))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct LedgerWritten {
    value: u64,
}

impl TypedPayload for LedgerWritten {
    const EVENT_TYPE: &'static str = "test.ledger_written";
}

#[derive(Clone, Debug, serde::Serialize)]
struct LedgerWrite {
    value: u64,
}

#[async_trait]
impl CallRequest for LedgerWrite {
    const EFFECT_TYPE: &'static str = "test.ledger_write";
    const METHOD: &'static str = "write";
    type Guarantee = ExactlyOnceKeyed;
    type Port = dyn LedgerPort;
    type Outcome = LedgerWritten;
    type Records = DomainFacts;

    async fn call(
        &self,
        ledger: &dyn LedgerPort,
        _: &mut EffectContext,
    ) -> Result<LedgerWritten, EffectError> {
        ledger.write(self.value).await
    }
}

impl Keyed for LedgerWrite {
    fn idempotency_key(&self) -> IdempotencyKey {
        IdempotencyKey(format!("ledger:{}", self.value))
    }
}

impl KeyRule<LedgerWrite> for ExactlyOnceKeyed {
    fn key(request: &LedgerWrite) -> Option<IdempotencyKey> {
        Some(request.idempotency_key())
    }
}

#[derive(Clone, Debug, serde::Serialize)]
struct LedgerCheck {
    value: u64,
}

#[async_trait]
impl CallRequest for LedgerCheck {
    const EFFECT_TYPE: &'static str = "test.ledger_check";
    const METHOD: &'static str = "write";
    type Guarantee = ExactlyOnceIdempotent;
    type Port = dyn LedgerPort;
    type Outcome = LedgerWritten;
    type Records = DomainFacts;

    async fn call(
        &self,
        ledger: &dyn LedgerPort,
        _: &mut EffectContext,
    ) -> Result<LedgerWritten, EffectError> {
        ledger.write(self.value).await
    }
}

#[derive(Clone, Debug, serde::Serialize)]
struct LedgerCharge {
    value: u64,
}

#[async_trait]
impl CallRequest for LedgerCharge {
    const EFFECT_TYPE: &'static str = "test.ledger_charge";
    const METHOD: &'static str = "write";
    type Guarantee = AtLeastOnce;
    type Port = dyn LedgerPort;
    type Outcome = LedgerWritten;
    type Records = DomainFacts;

    async fn call(
        &self,
        ledger: &dyn LedgerPort,
        _: &mut EffectContext,
    ) -> Result<LedgerWritten, EffectError> {
        ledger.write(self.value).await
    }
}

const LEDGER_PORT: EffectPortSlot<dyn LedgerPort> = EffectPortSlot::new("port");

#[derive(Clone, Debug)]
struct HandWrittenLedgerWrite {
    request: LedgerWrite,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for HandWrittenLedgerWrite {
    const EFFECT_TYPE: &'static str = "test.ledger_write";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceKeyed;
    type BindingMode = Named<SystemPortEvidence>;
    type Outcome = LedgerWritten;
    type OutcomeSemantics = DomainFacts;

    fn label(&self) -> &str {
        "test.ledger_write"
    }

    fn canonical_input(&self) -> Value {
        json!(self.request)
    }

    async fn execute(&self, ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        let ledger = ctx.port(LEDGER_PORT)?;
        ledger.write(self.request.value).await
    }

    fn idempotency_key(&self) -> Option<IdempotencyKey> {
        Some(self.request.idempotency_key())
    }
}

impl EffectName for HandWrittenLedgerWrite {
    type Effect = Self;
}

impl BoundEffect for HandWrittenLedgerWrite {
    type BindingEvidence = SystemPortEvidence;

    fn binding_use(&self) -> &EffectBindingUse<Self> {
        &self.binding
    }

    fn required_slots() -> EffectPortSlotSet {
        EffectPortSlotSet::single(LEDGER_PORT)
    }
}

fn counting_ledger(calls: &Arc<AtomicUsize>) -> Arc<CountingLedger> {
    Arc::new(CountingLedger {
        calls: calls.clone(),
    })
}

fn declaration_for<E, S>(system: &S) -> EffectDeclaration
where
    E: Effect,
    S: AnswersEffect<E>,
{
    system.declaration().expect("the system answers the effect")
}

fn ledger_context(
    journal: Arc<MemoryJournal<ChainEvent>>,
    stage_id: StageId,
    effect_ports: EffectPortRegistry,
    declarations: Vec<EffectDeclaration>,
    effect_history: Option<Arc<EffectHistory>>,
) -> EffectInvocationContext {
    let mode = if effect_history.is_some() {
        EffectRuntimeMode::ReplayStrict
    } else {
        EffectRuntimeMode::Live
    };
    let mut ctx = invocation_context_with_mode(
        journal,
        parent_envelope(WriterId::from(stage_id)),
        effect_history,
        mode,
        effect_ports,
    );
    stage_mut(&mut ctx).effect_declarations = declarations;
    stage_mut(&mut ctx).output_contract = output_contract_for::<LedgerWritten>();
    ctx
}

fn committed_facts(journal: &MemoryJournal<ChainEvent>) -> Vec<Value> {
    journal
        .events()
        .into_iter()
        .map(|envelope| envelope.authored())
        .filter(|event| event.event_type() == LedgerWritten::EVENT_TYPE)
        .map(|event| event.payload())
        .collect()
}

#[tokio::test]
async fn a_request_records_what_an_equivalent_hand_written_effect_records() {
    let calls = Arc::new(AtomicUsize::new(0));
    let request_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let request_stage = StageId::new();
    let system: Port<dyn LedgerPort> = Port::to(counting_ledger(&calls));
    let declaration = declaration_for::<Call<LedgerWrite>, _>(&system);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .expect("the system's registration collects")
        .into_run_registry();
    let mut fx = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ledger_context(
        request_journal.clone(),
        request_stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    ));
    let called = fx
        .call(LedgerWrite { value: 4 })
        .await
        .expect("the request succeeds");

    let hand_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let hand_stage = StageId::new();
    let hand_ledger: Arc<dyn LedgerPort> = counting_ledger(&calls);
    let binding = EffectRegistrationBuilder::<HandWrittenLedgerWrite>::new(
        LogicalEffectBindingName::new("simulated-ledger").unwrap(),
        SystemPortEvidence,
    )
    .bind_eager(LEDGER_PORT, hand_ledger)
    .unwrap()
    .finish()
    .unwrap();
    let hand_declaration = EffectDeclaration::named(&binding);
    let hand_registry = EffectPortRegistry::collect_from_declarations([&hand_declaration])
        .unwrap()
        .into_run_registry();
    let mut hand =
        Effects::<LedgerWritten, Allowed<(HandWrittenLedgerWrite, ())>>::new(ledger_context(
            hand_journal.clone(),
            hand_stage,
            hand_registry,
            vec![hand_declaration.runtime_projection()],
            None,
        ));
    let performed = hand
        .perform(HandWrittenLedgerWrite {
            request: LedgerWrite { value: 4 },
            binding: binding.invocation(),
        })
        .await
        .expect("the hand-written effect succeeds");

    assert_eq!(called, performed);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let requested = &effect_records(&request_journal)[0].descriptor;
    let hand_written = &effect_records(&hand_journal)[0].descriptor;
    assert_eq!(requested.effect_type, hand_written.effect_type);
    assert_eq!(requested.schema_version, hand_written.schema_version);
    assert_eq!(
        requested.canonical_input_hash,
        hand_written.canonical_input_hash
    );
    assert_eq!(requested.binding, hand_written.binding);
    assert_eq!(
        committed_facts(&request_journal),
        committed_facts(&hand_journal)
    );
}

#[test]
fn call_guarantee_follows_request_marker() {
    assert_eq!(
        <Call<LedgerWrite> as Effect>::GUARANTEE,
        EffectGuarantee::ExactlyOnceKeyed
    );
    assert_eq!(
        <Call<LedgerCheck> as Effect>::GUARANTEE,
        EffectGuarantee::ExactlyOnceIdempotent
    );
    assert_eq!(
        <Call<LedgerCharge> as Effect>::GUARANTEE,
        EffectGuarantee::AtLeastOnce
    );
}

#[test]
fn only_keyed_marker_returns_key() {
    assert_eq!(
        <ExactlyOnceKeyed as KeyRule<LedgerWrite>>::key(&LedgerWrite { value: 4 }),
        Some(IdempotencyKey("ledger:4".to_string()))
    );
    assert_eq!(
        <ExactlyOnceIdempotent as KeyRule<LedgerCheck>>::key(&LedgerCheck { value: 4 }),
        None
    );
    assert_eq!(
        <AtLeastOnce as KeyRule<LedgerCharge>>::key(&LedgerCharge { value: 4 }),
        None
    );
}

#[tokio::test]
async fn one_deferred_system_resolves_its_port_once_per_run_for_every_effect_it_answers() {
    let resolutions = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let system: Port<dyn LedgerPort> = Port::deferred({
        let resolutions = resolutions.clone();
        let calls = calls.clone();
        move || {
            resolutions.fetch_add(1, Ordering::SeqCst);
            Ok(CountingLedger {
                calls: calls.clone(),
            })
        }
    });
    let write = declaration_for::<Call<LedgerWrite>, _>(&system);
    let check = declaration_for::<Call<LedgerCheck>, _>(&system);
    let another_stage_write = declaration_for::<Call<LedgerWrite>, _>(&system);
    let registry =
        EffectPortRegistry::collect_from_declarations([&write, &check, &another_stage_write])
            .expect("stages that hold one system use its one registration");

    let first_stage = vec![write.runtime_projection(), check.runtime_projection()];
    let second_stage = vec![another_stage_write.runtime_projection()];
    for expected_resolutions in [1, 2] {
        let run = registry.clone().into_run_registry();
        for (declarations, check_instead) in [
            (&first_stage, false),
            (&first_stage, true),
            (&second_stage, false),
        ] {
            let stage = StageId::new();
            let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
            let mut fx = Effects::<LedgerWritten, Allowed<(LedgerWrite, (LedgerCheck, ()))>>::new(
                ledger_context(journal, stage, run.clone(), declarations.clone(), None),
            );
            if check_instead {
                fx.call(LedgerCheck { value: 2 })
                    .await
                    .expect("the check succeeds");
            } else {
                fx.call(LedgerWrite { value: 1 })
                    .await
                    .expect("the write succeeds");
            }
        }
        assert_eq!(resolutions.load(Ordering::SeqCst), expected_resolutions);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 6);
}

#[test]
fn distinct_systems_same_effect_accepted() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counting: Port<dyn LedgerPort> = Port::to(counting_ledger(&calls));
    let refusing: Port<dyn LedgerPort> = Port::to(RefusingLedger);
    EffectPortRegistry::collect_from_declarations([
        &declaration_for::<Call<LedgerWrite>, _>(&counting),
        &declaration_for::<Call<LedgerWrite>, _>(&refusing),
    ])
    .expect("each system answers the stage that binds it");
}

#[test]
fn port_type_inferred_from_system() {
    let calls = Arc::new(AtomicUsize::new(0));
    let by_value = Port::to(CountingLedger {
        calls: calls.clone(),
    });
    let by_arc = Port::to(counting_ledger(&calls));
    let deferred = Port::deferred(|| Ok(RefusingLedger));
    let ports: [&Port<dyn LedgerPort>; 3] = [&by_value, &by_arc, &deferred];
    let declarations = ports.map(declaration_for::<Call<LedgerWrite>, _>);
    EffectPortRegistry::collect_from_declarations(declarations.iter())
        .expect("each inferred port declares the ledger write");
}

struct KeyedLedger {
    keys: Arc<Mutex<Vec<IdempotencyKey>>>,
}

#[derive(Clone, Debug, serde::Serialize)]
struct KeyedWrite {
    value: u64,
}

impl Keyed for KeyedWrite {
    fn idempotency_key(&self) -> IdempotencyKey {
        IdempotencyKey(format!("keyed:{}", self.value))
    }
}

#[derive(Clone, Debug, serde::Serialize)]
struct UnkeyedWrite {
    value: u64,
}

#[crate::effects::port]
impl KeyedLedger {
    #[effect(type = "test.keyed_write", exactly_once)]
    fn keyed(
        &self,
        request: &KeyedWrite,
        key: &IdempotencyKey,
    ) -> Result<LedgerWritten, EffectError> {
        self.keys.lock().expect("key log").push(key.clone());
        Ok(LedgerWritten {
            value: request.value,
        })
    }

    #[effect(type = "test.unkeyed_write", exactly_once)]
    fn unkeyed(&self, request: &UnkeyedWrite) -> Result<LedgerWritten, EffectError> {
        Ok(LedgerWritten {
            value: request.value,
        })
    }
}

fn provenance_of(journal: &MemoryJournal<ChainEvent>, effect_type: &str) -> Vec<EffectProvenance> {
    journal
        .events()
        .into_iter()
        .filter_map(|envelope| envelope.authored().effect_provenance.clone())
        .filter(|provenance| provenance.descriptor.effect_type.as_str() == effect_type)
        .collect()
}

#[tokio::test]
async fn a_keyed_method_receives_the_key_every_row_of_its_call_journals() {
    let keys = Arc::new(Mutex::new(Vec::new()));
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let system = Port::to(KeyedLedger { keys: keys.clone() });
    let keyed = declaration_for::<<KeyedWrite as EffectName>::Effect, _>(&system);
    let unkeyed = declaration_for::<<UnkeyedWrite as EffectName>::Effect, _>(&system);
    let declarations = vec![keyed.runtime_projection(), unkeyed.runtime_projection()];
    let registry = EffectPortRegistry::collect_from_declarations([&keyed, &unkeyed])
        .expect("the system's registration collects")
        .into_run_registry();
    let mut fx =
        Effects::<LedgerWritten, Allowed<(KeyedWrite, (UnkeyedWrite, ()))>>::new(ledger_context(
            journal.clone(),
            stage,
            registry.clone(),
            declarations.clone(),
            None,
        ));
    fx.call(KeyedWrite { value: 4 })
        .await
        .expect("the keyed write succeeds");
    let unkeyed_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut unkeyed_fx =
        Effects::<LedgerWritten, Allowed<(KeyedWrite, (UnkeyedWrite, ()))>>::new(ledger_context(
            unkeyed_journal.clone(),
            stage,
            registry,
            declarations.clone(),
            None,
        ));
    unkeyed_fx
        .call(UnkeyedWrite { value: 5 })
        .await
        .expect("the unkeyed write succeeds");

    let key = IdempotencyKey("keyed:4".to_string());
    assert_eq!(*keys.lock().expect("key log"), vec![key.clone()]);
    let keyed_rows = provenance_of(&journal, "test.keyed_write");
    assert!(!keyed_rows.is_empty());
    assert!(keyed_rows
        .iter()
        .all(|provenance| provenance.idempotency_key.as_ref() == Some(&key)));
    let unkeyed_rows = provenance_of(&unkeyed_journal, "test.unkeyed_write");
    assert!(!unkeyed_rows.is_empty());
    for provenance in &unkeyed_rows {
        assert_eq!(provenance.idempotency_key, None);
        let serialized = serde_json::to_value(provenance).expect("provenance serializes");
        assert!(serialized.get("idempotency_key").is_none());
    }

    let history = archive_current_cursor(&journal, &keyed_rows[0].cursor).await;
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut replay =
        Effects::<LedgerWritten, Allowed<(KeyedWrite, (UnkeyedWrite, ()))>>::new(ledger_context(
            replay_journal.clone(),
            stage,
            EffectPortRegistry::new(),
            declarations,
            Some(history),
        ));
    replay
        .call(KeyedWrite { value: 4 })
        .await
        .expect("the recorded keyed write replays");
    assert_eq!(keys.lock().expect("key log").len(), 1);
    let replayed = provenance_of(&replay_journal, "test.keyed_write");
    assert!(!replayed.is_empty());
    assert!(
        replayed
            .iter()
            .all(|provenance| provenance.idempotency_key.as_ref() == Some(&key)),
        "{replayed:#?}"
    );
}

#[derive(Clone, Debug, serde::Serialize)]
struct ScoreLike;

#[async_trait]
impl CallRequest for ScoreLike {
    const EFFECT_TYPE: &'static str = "aml.score_transaction";
    const METHOD: &'static str = "write";
    type Guarantee = ExactlyOnceKeyed;
    type Port = dyn LedgerPort;
    type Outcome = LedgerWritten;
    type Records = DomainFacts;

    async fn call(
        &self,
        _: &dyn LedgerPort,
        _: &mut EffectContext,
    ) -> Result<LedgerWritten, EffectError> {
        Ok(LedgerWritten { value: 0 })
    }
}

impl Keyed for ScoreLike {
    fn idempotency_key(&self) -> IdempotencyKey {
        IdempotencyKey("aml-score:0".to_string())
    }
}

impl KeyRule<ScoreLike> for ExactlyOnceKeyed {
    fn key(request: &ScoreLike) -> Option<IdempotencyKey> {
        Some(request.idempotency_key())
    }
}

#[tokio::test]
async fn unavailable_is_a_retryable_dependency_failure_live_and_recorded() {
    let live = EffectError::unavailable("risk_engine", "unavailable", "the risk engine is down");
    assert!(matches!(
        live,
        EffectError::DependencyFailed {
            retry: RetryDisposition::Retryable,
            ..
        }
    ));
    assert_eq!(
        live.failure_cause(),
        Some(EffectFailureCause {
            source: EffectFailureSource::new("risk_engine"),
            code: EffectFailureCode::new("unavailable"),
        })
    );
    assert_eq!(live.semantic_reason(), "the risk engine is down");

    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let system: Port<dyn LedgerPort> = Port::to(RefusingLedger);
    let declaration = declaration_for::<Call<LedgerWrite>, _>(&system);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let mut fx = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ledger_context(
        journal.clone(),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    ));
    let refused = fx
        .call(LedgerWrite { value: 3 })
        .await
        .expect_err("the outage refuses");
    assert_eq!(
        refused.failure_cause(),
        Some(EffectFailureCause {
            source: EffectFailureSource::new("ledger"),
            code: EffectFailureCode::new("refused"),
        })
    );

    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("index the live history"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut replay = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ledger_context(
        replay_journal,
        stage,
        EffectPortRegistry::new(),
        vec![declaration.runtime_projection()],
        Some(history),
    ));
    let recorded = replay
        .call(LedgerWrite { value: 3 })
        .await
        .expect_err("the recorded refusal replays");
    assert!(matches!(
        recorded,
        EffectError::RecordedFailure {
            retry: RetryDisposition::Retryable,
            ..
        }
    ));
    assert_eq!(recorded.failure_cause(), refused.failure_cause());
    assert_eq!(recorded.semantic_reason(), refused.semantic_reason());
}

#[derive(Clone, Debug, serde::Serialize)]
struct SinkWrite {
    value: u64,
}

struct CountWrites(Arc<AtomicUsize>);

#[crate::effects::port]
impl CountWrites {
    #[effect(type = "test.sink_write", at_least_once, records = reply)]
    fn write(&self, _: &SinkWrite) -> Result<(), EffectError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn grouped_input_settles_after_append() {
    for fail in [true, false] {
        let stage = StageId::new();
        let owner = JournalOwner::stage(stage);
        let journal = Arc::new(if fail {
            MemoryJournal::failing_group(owner, super::super::history::SINK_OUTCOME_PREFIX)
        } else {
            MemoryJournal::new(owner)
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let port = Port::to(CountWrites(calls.clone()));
        let declaration = declaration_for::<Call<SinkWrite>, _>(&port);
        let registry = EffectPortRegistry::collect_from_declarations([&declaration])
            .unwrap()
            .into_run_registry();
        let mut ctx = ledger_context(
            journal.clone(),
            stage,
            registry,
            vec![declaration.runtime_projection()],
            None,
        );
        let log = Arc::new(EffectObserverLog::default());
        attach_effect_observer(&mut ctx, SinkWrite::EFFECT_TYPE, log.clone());
        let role = perform(|row: &LedgerWritten| SinkWrite { value: row.value }).through(port);
        let mut group = Box::new(super::super::runtime::SinkGroup::new(
            Arc::new(role),
            test_allow_all_effect_boundary(),
        ));
        admit_ledger_rows(group.as_mut(), &ctx, stage, 2).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let result = group.finish().await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(result.is_err(), fail);
        let durable = effect_records(&journal).len();
        assert_eq!(durable, if fail { 0 } else { 2 });
        assert_eq!(log.outcomes.lock().unwrap().len(), durable);
    }
}

async fn admit_ledger_rows(
    group: &mut dyn OpenSinkBatch,
    ctx: &EffectInvocationContext,
    stage: StageId,
    rows: u64,
) {
    for n in 1..=rows {
        let parent = crate::testing::causal_fixture::committed_input(
            JournalWriterId::new(),
            ChainEventFactory::data_event(
                WriterId::from(stage),
                LedgerWritten::EVENT_TYPE,
                std::num::NonZeroU32::MIN,
                json!({"value":n}),
            ),
        );
        group
            .admit(EffectInvocationContext {
                stage: ctx.stage.clone(),
                input_seq: StageInputPosition(n),
                parent: parent.into(),
                backpressure_writer: ctx.backpressure_writer.clone(),
                emit_enabled: false,
                effect_boundary: None,
            })
            .await
            .unwrap();
    }
}

#[derive(Clone, Debug, serde::Serialize)]
struct RefusedWrite {
    value: u64,
}

struct RefuseAfterFirst(Arc<AtomicUsize>);

#[crate::effects::port]
impl RefuseAfterFirst {
    #[effect(type = "test.refused_write", at_least_once, records = reply)]
    fn write(&self, _: &RefusedWrite) -> Result<(), EffectError> {
        match self.0.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(()),
            _ => Err(EffectError::unavailable("ledger", "refused", LedgerRefused)),
        }
    }
}

#[tokio::test]
async fn two_request_group_refusal_keeps_success() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let port = Port::to(RefuseAfterFirst(calls.clone()));
    let declaration = declaration_for::<Call<RefusedWrite>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let ctx = ledger_context(
        journal.clone(),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    let role = perform(|row: &LedgerWritten| RefusedWrite { value: row.value }).through(port);
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role),
        test_allow_all_effect_boundary(),
    ));
    admit_ledger_rows(group.as_mut(), &ctx, stage, 2).await;
    let results = group.finish().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(results[0].is_ok() && results[1].is_err(), "{results:?}");
    let outcomes: Vec<_> = effect_records(&journal)
        .into_iter()
        .map(|record| record.outcome)
        .collect();
    assert!(
        matches!(
            outcomes.as_slice(),
            [
                EffectOutcomePayload::Succeeded { .. },
                EffectOutcomePayload::Failed { .. }
            ]
        ),
        "{outcomes:?}"
    );
}

#[derive(Clone, Debug, serde::Serialize)]
struct FailedWrite {
    value: u64,
}

#[derive(Clone, Debug, serde::Serialize)]
struct RegisterAppend(u64);

struct ChangedRegister;

#[crate::effects::port]
impl ChangedRegister {
    #[effect(type = "test.register_append", exactly_once, records = reply)]
    fn append(&self, _: &RegisterAppend) -> Result<(), EffectError> {
        Err(EffectError::DestinationChanged {
            message: "register prefix changed".into(),
        })
    }
}

#[tokio::test]
async fn destination_refusal_records_no_outcome() {
    for boundary in [
        test_allow_all_effect_boundary(),
        recording_entry_point_boundary().0,
    ] {
        let stage = StageId::new();
        let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
        let port = Port::to(ChangedRegister);
        let declaration = declaration_for::<Call<RegisterAppend>, _>(&port);
        let registry = EffectPortRegistry::collect_from_declarations([&declaration])
            .unwrap()
            .into_run_registry();
        let ctx = ledger_context(
            journal.clone(),
            stage,
            registry,
            vec![declaration.runtime_projection()],
            None,
        );
        let role = perform(|row: &LedgerWritten| RegisterAppend(row.value)).through(port);
        let mut group = Box::new(super::super::runtime::SinkGroup::new(
            Arc::new(role),
            boundary,
        ));
        admit_ledger_rows(group.as_mut(), &ctx, stage, 2).await;
        let (index, error) = group.finish().await.unwrap_err();
        assert_eq!(index, 0);
        assert_eq!(
            error.as_fatal().unwrap().reason,
            obzenflow_core::event::StageFatalReason::DestinationChanged
        );
        assert!(journal.events().is_empty());
    }
}

struct FailEveryWrite(Arc<AtomicUsize>);

#[crate::effects::port]
impl FailEveryWrite {
    #[effect(type = "test.failed_write", exactly_once, records = reply)]
    fn write(&self, _: &FailedWrite) -> Result<(), EffectError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(EffectError::unavailable("ledger", "refused", LedgerRefused))
    }
}

#[tokio::test]
async fn grouped_late_refusal_records_failure() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let port = Port::to(FailEveryWrite(calls.clone()));
    let declaration = declaration_for::<Call<FailedWrite>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let ctx = ledger_context(
        journal.clone(),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    let role = perform(|row: &LedgerWritten| FailedWrite { value: row.value }).through(port);
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role),
        Arc::new(ExecuteThenRefuseBoundary),
    ));
    admit_ledger_rows(group.as_mut(), &ctx, stage, 1).await;
    let results = group.finish().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(results[0].is_err(), "{results:?}");
    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].observation,
        EffectObservation::returned_failure()
    );
    assert_eq!(journal.events()[0].event_type(), "effect.execution_failed");
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct RowsFrom(u64);

#[crate::effects::port]
#[async_trait]
trait RowFeed: Send + Sync {
    #[query(type = "test.rows.read")]
    async fn read(
        &self,
        from: &RowsFrom,
        ctx: &crate::queries::QueryContext,
    ) -> Result<crate::queries::FiniteRead<u64, RowsFrom>, crate::queries::QueryError>;
}

struct RowList;

#[async_trait]
impl RowFeed for RowList {
    async fn read(
        &self,
        from: &RowsFrom,
        _: &crate::queries::QueryContext,
    ) -> Result<crate::queries::FiniteRead<u64, RowsFrom>, crate::queries::QueryError> {
        Ok(crate::queries::FiniteRead::Batch {
            records: vec![from.0],
            next: RowsFrom(from.0 + 1),
        })
    }
}

struct UnreachableRows;

#[async_trait]
impl RowFeed for UnreachableRows {
    async fn read(
        &self,
        _: &RowsFrom,
        _: &crate::queries::QueryContext,
    ) -> Result<crate::queries::FiniteRead<u64, RowsFrom>, crate::queries::QueryError> {
        Err(crate::queries::QueryError::recoverable(
            obzenflow_core::event::payloads::execution_payload::SourcePollErrorKind::Transport,
            obzenflow_core::event::SourceDiagnosticReason::InputUnavailable,
        ))
    }
}

fn with_stage_type(
    mut ctx: EffectInvocationContext,
    stage_type: StageType,
) -> EffectInvocationContext {
    let stage_id = ctx.stage.stage_id;
    stage_mut(&mut ctx).flow_context = Some(
        crate::stages::common::supervision::flow_context_factory::make_flow_context(
            "rows_flow",
            "rows_flow_id",
            "rows_stage",
            stage_id,
            stage_type,
        ),
    );
    stage_mut(&mut ctx).instrumentation = Some(Arc::new(
        crate::metrics::instrumentation::StageInstrumentation::new(),
    ));
    ctx
}

fn scheduled_retry_units(
    journal: &MemoryJournal<ChainEvent>,
) -> Vec<(obzenflow_core::metrics::ControlSurface, u64)> {
    journal
        .events()
        .into_iter()
        .map(|record| record.authored())
        .filter(|event| event.event_type() == "runtime.retry.scheduled")
        .flat_map(|event| {
            event
                .runtime
                .clone()
                .map(|runtime| runtime.accounting.control_by_unit)
                .unwrap_or_default()
        })
        .map(|entry| (entry.surface, entry.retry.scheduled_total))
        .collect()
}

fn retry_record_units(
    journal: &MemoryJournal<ChainEvent>,
) -> Vec<Option<obzenflow_core::metrics::ControlSurface>> {
    journal
        .events()
        .into_iter()
        .map(|record| record.authored())
        .filter(|event| event.event_type() == "runtime.retry.scheduled")
        .map(|event| event.recovery_unit.clone())
        .collect()
}

#[tokio::test]
async fn refused_attempt_retry_record_carries_unit() {
    let calls = Arc::new(AtomicUsize::new(0));
    let system: Port<dyn LedgerPort> = Port::to(counting_ledger(&calls));
    let declaration = declaration_for::<Call<LedgerWrite>, _>(&system);
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let mut ctx = ledger_context(
        journal.clone(),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    ctx.effect_boundary = Some(Arc::new(ScheduleThenExecute));
    let mut fx = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ctx);

    fx.call(LedgerWrite { value: 4 })
        .await
        .expect("the attempt after the refusal answers");

    assert_eq!(
        retry_record_units(&journal),
        [Some(obzenflow_core::metrics::ControlSurface::of_call(
            StageType::Transform,
            &declaration.effect_type().into()
        ))]
    );
}

#[tokio::test]
async fn query_retry_committed_returns_source_poll() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let port = Port::to(UnreachableRows);
    let declaration = declaration_for::<crate::queries::QueryCall<RowsFrom>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration]).unwrap();
    let ctx = with_stage_type(
        ledger_context(
            journal.clone(),
            stage,
            registry.into_run_registry(),
            vec![declaration.runtime_projection()],
            None,
        ),
        StageType::FiniteSource,
    );
    EffectsCore::new(ctx)
        .query(RowsFrom(0), None)
        .await
        .expect_err("the unreachable feed fails the read");
    assert_eq!(
        scheduled_retry_units(&journal),
        [(obzenflow_core::metrics::ControlSurface::SourcePoll, 1)]
    );
    assert_eq!(
        retry_record_units(&journal),
        [Some(obzenflow_core::metrics::ControlSurface::SourcePoll)]
    );
}

struct RowsAfterOneFailure {
    reads: AtomicUsize,
}

#[async_trait]
impl RowFeed for RowsAfterOneFailure {
    async fn read(
        &self,
        from: &RowsFrom,
        ctx: &crate::queries::QueryContext,
    ) -> Result<crate::queries::FiniteRead<u64, RowsFrom>, crate::queries::QueryError> {
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            return UnreachableRows.read(from, ctx).await;
        }
        RowList.read(from, ctx).await
    }
}

#[tokio::test]
async fn query_retry_reproduced_returns_source_poll() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let port = Port::to(RowsAfterOneFailure {
        reads: AtomicUsize::new(0),
    });
    let declaration = declaration_for::<crate::queries::QueryCall<RowsFrom>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration]).unwrap();
    let source = |journal: Arc<MemoryJournal<ChainEvent>>, history: Option<Arc<EffectHistory>>| {
        with_stage_type(
            ledger_context(
                journal,
                stage,
                registry.clone().into_run_registry(),
                vec![declaration.runtime_projection()],
                history,
            ),
            StageType::FiniteSource,
        )
    };
    let live = source(journal.clone(), None);
    EffectsCore::new(live.clone())
        .query(RowsFrom(0), None)
        .await
        .expect_err("the first read fails");
    EffectsCore::new(live)
        .query(RowsFrom(0), None)
        .await
        .expect("the second read answers");
    let cursor = effect_records(&journal)[0].cursor.clone();
    let erased: Arc<dyn Journal<ChainEvent>> = journal.clone();
    let recorded = super::super::history::current_cursor_history(&erased, &cursor)
        .await
        .unwrap();
    let history = Arc::new(
        EffectHistory::from_cursor_history_for_test(
            cursor.recorded_flow_id.clone(),
            cursor,
            recorded,
        )
        .expect("index the recorded reads"),
    );
    let replay = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    EffectsCore::new(source(replay.clone(), Some(history)))
        .query(RowsFrom(0), None)
        .await
        .expect("the replay reproduces the answer");
    assert_eq!(
        scheduled_retry_units(&replay),
        [(obzenflow_core::metrics::ControlSurface::SourcePoll, 1)]
    );
}

struct ScheduleThenExecute;

#[async_trait]
impl EffectBoundary for ScheduleThenExecute {
    fn supports_sink_groups(&self) -> bool {
        true
    }

    async fn around_repeatable_effect(
        &self,
        identity: &EffectIdentity,
        event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        operation
            .progress()
            .commit(vec![ChainEventFactory::retry_scheduled(
                event.writer_id,
                identity.first.cursor.clone(),
                2,
                1,
                obzenflow_core::event::provenance::causality_context::CausalInput::of(event),
            )])
            .await
            .expect("the retry row commits");
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _: &EffectIdentity,
        _: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }

    async fn around_affine_effect(
        &self,
        identity: &EffectIdentity,
        event: &ChainEvent,
        operation: AffineEffectOperation,
    ) -> AffineEffectBoundaryReport {
        let progress = operation.progress();
        let execution = operation.execute().await;
        progress
            .commit(vec![ChainEventFactory::retry_scheduled(
                event.writer_id,
                identity.first.cursor.clone(),
                2,
                1,
                obzenflow_core::event::provenance::causality_context::CausalInput::of(event),
            )])
            .await
            .expect("the retry row commits");
        execution.into_report(Vec::new())
    }
}

#[tokio::test]
async fn sink_retry_committed_returns_sink_delivery() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let port = Port::to(RefuseAfterFirst(Arc::new(AtomicUsize::new(0))));
    let declaration = declaration_for::<Call<RefusedWrite>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let ctx = with_stage_type(
        ledger_context(
            journal.clone(),
            stage,
            registry,
            vec![declaration.runtime_projection()],
            None,
        ),
        StageType::Sink,
    );
    let role = perform(|row: &LedgerWritten| RefusedWrite { value: row.value }).through(port);
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role),
        Arc::new(ScheduleThenExecute),
    ));
    admit_ledger_rows(group.as_mut(), &ctx, stage, 1).await;
    let results = group.finish().await.unwrap();
    assert!(results[0].is_ok(), "{results:?}");
    let delivery = obzenflow_core::metrics::ControlSurface::of_call(
        obzenflow_core::event::context::StageType::Sink,
        &"test.refused_write".into(),
    );
    assert_eq!(scheduled_retry_units(&journal), [(delivery.clone(), 1)]);
    assert_eq!(retry_record_units(&journal), [Some(delivery)]);
}

#[tokio::test]
async fn query_changed_request_refused() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let port = Port::to(RowList);
    let declaration = declaration_for::<crate::queries::QueryCall<RowsFrom>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration]).unwrap();
    let mut live = EffectsCore::new(ledger_context(
        journal.clone(),
        stage,
        registry.clone().into_run_registry(),
        vec![declaration.runtime_projection()],
        None,
    ));
    live.query(RowsFrom(0), None)
        .await
        .expect("the live read answers");
    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history indexes the read"),
    );
    let mut replay = EffectsCore::new(ledger_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new()))),
        stage,
        registry.into_run_registry(),
        vec![declaration.runtime_projection()],
        Some(history),
    ));
    let error = replay
        .query(RowsFrom(7), None)
        .await
        .expect_err("a changed request is refused");
    assert!(
        matches!(error, EffectError::DescriptorMismatch { .. }),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "effect effect_stage#1/0: the request differs from the recording; stage logic version matches"
    );
}

#[test]
fn nested_request_hash_matches_recording() {
    let request = serde_json::json!({"z": 3, "a": [{"z": 2, "a": 1}, 0]});
    assert_eq!(
        super::super::identity::hash_json_value(request).unwrap(),
        "13674e8b3703710250cfe837b12a4919c0d457d364e07a0c25e7497d8741dfa7"
    );
}

#[derive(Clone, Debug, serde::Serialize)]
struct UnwritableAppend(u64);

struct UnwritableRegister;

#[crate::effects::port]
impl UnwritableRegister {
    #[effect(type = "test.unwritable_append", exactly_once, records = reply)]
    fn append(&self, _: &UnwritableAppend) -> Result<(), EffectError> {
        Err(EffectError::DestinationUnwritable {
            message: "another run writes the register".into(),
        })
    }
}

#[tokio::test]
async fn unwritable_destination_records_no_outcome() {
    for boundary in [
        test_allow_all_effect_boundary(),
        recording_entry_point_boundary().0,
    ] {
        let stage = StageId::new();
        let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
        let port = Port::to(UnwritableRegister);
        let declaration = declaration_for::<Call<UnwritableAppend>, _>(&port);
        let registry = EffectPortRegistry::collect_from_declarations([&declaration])
            .unwrap()
            .into_run_registry();
        let ctx = ledger_context(
            journal.clone(),
            stage,
            registry,
            vec![declaration.runtime_projection()],
            None,
        );
        let role = perform(|row: &LedgerWritten| UnwritableAppend(row.value)).through(port);
        let mut group = Box::new(super::super::runtime::SinkGroup::new(
            Arc::new(role),
            boundary,
        ));
        admit_ledger_rows(group.as_mut(), &ctx, stage, 2).await;
        let (index, error) = group.finish().await.unwrap_err();
        assert_eq!(index, 0);
        assert_eq!(
            error.as_fatal().unwrap().reason,
            obzenflow_core::event::StageFatalReason::DestinationUnwritable
        );
        assert!(journal.events().is_empty());
    }
}

#[derive(Clone, Debug, serde::Serialize)]
struct RebuildRow {
    value: u64,
}

struct RebuildRegister {
    calls: Arc<AtomicUsize>,
    offset: u64,
    fails: bool,
}

#[crate::effects::port]
impl RebuildRegister {
    #[effect(type = "test.rebuild_append", exactly_once, records = reply)]
    fn append(&self, row: &RebuildRow) -> Result<u64, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fails {
            return Err(EffectError::Execution("the register write failed".into()));
        }
        Ok(row.value + self.offset)
    }
}

fn rebuild_register(calls: &Arc<AtomicUsize>, offset: u64, fails: bool) -> Port<RebuildRegister> {
    Port::to(RebuildRegister {
        calls: calls.clone(),
        offset,
        fails,
    })
}

async fn recorded_register(stage: StageId, rows: u64) -> Arc<EffectHistory> {
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let port = rebuild_register(&calls, 0, false);
    let declaration = declaration_for::<Call<RebuildRow>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let ctx = ledger_context(
        journal.clone(),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    let role = perform(|row: &LedgerWritten| RebuildRow { value: row.value }).through(port);
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role),
        test_allow_all_effect_boundary(),
    ));
    admit_ledger_rows(group.as_mut(), &ctx, stage, rows).await;
    assert!(group.finish().await.unwrap().iter().all(Result::is_ok));
    let records = effect_records(&journal);
    Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("index the live history"),
    )
}

struct Rebuilt {
    journal: Arc<MemoryJournal<ChainEvent>>,
    calls: Arc<AtomicUsize>,
    outcome: Result<Vec<Result<(), HandlerError>>, (usize, HandlerError)>,
}

#[derive(Clone)]
enum Dispatch {
    PerInput,
    Group(Arc<dyn EffectBoundary>),
}

fn grouped() -> Dispatch {
    Dispatch::Group(test_allow_all_effect_boundary())
}

fn dispatch_paths() -> [Dispatch; 3] {
    [
        Dispatch::PerInput,
        grouped(),
        Dispatch::Group(recording_entry_point_boundary().0),
    ]
}

fn ledger_row(stage: StageId, n: u64) -> JournalRecord<ChainPayload> {
    crate::testing::causal_fixture::committed_input(
        JournalWriterId::new(),
        ChainEventFactory::data_event(
            WriterId::from(stage),
            LedgerWritten::EVENT_TYPE,
            std::num::NonZeroU32::MIN,
            json!({"value":n}),
        ),
    )
}

async fn rebuild_per_input(
    role: impl SinkRole<LedgerWritten> + Clone + std::fmt::Debug,
    ctx: &EffectInvocationContext,
    stage: StageId,
    rows: u64,
) -> Result<Vec<Result<(), HandlerError>>, (usize, HandlerError)> {
    use crate::stages::common::handlers::{
        EffectfulTransformHandlerAdapter, UnifiedTransformHandler,
    };
    let adapter = EffectfulTransformHandlerAdapter::new(
        crate::effects::SinkHandler::<_, LedgerWritten>::new(role),
        test_allow_all_effect_boundary(),
    );
    let mut results = Vec::new();
    for n in 1..=rows {
        let parent = ledger_row(stage, n);
        let result = UnifiedTransformHandler::process(
            &adapter,
            parent.authored(),
            Some(EffectInvocationContext {
                stage: ctx.stage.clone(),
                input_seq: StageInputPosition(n),
                parent: parent.into(),
                backpressure_writer: ctx.backpressure_writer.clone(),
                emit_enabled: false,
                effect_boundary: None,
            }),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await;
        match result {
            Err(error) if error.is_fatal() => return Err((n as usize - 1, error)),
            result => results.push(result.map(drop)),
        }
    }
    Ok(results)
}

#[derive(Clone, Copy)]
enum SinkSelection {
    Named,
    Unnamed,
}

async fn rebuild_rows(
    stage: StageId,
    history: Arc<EffectHistory>,
    selection: SinkSelection,
    register: (u64, bool),
    rows: u64,
    request: fn(&LedgerWritten) -> RebuildRow,
    dispatch: Dispatch,
) -> Rebuilt {
    let calls = Arc::new(AtomicUsize::new(0));
    let port = rebuild_register(&calls, register.0, register.1);
    let sink = RebuildSink {
        declaration: declaration_for::<Call<RebuildRow>, _>(&port),
        role: perform(request).through(port),
        calls,
    };
    rebuild_role(stage, history, selection, rows, sink, dispatch).await
}

async fn rebuild_writes(
    stage: StageId,
    history: Arc<EffectHistory>,
    selection: SinkSelection,
    rows: u64,
    request: fn(&LedgerWritten) -> SinkWrite,
    dispatch: Dispatch,
) -> Rebuilt {
    let calls = Arc::new(AtomicUsize::new(0));
    let port = Port::to(CountWrites(calls.clone()));
    let sink = RebuildSink {
        declaration: declaration_for::<Call<SinkWrite>, _>(&port),
        role: perform(request).through(port),
        calls,
    };
    rebuild_role(stage, history, selection, rows, sink, dispatch).await
}

struct RebuildSink<C> {
    declaration: EffectDeclaration,
    role: C,
    calls: Arc<AtomicUsize>,
}

async fn rebuild_role<C>(
    stage: StageId,
    history: Arc<EffectHistory>,
    selection: SinkSelection,
    rows: u64,
    sink: RebuildSink<C>,
    dispatch: Dispatch,
) -> Rebuilt
where
    C: SinkRole<LedgerWritten> + Clone + std::fmt::Debug + Send + Sync + 'static,
{
    let RebuildSink {
        declaration,
        role,
        calls,
    } = sink;
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let mut ctx = ledger_context(
        journal.clone(),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        Some(history),
    );
    let stage_id = ctx.stage.stage_id;
    let stages = match selection {
        SinkSelection::Named => vec![stage_id],
        SinkSelection::Unnamed => Vec::new(),
    };
    stage_mut(&mut ctx).flow_context = Some(
        crate::stages::common::supervision::flow_context_factory::make_flow_context(
            "ledger_flow",
            "ledger_flow_id",
            "ledger_sink",
            stage_id,
            obzenflow_core::event::context::StageType::Sink,
        ),
    );
    stage_mut(&mut ctx).runtime_execution = crate::execution::RuntimeExecution::new(
        crate::execution::RuntimeMode::Rebuild { stages },
        None,
    );
    let boundary = match dispatch {
        Dispatch::PerInput => {
            return Rebuilt {
                outcome: rebuild_per_input(role, &ctx, stage, rows).await,
                journal,
                calls,
            }
        }
        Dispatch::Group(boundary) => boundary,
    };
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role),
        boundary,
    ));
    let mut halted = None;
    for n in 1..=rows {
        if let Err(error) = group
            .admit(EffectInvocationContext {
                stage: ctx.stage.clone(),
                input_seq: StageInputPosition(n),
                parent: ledger_row(stage, n).into(),
                backpressure_writer: ctx.backpressure_writer.clone(),
                emit_enabled: false,
                effect_boundary: None,
            })
            .await
        {
            halted = Some((n as usize - 1, error));
            break;
        }
    }
    let outcome = match halted {
        Some(halted) => Err(halted),
        None => group.finish().await,
    };
    Rebuilt {
        journal,
        calls,
        outcome,
    }
}

fn changed_reply_fatal(rebuilt: &Rebuilt) -> crate::stages::common::handler_error::StageFatal {
    match &rebuilt.outcome {
        Ok(results) => results[0].as_ref().unwrap_err().as_fatal().unwrap().clone(),
        Err((_, error)) => error.as_fatal().unwrap().clone(),
    }
}

fn same_row(row: &LedgerWritten) -> RebuildRow {
    RebuildRow { value: row.value }
}

fn fatal_reason(rebuilt: &Rebuilt) -> Option<obzenflow_core::event::StageFatalReason> {
    match &rebuilt.outcome {
        Err((_, error)) => error.as_fatal().map(|fatal| fatal.reason),
        Ok(results) => results
            .iter()
            .find_map(|result| result.as_ref().err().and_then(HandlerError::as_fatal))
            .map(|fatal| fatal.reason),
    }
}

#[tokio::test]
async fn rebuild_unnamed_sink_reaches_no_port() {
    let stage = StageId::new();
    let history = recorded_register(stage, 3).await;
    let rebuilt = rebuild_rows(
        stage,
        history,
        SinkSelection::Unnamed,
        (0, false),
        3,
        same_row,
        grouped(),
    )
    .await;
    assert_eq!(rebuilt.calls.load(Ordering::SeqCst), 0);
    assert!(rebuilt.outcome.unwrap().iter().all(Result::is_ok));
}

fn replay_rejections(journal: &MemoryJournal<ChainEvent>) -> Vec<String> {
    effect_records(journal)
        .into_iter()
        .filter_map(|record| match record.outcome {
            EffectOutcomePayload::Failed {
                cause: Some(cause), ..
            } if cause.source.as_str() == "replay" => Some(cause.code.as_str().to_string()),
            _ => None,
        })
        .collect()
}

fn assert_fourth_input_holds(rebuilt: &Rebuilt) {
    let Err((index, error)) = &rebuilt.outcome else {
        panic!("the fourth input holds the sink: {:?}", rebuilt.outcome);
    };
    assert_eq!(*index, 3);
    assert!(error.is_held(), "{error:?}");
    assert_eq!(rebuilt.calls.load(Ordering::SeqCst), 0);
    assert!(replay_rejections(&rebuilt.journal).is_empty());
}

async fn recorded_writes(stage: StageId, settled: u64, in_doubt: u64) -> Arc<EffectHistory> {
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let port = Port::to(CountWrites(calls.clone()));
    let declaration = declaration_for::<Call<SinkWrite>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let ctx = ledger_context(
        journal.clone(),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    let role = perform(|row: &LedgerWritten| SinkWrite { value: row.value }).through(port);
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role.clone()),
        test_allow_all_effect_boundary(),
    ));
    admit_ledger_rows(group.as_mut(), &ctx, stage, settled).await;
    assert!(group.finish().await.unwrap().iter().all(Result::is_ok));
    if in_doubt > 0 {
        journal
            .fail_group_prefixes
            .lock()
            .unwrap()
            .push(super::super::history::SINK_OUTCOME_PREFIX.to_string());
        let mut doubt = Box::new(super::super::runtime::SinkGroup::new(
            Arc::new(role),
            test_allow_all_effect_boundary(),
        ));
        for n in settled + 1..=settled + in_doubt {
            doubt
                .admit(EffectInvocationContext {
                    stage: ctx.stage.clone(),
                    input_seq: StageInputPosition(n),
                    parent: ledger_row(stage, n).into(),
                    backpressure_writer: ctx.backpressure_writer.clone(),
                    emit_enabled: false,
                    effect_boundary: None,
                })
                .await
                .unwrap();
        }
        assert!(doubt.finish().await.is_err(), "the outcome group fails");
    }
    let first = effect_records(&journal)[0].cursor.clone();
    let erased: Arc<dyn Journal<ChainEvent>> = journal.clone();
    let mut histories = Vec::new();
    for n in 1..=settled + in_doubt {
        let cursor = EffectCursor::new(
            first.recorded_flow_id.clone(),
            first.stage_key.clone(),
            n,
            0_u32,
        );
        let history = super::super::history::current_cursor_history(&erased, &cursor)
            .await
            .unwrap();
        histories.push((cursor, history));
    }
    Arc::new(
        EffectHistory::from_cursor_histories_for_test(first.recorded_flow_id.clone(), histories)
            .expect("index the recorded writes"),
    )
}

#[tokio::test]
async fn rebuild_unnamed_sink_miss_holds() {
    for dispatch in dispatch_paths() {
        let stage = StageId::new();
        let history = recorded_register(stage, 3).await;
        let rebuilt = rebuild_rows(
            stage,
            history,
            SinkSelection::Unnamed,
            (0, false),
            4,
            same_row,
            dispatch,
        )
        .await;
        assert_fourth_input_holds(&rebuilt);
    }
}

#[tokio::test]
async fn rebuild_unnamed_sink_in_doubt_holds() {
    for dispatch in dispatch_paths() {
        let stage = StageId::new();
        let history = recorded_writes(stage, 3, 1).await;
        let rebuilt = rebuild_writes(
            stage,
            history,
            SinkSelection::Unnamed,
            4,
            |row| SinkWrite { value: row.value },
            dispatch,
        )
        .await;
        assert_fourth_input_holds(&rebuilt);
    }
}

#[tokio::test]
async fn rebuild_unnamed_sink_changed_request_rejected() {
    for dispatch in dispatch_paths() {
        let stage = StageId::new();
        let history = recorded_register(stage, 3).await;
        let settled = rebuild_rows(
            stage,
            history,
            SinkSelection::Unnamed,
            (0, false),
            3,
            |row| RebuildRow {
                value: row.value + 100,
            },
            dispatch.clone(),
        )
        .await;
        assert!(settled.outcome.is_ok(), "{:?}", settled.outcome);
        assert_eq!(settled.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            replay_rejections(&settled.journal),
            vec!["request_differs"; 3]
        );

        let stage = StageId::new();
        let history = recorded_writes(stage, 3, 1).await;
        let in_doubt = rebuild_writes(
            stage,
            history,
            SinkSelection::Unnamed,
            4,
            |row| SinkWrite {
                value: row.value + 100,
            },
            dispatch,
        )
        .await;
        assert!(in_doubt.outcome.is_ok(), "{:?}", in_doubt.outcome);
        assert_eq!(in_doubt.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            replay_rejections(&in_doubt.journal),
            vec!["request_differs"; 4]
        );
    }
}

#[tokio::test]
async fn rebuild_named_sink_repeats_recorded_successes() {
    for dispatch in dispatch_paths() {
        let stage = StageId::new();
        let history = recorded_register(stage, 3).await;
        let rebuilt = rebuild_rows(
            stage,
            history,
            SinkSelection::Named,
            (0, false),
            3,
            same_row,
            dispatch,
        )
        .await;
        assert_eq!(rebuilt.calls.load(Ordering::SeqCst), 3);
        assert!(rebuilt.outcome.unwrap().iter().all(Result::is_ok));
        let records = effect_records(&rebuilt.journal);
        assert_eq!(records.len(), 3);
        assert!(rebuilt
            .journal
            .events()
            .iter()
            .all(|event| event.authored().replay_context.is_none()));
    }
}

#[tokio::test]
async fn rebuild_at_least_once_sink_repeats_successes() {
    for dispatch in dispatch_paths() {
        let stage = StageId::new();
        let history = recorded_writes(stage, 3, 0).await;
        let rebuilt = rebuild_writes(
            stage,
            history,
            SinkSelection::Named,
            3,
            |row| SinkWrite { value: row.value },
            dispatch,
        )
        .await;
        assert!(
            rebuilt
                .outcome
                .as_ref()
                .is_ok_and(|results| results.iter().all(Result::is_ok)),
            "{:?}",
            rebuilt.outcome
        );
        assert_eq!(rebuilt.calls.load(Ordering::SeqCst), 3);
        assert_eq!(effect_records(&rebuilt.journal).len(), 3);
    }
}

#[tokio::test]
async fn rebuild_changed_request_refused() {
    for dispatch in dispatch_paths() {
        let stage = StageId::new();
        let history = recorded_register(stage, 3).await;
        let rebuilt = rebuild_rows(
            stage,
            history,
            SinkSelection::Named,
            (0, false),
            3,
            |row| RebuildRow {
                value: row.value + 100,
            },
            dispatch,
        )
        .await;
        assert_eq!(rebuilt.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            fatal_reason(&rebuilt),
            Some(obzenflow_core::event::StageFatalReason::DescriptorMismatch)
        );
    }
}

#[tokio::test]
async fn rebuild_changed_reply_fails() {
    for dispatch in dispatch_paths() {
        let stage = StageId::new();
        let history = recorded_register(stage, 2).await;
        let rebuilt = rebuild_rows(
            stage,
            history,
            SinkSelection::Named,
            (1, false),
            2,
            same_row,
            dispatch,
        )
        .await;
        assert_eq!(
            rebuilt.calls.load(Ordering::SeqCst),
            1,
            "the runtime makes no call after the reply that differs"
        );
        assert_eq!(
            effect_records(&rebuilt.journal).len(),
            1,
            "the runtime records the outcome of the call that the system received"
        );
        let fatal = changed_reply_fatal(&rebuilt);
        assert_eq!(
            fatal.reason,
            obzenflow_core::event::StageFatalReason::DestinationChanged
        );
        assert!(
            fatal
                .detail
                .ends_with("#1/0 is different from the recorded reply."),
            "{}",
            fatal.detail
        );
    }
}

#[tokio::test]
async fn rebuild_failed_call_fails() {
    for dispatch in dispatch_paths() {
        let stage = StageId::new();
        let history = recorded_register(stage, 2).await;
        let rebuilt = rebuild_rows(
            stage,
            history,
            SinkSelection::Named,
            (0, true),
            2,
            same_row,
            dispatch,
        )
        .await;
        assert_eq!(rebuilt.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            fatal_reason(&rebuilt),
            Some(obzenflow_core::event::StageFatalReason::DestinationUnwritable)
        );
    }
}

#[derive(Debug)]
struct RefuseAdmissionBoundary;

fn circuit_open() -> EffectAbortReason {
    EffectAbortReason {
        cause: EffectFailureCause {
            source: "circuit_breaker".into(),
            code: "circuit_open".into(),
        },
        message: "circuit breaker rejected effect execution: circuit_open".to_string(),
        retry: RetryDisposition::Retryable,
    }
}

#[async_trait]
impl EffectBoundary for RefuseAdmissionBoundary {
    fn supports_sink_groups(&self) -> bool {
        true
    }

    async fn admit_sink_request(
        &self,
        _: &EffectIdentity,
        _: &ChainEvent,
        _: InputHolds,
    ) -> SinkAdmission {
        SinkAdmission::Refused(circuit_open(), Vec::new())
    }

    async fn around_repeatable_effect(
        &self,
        _: &EffectIdentity,
        _: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _: &EffectIdentity,
        _: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }
}

#[derive(Debug)]
struct AbortGroupBoundary;

#[async_trait]
impl EffectBoundary for AbortGroupBoundary {
    fn supports_sink_groups(&self) -> bool {
        true
    }

    async fn around_repeatable_effect(
        &self,
        _: &EffectIdentity,
        _: &ChainEvent,
        _: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Aborted(circuit_open()),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _: &EffectIdentity,
        _: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }
}

#[tokio::test]
async fn rebuild_refused_call_fails() {
    let stage = StageId::new();
    let history = recorded_register(stage, 1).await;
    let rebuilt = rebuild_rows(
        stage,
        history,
        SinkSelection::Named,
        (0, false),
        1,
        same_row,
        Dispatch::Group(Arc::new(RefuseAdmissionBoundary)),
    )
    .await;
    assert_eq!(rebuilt.calls.load(Ordering::SeqCst), 0);
    let Err((0, error)) = &rebuilt.outcome else {
        panic!(
            "the refusal stops the stage at its admission: {:?}",
            rebuilt.outcome
        );
    };
    let fatal = error.as_fatal().unwrap();
    assert_eq!(
        fatal.reason,
        obzenflow_core::event::StageFatalReason::DestinationUnwritable
    );
    assert_eq!(fatal.detail, circuit_open().message);
    assert!(rebuilt.journal.events().is_empty());
}

#[tokio::test]
async fn rebuild_aborted_call_fails() {
    let stage = StageId::new();
    let history = recorded_register(stage, 1).await;
    let rebuilt = rebuild_rows(
        stage,
        history,
        SinkSelection::Named,
        (0, false),
        1,
        same_row,
        Dispatch::Group(Arc::new(AbortGroupBoundary)),
    )
    .await;
    assert_eq!(rebuilt.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        fatal_reason(&rebuilt),
        Some(obzenflow_core::event::StageFatalReason::DestinationUnwritable)
    );
    let events = rebuilt.journal.events();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].event_type(), "effect.execution_rejected");
}

#[tokio::test]
async fn live_refused_call_returns_rejection() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let port = rebuild_register(&calls, 0, false);
    let declaration = declaration_for::<Call<RebuildRow>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let ctx = ledger_context(
        journal.clone(),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    let role = perform(same_row).through(port);
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role),
        Arc::new(RefuseAdmissionBoundary),
    ));
    admit_ledger_rows(group.as_mut(), &ctx, stage, 1).await;
    let results = group.finish().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let error = results[0].as_ref().unwrap_err();
    assert!(!error.is_fatal(), "{error:?}");
    let events = journal.events();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].event_type(), "effect.execution_rejected");
}

#[tokio::test]
async fn rebuild_unsettled_call_reaches_no_port() {
    let stage = StageId::new();
    let history = recorded_register(stage, 2).await;
    let rebuilt = rebuild_rows(
        stage,
        history,
        SinkSelection::Named,
        (0, false),
        3,
        same_row,
        grouped(),
    )
    .await;
    let Err((index, error)) = &rebuilt.outcome else {
        panic!(
            "the recording contains no outcome for the third input: {:?}",
            rebuilt.outcome
        );
    };
    assert_eq!(*index, 2);
    assert!(error.is_held(), "{error:?}");
    assert_eq!(
        error.as_fatal().unwrap().reason,
        obzenflow_core::event::StageFatalReason::RecordingEnded
    );
    assert_eq!(
        rebuilt.calls.load(Ordering::SeqCst),
        0,
        "the open group makes its calls only when it closes"
    );
}

#[tokio::test]
async fn rebuild_recorded_failure_reaches_no_port() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let port = Port::to(FailEveryWrite(calls.clone()));
    let declaration = declaration_for::<Call<FailedWrite>, _>(&port);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let ctx = ledger_context(
        journal.clone(),
        stage,
        registry.clone(),
        vec![declaration.runtime_projection()],
        None,
    );
    let role =
        perform(|row: &LedgerWritten| FailedWrite { value: row.value }).through(port.clone());
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role),
        test_allow_all_effect_boundary(),
    ));
    admit_ledger_rows(group.as_mut(), &ctx, stage, 1).await;
    group.finish().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("index the live history"),
    );
    let mut rebuild = ledger_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(stage))),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        Some(history),
    );
    let named = rebuild.stage.stage_id;
    stage_mut(&mut rebuild).runtime_execution = crate::execution::RuntimeExecution::new(
        crate::execution::RuntimeMode::Rebuild {
            stages: vec![named],
        },
        None,
    );
    let role = perform(|row: &LedgerWritten| FailedWrite { value: row.value }).through(port);
    let mut group = Box::new(super::super::runtime::SinkGroup::new(
        Arc::new(role),
        test_allow_all_effect_boundary(),
    ));
    admit_ledger_rows(group.as_mut(), &rebuild, stage, 1).await;
    let results = group.finish().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the rebuild makes no call");
    assert!(
        results[0].is_err(),
        "the rebuild reproduces the recorded failure"
    );
}

#[tokio::test]
async fn rebuild_upstream_effect_reads_recording() {
    let calls = Arc::new(AtomicUsize::new(0));
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let system: Port<dyn LedgerPort> = Port::to(counting_ledger(&calls));
    let declaration = declaration_for::<Call<LedgerWrite>, _>(&system);
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .unwrap()
        .into_run_registry();
    let mut live = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ledger_context(
        journal.clone(),
        stage,
        registry.clone(),
        vec![declaration.runtime_projection()],
        None,
    ));
    let recorded = live
        .call(LedgerWrite { value: 4 })
        .await
        .expect("the live call succeeds");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("index the live history"),
    );
    let mut ctx = ledger_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(stage))),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        Some(history),
    );
    stage_mut(&mut ctx).runtime_execution = crate::execution::RuntimeExecution::new(
        crate::execution::RuntimeMode::Rebuild {
            stages: vec![StageId::new()],
        },
        None,
    );
    let mut rebuild = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ctx);
    let answered = rebuild
        .call(LedgerWrite { value: 4 })
        .await
        .expect("the recording contains the outcome of the call");
    assert_eq!(answered, recorded);
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the rebuild makes no call");
}

const REPLY: Duration = Duration::from_secs(5);
const PROBE: Duration = Duration::from_secs(2);

struct SlowLedger;

#[async_trait]
impl LedgerPort for SlowLedger {
    async fn write(&self, value: u64) -> Result<LedgerWritten, EffectError> {
        tokio::time::sleep(REPLY).await;
        Ok(LedgerWritten { value: value * 10 })
    }
}

#[derive(Default)]
struct FlakySlowLedger {
    calls: AtomicUsize,
}

#[async_trait]
impl LedgerPort for FlakySlowLedger {
    async fn write(&self, value: u64) -> Result<LedgerWritten, EffectError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_secs(3)).await;
            return Err(EffectError::unavailable("ledger", "refused", LedgerRefused));
        }
        tokio::time::sleep(REPLY).await;
        Ok(LedgerWritten { value: value * 10 })
    }
}

struct SlowTransactionalPort;

#[async_trait]
impl TransactionalLedger for SlowTransactionalPort {
    async fn write(
        &self,
        value: u64,
        tx: EffectCommitHandle<CountingOutput>,
    ) -> Result<CountingOutput, EffectError> {
        tokio::time::sleep(REPLY).await;
        let output = CountingOutput { value };
        tx.commit_success(&output).await?;
        Ok(output)
    }
}

struct ElapsedBoundary {
    elapsed: Arc<std::sync::Mutex<Vec<Duration>>>,
}

#[async_trait]
impl EffectBoundary for ElapsedBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        let holds = operation.input_holds();
        loop {
            let call = operation.prepare();
            let receipt = call.receipt();
            let result = call.execute().await;
            if let PhysicalCallObservation::Completed {
                dependency_elapsed, ..
            } = receipt.observation()
            {
                self.elapsed.lock().unwrap().push(dependency_elapsed);
            }
            if result.is_ok() {
                return EffectBoundaryReport {
                    outcome: EffectBoundaryOutcome::Executed(result),
                    control_events: Vec::new(),
                };
            }
            holds.wait_to_retry(Duration::from_secs(1), None).await;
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

fn calling_context(
    declaration: EffectDeclaration,
    boundary: Option<Arc<dyn EffectBoundary>>,
) -> (EffectInvocationContext, Arc<HeartbeatState>) {
    let stage = StageId::new();
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .expect("the system's registration collects")
        .into_run_registry();
    let mut ctx = ledger_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(stage))),
        stage,
        registry,
        vec![declaration.runtime_projection()],
        None,
    );
    let heartbeat = HeartbeatState::new(Vec::new());
    stage_mut(&mut ctx).input_holds = InputHolds::new(Vec::new(), Some(heartbeat.clone()));
    ctx.effect_boundary = boundary;
    (ctx, heartbeat)
}

async fn calling_while_awaiting<T>(
    heartbeat: &HeartbeatState,
    call: impl std::future::Future<Output = Result<T, EffectError>>,
) -> f64 {
    let probe = async {
        tokio::time::sleep(PROBE).await;
        heartbeat.activity_seconds().get(StageActivityKind::Calling)
    };
    let (reply, calling) = tokio::join!(call, probe);
    reply.expect("the slow system replies");
    calling
}

#[tokio::test(start_paused = true)]
async fn port_call_awaiting_reply_reports_calling() {
    let system: Port<dyn LedgerPort> = Port::to(Arc::new(SlowLedger));
    let (ctx, heartbeat) = calling_context(
        declaration_for::<Call<LedgerWrite>, _>(&system),
        Some(test_allow_all_effect_boundary()),
    );
    let mut fx = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ctx);

    let calling = calling_while_awaiting(&heartbeat, fx.call(LedgerWrite { value: 4 })).await;

    assert_eq!(calling, PROBE.as_secs_f64());
}

#[tokio::test(start_paused = true)]
async fn unguarded_call_awaiting_reply_reports_calling() {
    let system: Port<dyn LedgerPort> = Port::to(Arc::new(SlowLedger));
    let (ctx, heartbeat) = calling_context(declaration_for::<Call<LedgerWrite>, _>(&system), None);
    let mut fx = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ctx);

    let calling = calling_while_awaiting(&heartbeat, fx.call(LedgerWrite { value: 4 })).await;

    assert_eq!(calling, PROBE.as_secs_f64());
}

#[tokio::test(start_paused = true)]
async fn affine_call_awaiting_reply_reports_calling() {
    let system: Port<dyn LedgerPort> = Port::to(Arc::new(SlowLedger));
    let (ctx, heartbeat) = calling_context(declaration_for::<Call<LedgerCharge>, _>(&system), None);
    let mut fx = Effects::<LedgerWritten, Allowed<(LedgerCharge, ())>>::new(ctx);

    let calling = calling_while_awaiting(&heartbeat, fx.call(LedgerCharge { value: 4 })).await;

    assert_eq!(calling, PROBE.as_secs_f64());
}

#[tokio::test(start_paused = true)]
async fn transactional_call_awaiting_reply_reports_calling() {
    for boundary in [None, Some(test_allow_all_effect_boundary())] {
        let stage = StageId::new();
        let ledger = transactional_ledger(Arc::new(SlowTransactionalPort));
        let mut ctx = transactional_invocation_context_with_mode(
            Arc::new(MemoryJournal::new(JournalOwner::stage(stage))),
            parent_envelope(WriterId::from(stage)),
            None,
            EffectRuntimeMode::Live,
            EffectPortRegistry::new(),
            &ledger,
        );
        let heartbeat = HeartbeatState::new(Vec::new());
        stage_mut(&mut ctx).input_holds = InputHolds::new(Vec::new(), Some(heartbeat.clone()));
        ctx.effect_boundary = boundary;
        let mut effects = EffectsCore::new(ctx);

        let calling = calling_while_awaiting(
            &heartbeat,
            effects.call_request(TransactionalCounting { value: 7 }),
        )
        .await;

        assert_eq!(calling, PROBE.as_secs_f64());
    }
}

#[tokio::test(start_paused = true)]
async fn calling_seconds_settled_attempts_equal_elapsed() {
    let system: Port<dyn LedgerPort> = Port::to(Arc::new(FlakySlowLedger::default()));
    let elapsed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (ctx, heartbeat) = calling_context(
        declaration_for::<Call<LedgerWrite>, _>(&system),
        Some(Arc::new(ElapsedBoundary {
            elapsed: elapsed.clone(),
        })),
    );
    let mut fx = Effects::<LedgerWritten, Allowed<(LedgerWrite, ())>>::new(ctx);

    fx.call(LedgerWrite { value: 4 })
        .await
        .expect("the second attempt succeeds");

    let elapsed: Duration = elapsed.lock().unwrap().iter().sum();
    assert_eq!(elapsed, Duration::from_secs(8));
    assert_eq!(
        heartbeat.activity_seconds().get(StageActivityKind::Calling),
        elapsed.as_secs_f64()
    );
}
