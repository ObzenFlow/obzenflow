// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::marker::PhantomData;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::time::Duration;

use obzenflow_core::event::context::StageType;
use obzenflow_core::event::observability::{CaptureReason, StageActivityKind, TimingMeasurements};
use obzenflow_core::event::payloads::execution_payload::{ExecutionPayload, JoinPhaseFact};
use obzenflow_core::event::payloads::flow_control_payload::{
    EofCause, EofKind, FlowControlPayload,
};
use obzenflow_core::event::payloads::supervisor_transition::{
    SupervisorEventName as V, SupervisorStateName as N, SupervisorTransitionFact,
};
use obzenflow_core::event::vector_clock::VectorClock;
use obzenflow_core::event::{ChainEventFactory, ChainPayload};
use obzenflow_core::journal::Journal;
use obzenflow_core::metrics::WorkStatus;
use obzenflow_core::{
    ChainEvent, FlowId, JournalWriterId, ReaderGeneration, StageId, StageKey, TypedPayload,
    WriterId,
};
use obzenflow_fsm::{EventVariant, FsmAction, FsmError, StateMachine, StateVariant};
use serde::{Deserialize, Serialize};

use super::config::{JoinReferenceMode, LiveStream, PhaseWitness, PhaseWitnesses};
use super::fsm::{
    DrainStep, EofRead, JoinAction, JoinContext, JoinDrain, JoinEnrichment, JoinEvent, JoinHold,
    JoinLive, JoinPlan, JoinReading, JoinResources, JoinState, JoinSubscriptionSide, LiveReads,
    WatermarkRead,
};
use super::phase::witness_keys;
use super::supervisor::JoinSupervisor;
use crate::backpressure::{BackpressurePlan, BackpressureRegistry, BackpressureWriter};
use crate::execution::{RuntimeExecution, RuntimeMode};
use crate::feed_plan::OutcomeContract;
use crate::message_bus::FsmMessageBus;
use crate::messaging::upstream_subscription::{
    ReaderFrontier, ReaderSelectionPolicy, RecordedOrder,
};
use crate::messaging::DeliveredRecord;
use crate::metrics::instrumentation::StageInstrumentation;
use crate::stages::common::control_strategies::JonestownSignalStrategy;
use crate::stages::common::handler_error::HandlerError;
use crate::stages::common::handlers::join::TypedJoinHandlerAdapter;
use crate::stages::common::handlers::{JoinReferenceView, TypedJoinHandler, UnifiedJoinHandler};
use crate::stages::common::heartbeat::{HeartbeatHandle, HeartbeatState};
use crate::stages::common::supervision::catch_up::test_support::{
    caught_up_through, context, open_at, RecordingJournal,
};
use crate::stages::common::supervision::catch_up::{CatchUpAction, CatchUpState};
use crate::stages::common::supervision::flow_context_factory::make_flow_context;
use crate::stages::resources_builder::SubscriptionFactory;
use crate::supervised_base::base::Supervisor;
use crate::supervised_base::handler_supervised::SupervisorAction;
use crate::testing::causal_fixture::{committed_input, coordinate};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Price {
    key: u32,
}

impl TypedPayload for Price {
    const EVENT_TYPE: &'static str = "join.machine.price";
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Order {
    key: u32,
}

impl TypedPayload for Order {
    const EVENT_TYPE: &'static str = "join.machine.order";
}

#[derive(Clone, Debug)]
struct Pricing;

impl TypedJoinHandler for Pricing {
    type State = ();
    type ReferenceKey = u32;
    type Reference = Price;
    type Stream = Order;
    type Output = Price;

    fn initial_state(&self) {}

    fn admit_reference(&self, reference: &Price) -> Result<u32, HandlerError> {
        Ok(reference.key)
    }

    fn process_stream(
        &self,
        _state: &mut Self::State,
        _references: &mut JoinReferenceView<'_, u32, Price>,
        _stream: Order,
    ) -> Result<Vec<Price>, HandlerError> {
        Ok(Vec::new())
    }
}

type Handler = TypedJoinHandlerAdapter<Pricing>;

struct Join {
    machine: StateMachine<JoinState, JoinEvent, JoinContext<Handler>, JoinAction<Handler>>,
    ctx: JoinContext<Handler>,
    journal: Arc<RecordingJournal>,
}

impl Join {
    fn new(
        state: JoinState,
        witnesses: Option<PhaseWitnesses>,
        archived_phases: Vec<JoinPhaseFact>,
    ) -> Self {
        let stage_id = StageId::new();
        let journal = RecordingJournal::new();
        let data_journal: Arc<dyn Journal<ChainEvent>> = journal.clone();
        let execution = RuntimeExecution::resume_for_test(ReaderGeneration(2));
        let handler = TypedJoinHandlerAdapter::new(Pricing);
        let empty = SubscriptionFactory::new(HashMap::new()).bind(&[]);
        let flow_id = FlowId::new();
        let resources = JoinResources {
            handler_state: handler.initial_state(),
            handler: Some(Arc::new(handler)),
            stage_id,
            stage_name: "posted".to_string(),
            observers: Default::default(),
            runtime_execution: execution.clone(),
            flow_name: "flow".to_string(),
            flow_id,
            reference_stage_id: StageId::new(),
            data_journal: data_journal.clone(),
            error_journal: data_journal,
            bus: Arc::new(FsmMessageBus::new()),
            writer_id: None,
            lineage_policy: Default::default(),
            reference_subscription: None,
            stream_subscription: None,
            reference_contract_state: Vec::new(),
            reference_last_contract_check: None,
            stream_contract_state: Vec::new(),
            stream_last_contract_check: None,
            reference_high_water_clock: VectorClock::new(),
            instrumentation: Arc::new(StageInstrumentation::new()),
            control_strategy: Arc::new(JonestownSignalStrategy),
            processing_context: Default::default(),
            reference_subscription_factory: empty.clone(),
            stream_subscription_factory: empty,
            witness_keys: witness_keys(witnesses.as_ref(), None),
            phase_witnesses: witnesses,
            archived_phases,
            reference_batch_cap: None,
            reference_since_last_stream: 0,
            events_since_last_heartbeat: 0,
            heartbeat_interval: 0,
            backpressure_writer: BackpressureWriter::disabled(),
            output_contract: OutcomeContract::empty(),
            backpressure_readers: HashMap::new(),
            pending_outputs: VecDeque::new(),
            pending_parent: None,
            pending_subscription_ack: None,
            backpressure_stall: Default::default(),
            heartbeat: None,
            recorded: None,
            recorded_order: None,
            catch_up: context(stage_id, "posted", execution, Some(journal.clone())),
            flow_context: Arc::new(make_flow_context(
                "flow",
                &flow_id.to_string(),
                "posted",
                stage_id,
                StageType::Join,
            )),
        };
        let supervisor = JoinSupervisor::<Handler> {
            name: "posted".to_string(),
            stage_id,
            reference_subscription: None,
            stream_subscription: None,
            _marker: PhantomData,
        };
        Self {
            machine: supervisor.build_state_machine(state),
            ctx: JoinContext::new(resources),
            journal,
        }
    }

    async fn send(&mut self, event: JoinEvent) -> Vec<String> {
        let actions = self
            .machine
            .handle(event, &mut self.ctx)
            .await
            .expect("the join machine handles the fact");
        actions.iter().map(shape).collect()
    }

    async fn send_and_run_catch_up(&mut self, event: JoinEvent) {
        let actions = self
            .machine
            .handle(event, &mut self.ctx)
            .await
            .expect("the join machine handles the fact");
        for action in actions {
            if let JoinAction::CatchUp(action) = action {
                let resources = self.ctx.resources_mut().expect("join resources");
                action
                    .execute(&mut resources.catch_up)
                    .await
                    .expect("the catch-up action runs");
            }
        }
    }

    fn state(&self) -> &JoinState {
        self.machine.state()
    }
}

fn catalog_join() -> Join {
    let mut join = Join::new(
        hydrating(plan(JoinReferenceMode::FiniteEof, None)),
        None,
        Vec::new(),
    );
    let resources = join.ctx.resources_mut().unwrap();
    resources.heartbeat_interval = 1_000;
    resources.events_since_last_heartbeat = 3;
    resources.writer_id = Some(WriterId::from(resources.stage_id));
    join
}

fn measure_live(join: &mut Join) {
    let resources = join.ctx.resources_mut().unwrap();
    let execution = RuntimeExecution::new(RuntimeMode::Live, None);
    resources.instrumentation = Arc::new(StageInstrumentation::new());
    resources.instrumentation.bind_observations(
        resources.flow_id,
        resources.stage_id.into(),
        &execution,
    );
    resources.runtime_execution = execution;
    resources
        .instrumentation
        .record_processing_time(Duration::from_millis(3), WorkStatus::Success);
}

async fn catalog_end_progress(mut join: Join) -> Vec<ChainEvent> {
    use obzenflow_core::journal::Journal as _;
    JoinAction::<Handler>::EmitHydrationHeartbeat
        .execute_resources(join.ctx.resources_mut().unwrap())
        .await
        .unwrap();
    join.journal
        .read_all_unordered()
        .await
        .unwrap()
        .into_iter()
        .map(|record| record.authored())
        .filter(|event| {
            matches!(
                event.payload,
                ChainPayload::Execution(ExecutionPayload::JoinReferenceProgress { .. })
            )
        })
        .collect()
}

#[tokio::test]
async fn join_catalog_eof_writes_progress() {
    let progress = catalog_end_progress(catalog_join()).await;
    let [record] = progress.as_slice() else {
        panic!("the end of the catalog writes one progress record: {progress:?}");
    };
    assert!(matches!(
        record.payload,
        ChainPayload::Execution(ExecutionPayload::JoinReferenceProgress {
            reference_inputs_since_last_report: 3
        })
    ));
}

#[tokio::test]
async fn join_catalog_progress_carries_measurements() {
    let mut join = catalog_join();
    measure_live(&mut join);
    let progress = catalog_end_progress(join).await;
    let packet = progress[0]
        .envelope
        .observability
        .clone()
        .expect("the progress record carries a capture");
    assert!(packet.processing_time.is_none());
    assert_eq!(
        packet
            .runtime
            .unwrap()
            .timing
            .unwrap()
            .success
            .processing_time_count,
        1
    );
}

#[derive(Clone, Debug)]
struct Fanout {
    copies: usize,
}

impl TypedJoinHandler for Fanout {
    type State = ();
    type ReferenceKey = u32;
    type Reference = Price;
    type Stream = Order;
    type Output = Price;

    fn initial_state(&self) {}

    fn admit_reference(&self, reference: &Price) -> Result<u32, HandlerError> {
        Ok(reference.key)
    }

    fn process_stream(
        &self,
        _state: &mut Self::State,
        _references: &mut JoinReferenceView<'_, u32, Price>,
        stream: Order,
    ) -> Result<Vec<Price>, HandlerError> {
        Ok(vec![Price { key: stream.key }; self.copies])
    }
}

type FanoutHandler = TypedJoinHandlerAdapter<Fanout>;

struct EnrichingJoin {
    supervisor: JoinSupervisor<FanoutHandler>,
    ctx: JoinContext<FanoutHandler>,
    registry: BackpressureRegistry,
    stream: StageId,
    join: StageId,
    sink: StageId,
    stream_journal: Arc<dyn Journal<ChainEvent>>,
    data_journal: Arc<dyn Journal<ChainEvent>>,
}

async fn enriching_join(copies: usize) -> EnrichingJoin {
    use crate::id_conversions::StageIdExt;
    use crate::stages::source::finite::fsm::tests::TestJournal;
    use obzenflow_core::journal::journal_owner::JournalOwner;
    let mut builder = obzenflow_topology::TopologyBuilder::new();
    let reference = StageId::from_topology_id(builder.add_stage(Some("prices".into())));
    let stream = StageId::from_topology_id(builder.add_stage(Some("orders".into())));
    let join = StageId::from_topology_id(builder.add_stage(Some("posted".into())));
    let sink = StageId::from_topology_id(builder.add_stage(Some("sink".into())));
    let topology = builder.build_unchecked().expect("topology");
    let window = NonZeroU64::new(1).unwrap();
    let plan = BackpressurePlan::disabled()
        .with_stage_enforced(stream, window, Duration::from_secs(30))
        .with_stage_enforced(join, window, Duration::from_secs(30));
    let registry = BackpressureRegistry::new(&topology, &plan);
    let reference_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(reference)));
    let stream_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(stream)));
    let data_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(join)));
    let names = HashMap::from([
        (reference, "prices".to_string()),
        (stream, "orders".to_string()),
        (join, "posted".to_string()),
        (sink, "sink".to_string()),
    ]);
    let execution = RuntimeExecution::new(RuntimeMode::Live, None);
    let flow_id = FlowId::new();
    let instrumentation = Arc::new(StageInstrumentation::new());
    instrumentation.bind_observations(flow_id, join.into(), &execution);
    let mut handler = TypedJoinHandlerAdapter::new(Fanout { copies });
    handler.install_writer_id(WriterId::from(join));
    let resources = JoinResources {
        handler_state: handler.initial_state(),
        handler: Some(Arc::new(handler)),
        stage_id: join,
        stage_name: "posted".to_string(),
        observers: Default::default(),
        runtime_execution: execution.clone(),
        flow_name: "flow".to_string(),
        flow_id,
        reference_stage_id: reference,
        data_journal: data_journal.clone(),
        error_journal: Arc::new(TestJournal::new(JournalOwner::stage(join))),
        bus: Arc::new(FsmMessageBus::new()),
        writer_id: None,
        lineage_policy: Default::default(),
        reference_subscription: None,
        stream_subscription: None,
        reference_contract_state: Vec::new(),
        reference_last_contract_check: None,
        stream_contract_state: Vec::new(),
        stream_last_contract_check: None,
        reference_high_water_clock: VectorClock::new(),
        instrumentation,
        control_strategy: Arc::new(JonestownSignalStrategy),
        processing_context: Default::default(),
        reference_subscription_factory: SubscriptionFactory::new(names.clone())
            .bind(&[(reference, reference_journal)]),
        stream_subscription_factory: SubscriptionFactory::new(names)
            .bind(&[(stream, stream_journal.clone())]),
        witness_keys: witness_keys(None, None),
        phase_witnesses: None,
        archived_phases: Vec::new(),
        reference_batch_cap: None,
        reference_since_last_stream: 0,
        events_since_last_heartbeat: 0,
        heartbeat_interval: 0,
        backpressure_writer: registry.writer(join),
        output_contract: OutcomeContract::empty(),
        backpressure_readers: HashMap::from([(stream, registry.reader(stream, join))]),
        pending_outputs: VecDeque::new(),
        pending_parent: None,
        pending_subscription_ack: None,
        backpressure_stall: Default::default(),
        heartbeat: None,
        recorded: None,
        recorded_order: None,
        catch_up: context(join, "posted", execution, None),
        flow_context: Arc::new(make_flow_context(
            "flow",
            &flow_id.to_string(),
            "posted",
            join,
            StageType::Join,
        )),
    };
    let mut ctx = JoinContext::new(resources);
    JoinAction::<FanoutHandler>::AllocateResources
        .execute_resources(ctx.resources_mut().unwrap())
        .await
        .expect("allocate the join's subscriptions");
    EnrichingJoin {
        supervisor: JoinSupervisor {
            name: "posted".to_string(),
            stage_id: join,
            reference_subscription: None,
            stream_subscription: None,
            _marker: PhantomData,
        },
        ctx,
        registry,
        stream,
        join,
        sink,
        stream_journal,
        data_journal,
    }
}

impl EnrichingJoin {
    async fn order(&self, key: u32) {
        self.registry
            .writer(self.stream)
            .reserve(1)
            .expect("stream credit")
            .commit(1);
        self.stream_journal
            .append(
                ChainEventFactory::data_event(
                    WriterId::from(self.stream),
                    Order::EVENT_TYPE,
                    NonZeroU32::MIN,
                    serde_json::json!({ "key": key }),
                ),
                Default::default(),
            )
            .await
            .expect("append the order");
    }

    async fn dispatch(&mut self) {
        use crate::supervised_base::HandlerSupervised;
        let state = to_end(plan(JoinReferenceMode::FiniteEof, None));
        self.supervisor
            .dispatch_state(&state, &mut self.ctx)
            .await
            .expect("dispatch the join");
    }

    fn timing(&mut self) -> TimingMeasurements {
        self.ctx
            .resources_mut()
            .unwrap()
            .instrumentation
            .capture_observability(CaptureReason::Record)
            .unwrap()
            .runtime
            .unwrap()
            .timing
            .unwrap()
    }
}

#[tokio::test]
async fn join_output_credit_wait_counts_duration() {
    let wait = Duration::from_millis(60);
    let mut join = enriching_join(2).await;
    join.order(1).await;
    join.dispatch().await;
    assert_eq!(join.timing().success.processing_time_count, 0);
    tokio::time::sleep(wait).await;
    join.registry.reader(join.join, join.sink).ack_consumed(1);
    join.dispatch().await;
    let timing = join.timing();
    assert_eq!(timing.success.processing_time_count, 1);
    assert!(timing.success.processing_time_sum_nanos >= wait.as_nanos() as u64);
}

#[tokio::test]
async fn join_live_fact_carries_context() {
    let join = enriching_join(1).await;
    join.supervisor
        .transition_record(
            &join.ctx,
            SupervisorTransitionFact {
                from_state: N::Starting,
                event: V::ActivationCompleted,
                to_state: N::Hydrating,
            },
        )
        .await
        .unwrap();
    let rows = join.data_journal.read_all_unordered().await.unwrap();
    assert!(rows[0].envelope.observability.is_some());
}

async fn quiet_input_wait(
    join: &mut EnrichingJoin,
    state: &JoinState,
    heartbeat: &HeartbeatState,
) -> f64 {
    use crate::supervised_base::HandlerSupervised;
    let waited = || {
        heartbeat
            .activity_seconds()
            .get(StageActivityKind::WaitingOnQuietInput)
    };
    let before = waited();
    join.supervisor
        .dispatch_state(state, &mut join.ctx)
        .await
        .expect("dispatch the join");
    waited() - before
}

#[tokio::test]
async fn join_held_record_reports_wait() {
    for reads in [LiveReads::Canonical, LiveReads::Recorded] {
        let mut join = enriching_join(1).await;
        let heartbeat = HeartbeatState::new(vec![join.stream]);
        let resources = join.ctx.resources_mut().unwrap();
        for factory in [
            &mut resources.reference_subscription_factory,
            &mut resources.stream_subscription_factory,
        ] {
            match reads {
                LiveReads::Recorded => factory.entered_generation = ReaderGeneration(1),
                _ => factory.reader_selection = ReaderSelectionPolicy::CanonicalMerge,
            }
        }
        resources.recorded_order = matches!(reads, LiveReads::Recorded).then(RecordedOrder::live);
        resources.heartbeat = Some(HeartbeatHandle::unsampled(heartbeat.clone()));
        JoinAction::<FanoutHandler>::AllocateResources
            .execute_resources(resources)
            .await
            .expect("allocate the join's subscriptions");
        let live = JoinState::Live(JoinLive {
            reading: reading(JoinPlan::new(JoinReferenceMode::Live, None, reads)),
            reads,
        });

        let both_idle = quiet_input_wait(&mut join, &live, &heartbeat).await;
        assert_eq!(both_idle, 0.0, "{reads:?}");

        join.order(1).await;
        let order_held = quiet_input_wait(&mut join, &live, &heartbeat).await;
        assert!(order_held > 0.0, "{reads:?}");
    }
}

#[tokio::test]
async fn enriching_held_record_reports_wait() {
    use crate::stages::source::finite::fsm::tests::TestJournal;
    use obzenflow_core::journal::journal_owner::JournalOwner;

    let mut join = enriching_join(1).await;
    let quiet = StageId::new();
    let quiet_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(quiet)));
    let heartbeat = HeartbeatState::new(vec![join.stream, quiet]);
    let resources = join.ctx.resources_mut().unwrap();
    resources.stream_subscription_factory = SubscriptionFactory::new(HashMap::new()).bind(&[
        (join.stream, join.stream_journal.clone()),
        (quiet, quiet_journal),
    ]);
    resources.stream_subscription_factory.reader_selection = ReaderSelectionPolicy::CanonicalMerge;
    resources.heartbeat = Some(HeartbeatHandle::unsampled(heartbeat.clone()));
    JoinAction::<FanoutHandler>::AllocateResources
        .execute_resources(resources)
        .await
        .expect("allocate the join's subscriptions");
    let enriching = to_end(plan(JoinReferenceMode::FiniteEof, None));

    join.order(1).await;
    let order_held = quiet_input_wait(&mut join, &enriching, &heartbeat).await;
    assert!(order_held > 0.0);
}

#[tokio::test]
async fn join_unmatched_row_publishes_duration() {
    let mut join = enriching_join(0).await;
    join.order(1).await;
    join.dispatch().await;
    let report = join
        .data_journal
        .read_causally_ordered()
        .await
        .unwrap()
        .into_iter()
        .find(|record| {
            matches!(
                record.payload,
                ChainPayload::FlowControl(FlowControlPayload::ConsumptionProgress { .. })
            )
        })
        .expect("the contract check reports progress");
    let packet = report.envelope.observability.clone().unwrap();
    assert!(packet.processing_time.is_none());
    assert_eq!(
        packet
            .runtime
            .unwrap()
            .timing
            .unwrap()
            .success
            .processing_time_count,
        1
    );
}

fn shape(action: &JoinAction<Handler>) -> String {
    match action {
        JoinAction::CatchUp(CatchUpAction::AuthorWatermarks { through, .. }) => {
            format!("watermarks through {}", through.0)
        }
        JoinAction::CatchUp(CatchUpAction::RecordBoundary { generation }) => {
            format!("boundary {}", generation.0)
        }
        JoinAction::PromoteHeld { side, generation } => {
            format!("promote {side:?} {}", generation.0)
        }
        JoinAction::ForwardControl(_) => "forward".to_string(),
        JoinAction::ReleaseInputs => "release".to_string(),
        JoinAction::EmitHydrationHeartbeat => "heartbeat".to_string(),
        JoinAction::RecordPhase(JoinPhaseFact::EnrichingEntered { generation, .. }) => {
            format!("enriching_entered {generation}")
        }
        JoinAction::RecordPhase(JoinPhaseFact::LiveEntered { generation, .. }) => {
            format!("live_entered {generation}")
        }
        JoinAction::AuthorEof { kind, .. } => format!("author_eof {kind:?}"),
        JoinAction::SendCompletion => "completion".to_string(),
        JoinAction::SendFailure { .. } => "failure".to_string(),
        JoinAction::Cleanup => "cleanup".to_string(),
        JoinAction::Host(SupervisorAction::RecordTransition(fact)) => {
            format!("record {:?}", fact.to_state)
        }
        JoinAction::Host(SupervisorAction::CloseMailbox) => "close_mailbox".to_string(),
        JoinAction::Host(SupervisorAction::SettlePublications) => "settle".to_string(),
        JoinAction::Host(SupervisorAction::Emit(event)) => format!("emit {}", event.variant_name()),
        other => format!("{other:?}"),
    }
}

fn witness(stage_key: &str) -> PhaseWitness {
    PhaseWitness {
        stage_key: StageKey::from(stage_key),
        stage_id: StageId::new(),
    }
}

fn then_live(
    catalog: Vec<PhaseWitness>,
    batch_stream: Vec<PhaseWitness>,
    live_stream: LiveStream,
) -> PhaseWitnesses {
    PhaseWitnesses {
        catalog,
        batch_stream,
        live_stream,
    }
}

fn plan(mode: JoinReferenceMode, witnesses: Option<&PhaseWitnesses>) -> JoinPlan {
    JoinPlan::new(mode, witnesses, LiveReads::Preference)
}

fn reading(plan: JoinPlan) -> JoinReading {
    JoinReading::new(plan)
}

fn hydrating(plan: JoinPlan) -> JoinState {
    JoinState::Hydrating(JoinHold::new(reading(plan)))
}

fn holding(plan: JoinPlan) -> JoinState {
    JoinState::Enriching(JoinEnrichment::Holding(JoinHold::new(reading(plan))))
}

fn to_end(plan: JoinPlan) -> JoinState {
    JoinState::Enriching(JoinEnrichment::ToEnd(reading(plan)))
}

fn live(plan: JoinPlan) -> JoinState {
    JoinState::Live(JoinLive {
        reading: reading(plan),
        reads: plan.live_reads().expect("a plan with a live phase"),
    })
}

fn clock_of(author: StageId) -> VectorClock {
    let mut clock = VectorClock::new();
    clock.clocks.insert(coordinate(&author.to_string()), 7);
    clock
}

fn eof(author: StageId, kind: EofKind, ends_reads: bool, frontier: ReaderFrontier) -> EofRead {
    let mut event = ChainEventFactory::eof_event_with_kind(WriterId::from(author), kind);
    if let ChainPayload::FlowControl(FlowControlPayload::Eof { vector_clock, .. }) =
        &mut event.payload
    {
        *vector_clock = Some(clock_of(author));
    }
    let record = committed_input(JournalWriterId::new(), event);
    EofRead {
        envelope: Arc::new(DeliveredRecord::from(record)),
        ends_reads,
        side_worst: Some(kind),
        side_cause: Some(EofCause::Input),
        frontier,
        generation: frontier.highest(),
        ended_by: Some(StageKey::from("upstream")),
    }
}

fn not_crossing() -> ReaderFrontier {
    open_at(0, 0)
}

fn watermark(generation: u64) -> JoinEvent {
    JoinEvent::WatermarkRead(WatermarkRead {
        generation: ReaderGeneration(generation),
        frontier: caught_up_through(generation),
    })
}

fn draining(state: &JoinState) -> &JoinDrain {
    match state {
        JoinState::Draining(drain) => drain,
        other => panic!("expected the join to drain, found {other:?}"),
    }
}

fn reading_of(state: &JoinState) -> &JoinReading {
    state
        .reading()
        .unwrap_or_else(|| panic!("expected a reading state, found {state:?}"))
}

fn witnessed_of(state: &JoinState) -> &BTreeMap<StageKey, EofKind> {
    match state {
        JoinState::Hydrating(hold) | JoinState::Enriching(JoinEnrichment::Holding(hold)) => {
            &hold.witnessed
        }
        other => panic!("expected a holding state, found {other:?}"),
    }
}

#[tokio::test]
async fn each_plan_opens_on_its_first_phase() {
    let batch = then_live(
        vec![witness("prices")],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let live_only = then_live(vec![witness("prices")], Vec::new(), LiveStream::Present);
    let batch_only = then_live(
        vec![witness("prices")],
        vec![witness("orders")],
        LiveStream::Absent,
    );
    for (plan, opens) in [
        (plan(JoinReferenceMode::Live, None), "Live"),
        (plan(JoinReferenceMode::FiniteEof, None), "Hydrating"),
        (
            plan(JoinReferenceMode::FiniteThenLive, Some(&batch)),
            "Hydrating",
        ),
        (
            plan(JoinReferenceMode::FiniteThenLive, Some(&live_only)),
            "Hydrating",
        ),
        (
            plan(JoinReferenceMode::FiniteThenLive, Some(&batch_only)),
            "Hydrating",
        ),
    ] {
        let mut join = Join::new(JoinState::Starting(plan), None, Vec::new());
        assert_eq!(
            join.send(JoinEvent::ActivationCompleted).await,
            [format!("record {opens}")]
        );
        assert_eq!(join.state().variant_name(), opens, "{plan:?}");
        assert_eq!(reading_of(join.state()).plan, plan);
    }
}

#[tokio::test]
async fn hydration_completes_when_every_catalog_witness_ends_naturally_in_either_order() {
    let (a, b) = (witness("prices_a"), witness("prices_b"));
    let witnesses = then_live(
        vec![a.clone(), b.clone()],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    for (first, last) in [(&a, &b), (&b, &a)] {
        let mut join = Join::new(hydrating(plan), Some(witnesses.clone()), Vec::new());
        let held = join
            .send(JoinEvent::ReferenceEofRead(eof(
                first.stage_id,
                EofKind::Natural,
                false,
                not_crossing(),
            )))
            .await;
        assert_eq!(held, ["forward"]);
        assert_eq!(join.state().variant_name(), "Hydrating");
        assert_eq!(
            witnessed_of(join.state()).get(&first.stage_key).copied(),
            Some(EofKind::Natural)
        );

        let completed = join
            .send(JoinEvent::ReferenceEofRead(eof(
                last.stage_id,
                EofKind::Natural,
                true,
                not_crossing(),
            )))
            .await;
        assert_eq!(
            completed,
            [
                "record Enriching",
                "forward",
                "heartbeat",
                "enriching_entered 0"
            ]
        );
        assert!(matches!(
            join.state(),
            JoinState::Enriching(JoinEnrichment::Holding(_))
        ));
        assert!(witnessed_of(join.state()).is_empty());
    }
}

#[tokio::test]
async fn a_plan_with_no_batch_stream_goes_from_hydrating_straight_to_live() {
    let prices = witness("prices");
    let witnesses = then_live(vec![prices.clone()], Vec::new(), LiveStream::Present);
    let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    let mut join = Join::new(hydrating(plan), Some(witnesses), Vec::new());
    let actions = join
        .send(JoinEvent::ReferenceEofRead(eof(
            prices.stage_id,
            EofKind::Natural,
            true,
            not_crossing(),
        )))
        .await;
    assert_eq!(
        actions,
        ["record Live", "forward", "heartbeat", "live_entered 0"]
    );
    assert_eq!(join.state().variant_name(), "Live");
}

#[tokio::test]
async fn a_hydration_left_open_drains_at_flush_with_no_clock() {
    let prices = witness("prices");
    let witnesses = then_live(
        vec![prices.clone()],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    let mut join = Join::new(hydrating(plan), Some(witnesses), Vec::new());
    let actions = join
        .send(JoinEvent::ReferenceEofRead(eof(
            prices.stage_id,
            EofKind::Poison,
            true,
            not_crossing(),
        )))
        .await;
    assert_eq!(
        actions,
        ["record Draining", "forward", "heartbeat", "release"]
    );
    let drain = draining(join.state());
    assert_eq!(drain.step, DrainStep::Flush);
    assert_eq!(drain.worst_eof, Some(EofKind::Poison));
    assert_eq!(drain.clock, None);
}

#[tokio::test]
async fn join_left_open_stream_stop_omitted() {
    for cause in [EofCause::Input, EofCause::Stop] {
        let prices = witness("prices");
        let witnesses = then_live(
            vec![prices.clone()],
            vec![witness("orders")],
            LiveStream::Present,
        );
        let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
        let mut join = Join::new(hydrating(plan), Some(witnesses), Vec::new());
        let mut end = eof(prices.stage_id, EofKind::Poison, true, not_crossing());
        end.side_cause = Some(cause);
        join.send(JoinEvent::ReferenceEofRead(end)).await;
        assert_eq!(draining(join.state()).worst_cause, Some(cause));
    }
}

#[tokio::test]
async fn a_holding_batch_goes_live_on_its_witnesses_and_drains_when_left_open() {
    let orders = witness("orders");
    let witnesses = then_live(
        vec![witness("prices")],
        vec![orders.clone()],
        LiveStream::Present,
    );
    let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));

    let mut join = Join::new(holding(plan), Some(witnesses.clone()), Vec::new());
    let actions = join
        .send(JoinEvent::StreamEofRead(eof(
            orders.stage_id,
            EofKind::Natural,
            false,
            not_crossing(),
        )))
        .await;
    assert_eq!(actions, ["record Live", "forward", "live_entered 0"]);
    assert_eq!(join.state().variant_name(), "Live");

    let mut join = Join::new(holding(plan), Some(witnesses), Vec::new());
    let actions = join
        .send(JoinEvent::StreamEofRead(eof(
            orders.stage_id,
            EofKind::Poison,
            true,
            not_crossing(),
        )))
        .await;
    assert_eq!(actions, ["record Draining", "forward", "release"]);
    let drain = draining(join.state());
    assert_eq!(drain.step, DrainStep::Flush);
    assert_eq!(drain.clock, Some(clock_of(orders.stage_id)));
}

#[tokio::test]
async fn a_batch_with_no_live_phase_drains_at_finalize_when_its_stream_ends() {
    let orders = witness("orders");
    let witnesses = then_live(
        vec![witness("prices")],
        vec![orders.clone()],
        LiveStream::Absent,
    );
    let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));

    let mut join = Join::new(holding(plan), Some(witnesses.clone()), Vec::new());
    let ended = eof(orders.stage_id, EofKind::Natural, true, not_crossing());
    let final_eof = ended.envelope.clone();
    let actions = join.send(JoinEvent::StreamEofRead(ended)).await;
    assert_eq!(actions, ["record Draining", "forward", "release"]);
    let drain = draining(join.state());
    assert_eq!(drain.step, DrainStep::Finalize { final_eof });
    assert_eq!(drain.worst_eof, Some(EofKind::Natural));
    assert_eq!(drain.clock, Some(clock_of(orders.stage_id)));

    let mut join = Join::new(holding(plan), Some(witnesses), Vec::new());
    let actions = join
        .send(JoinEvent::StreamEofRead(eof(
            orders.stage_id,
            EofKind::Natural,
            false,
            not_crossing(),
        )))
        .await;
    assert_eq!(actions[..2], ["record Failing", "failure"]);
    match join.state() {
        JoinState::Failing(cause) => assert_eq!(
            cause,
            "join 'posted' completed its batch on an EOF that did not end its stream"
        ),
        other => panic!("the join must fail closed, found {other:?}"),
    }
}

#[tokio::test]
async fn a_finite_eof_batch_reads_its_stream_to_the_end_then_finalizes() {
    let plan = plan(JoinReferenceMode::FiniteEof, None);
    let orders = StageId::new();
    let mut join = Join::new(to_end(plan), None, Vec::new());

    let actions = join
        .send(JoinEvent::StreamEofRead(eof(
            orders,
            EofKind::Natural,
            false,
            not_crossing(),
        )))
        .await;
    assert_eq!(actions, ["forward"]);
    assert!(matches!(
        join.state(),
        JoinState::Enriching(JoinEnrichment::ToEnd(_))
    ));

    let ended = eof(orders, EofKind::Natural, true, not_crossing());
    let final_eof = ended.envelope.clone();
    assert_eq!(
        join.send(JoinEvent::StreamEofRead(ended)).await,
        ["record Draining", "forward", "release"]
    );
    let drain = draining(join.state());
    assert_eq!(drain.step, DrainStep::Finalize { final_eof });
    assert_eq!(drain.clock, Some(clock_of(orders)));
}

#[tokio::test]
async fn live_ends_only_on_the_stream_eof_that_ends_its_reads() {
    let plan = plan(JoinReferenceMode::Live, None);
    let (prices, orders) = (StageId::new(), StageId::new());
    let mut join = Join::new(live(plan), None, Vec::new());

    for event in [
        JoinEvent::ReferenceEofRead(eof(prices, EofKind::Poison, true, not_crossing())),
        JoinEvent::StreamEofRead(eof(orders, EofKind::Natural, false, not_crossing())),
    ] {
        assert_eq!(join.send(event).await, ["forward"]);
        assert_eq!(join.state().variant_name(), "Live");
    }
    assert_eq!(reading_of(join.state()).worst_eof, Some(EofKind::Poison));

    let ended = eof(orders, EofKind::Natural, true, not_crossing());
    let final_eof = ended.envelope.clone();
    assert_eq!(
        join.send(JoinEvent::StreamEofRead(ended)).await,
        ["record Draining", "forward", "release"]
    );
    let drain = draining(join.state());
    assert_eq!(drain.step, DrainStep::Finalize { final_eof });
    assert_eq!(drain.worst_eof, Some(EofKind::Poison));
    assert_eq!(drain.clock, Some(clock_of(orders)));
}

#[tokio::test]
async fn the_drain_runs_its_steps_in_order() {
    let orders = StageId::new();
    let final_eof = eof(orders, EofKind::Natural, true, not_crossing()).envelope;
    let drain = JoinDrain {
        step: DrainStep::Finalize {
            final_eof: final_eof.clone(),
        },
        worst_eof: Some(EofKind::Poison),
        worst_cause: None,
        clock: Some(clock_of(orders)),
    };
    let mut join = Join::new(JoinState::Draining(drain), None, Vec::new());

    assert!(join.send(JoinEvent::DrainStepEnded).await.is_empty());
    assert_eq!(draining(join.state()).step, DrainStep::Flush);

    let actions = join.send(JoinEvent::DrainComplete).await;
    assert_eq!(
        actions,
        [
            "record Finalizing",
            "author_eof Poison",
            "completion",
            "cleanup",
            "close_mailbox",
            "settle",
            "emit FinalizationCompleted",
        ]
    );
    assert_eq!(join.state().variant_name(), "Finalizing");

    let early = JoinDrain {
        step: DrainStep::Finalize { final_eof },
        worst_eof: None,
        worst_cause: None,
        clock: None,
    };
    let mut join = Join::new(JoinState::Draining(early), None, Vec::new());
    assert_eq!(
        join.send(JoinEvent::DrainComplete).await[..2],
        ["record Failing", "failure"]
    );
    assert_eq!(join.state().variant_name(), "Failing");

    let flushed = JoinDrain {
        step: DrainStep::Flush,
        worst_eof: None,
        worst_cause: None,
        clock: None,
    };
    let mut join = Join::new(JoinState::Draining(flushed), None, Vec::new());
    assert_eq!(
        join.send(JoinEvent::DrainStepEnded).await[..2],
        ["record Failing", "failure"]
    );
    assert_eq!(join.state().variant_name(), "Failing");
}

#[tokio::test]
async fn the_join_authors_its_eof_with_the_clock_of_the_eof_that_ended_its_reading() {
    let plan = plan(JoinReferenceMode::Live, None);
    let orders = StageId::new();
    let mut join = Join::new(live(plan), None, Vec::new());
    join.send(JoinEvent::StreamEofRead(eof(
        orders,
        EofKind::Natural,
        true,
        not_crossing(),
    )))
    .await;
    join.send(JoinEvent::DrainStepEnded).await;
    let actions = join
        .machine
        .handle(JoinEvent::DrainComplete, &mut join.ctx)
        .await
        .expect("the join drains");
    match &actions[1] {
        JoinAction::AuthorEof { kind, cause, clock } => {
            assert_eq!(*kind, EofKind::Natural);
            assert_eq!(*cause, EofCause::Input);
            assert_eq!(clock.as_ref(), Some(&clock_of(orders)));
        }
        other => panic!("the join authors its EOF after its record, found {other:?}"),
    }
}

#[tokio::test]
async fn each_crossing_promotes_only_what_its_state_holds() {
    let witnesses = then_live(
        vec![witness("prices")],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let then_live_plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    for (state, promoted) in [
        (hydrating(then_live_plan), Some("promote Stream 1")),
        (holding(then_live_plan), Some("promote Reference 1")),
        (to_end(plan(JoinReferenceMode::FiniteEof, None)), None),
        (live(then_live_plan), None),
    ] {
        let name = state.variant_name().to_string();
        let mut join = Join::new(state, Some(witnesses.clone()), Vec::new());
        let mut expected = vec!["watermarks through 1", "boundary 1"];
        expected.extend(promoted);
        assert_eq!(join.send(watermark(1)).await, expected, "{name}");
        assert_eq!(join.state().variant_name(), name);
        assert_eq!(
            reading_of(join.state()).catch_up,
            CatchUpState::Reconstructing {
                crossed: ReaderGeneration(1)
            }
        );
        assert!(join.send(watermark(1)).await.is_empty(), "{name}");
    }
}

#[tokio::test]
async fn an_unreached_frontier_crosses_nothing() {
    let mut join = Join::new(
        hydrating(plan(JoinReferenceMode::FiniteEof, None)),
        None,
        Vec::new(),
    );
    let actions = join
        .send(JoinEvent::WatermarkRead(WatermarkRead {
            generation: ReaderGeneration(1),
            frontier: open_at(0, 1),
        }))
        .await;
    assert!(actions.is_empty());
    assert_eq!(reading_of(join.state()).catch_up, CatchUpState::default());
}

#[tokio::test]
async fn a_stream_eof_that_completes_a_crossing_forwards_after_it_and_drains() {
    let plan = plan(JoinReferenceMode::Live, None);
    let orders = StageId::new();
    let mut join = Join::new(live(plan), None, Vec::new());
    let actions = join
        .send(JoinEvent::StreamEofRead(eof(
            orders,
            EofKind::Natural,
            true,
            caught_up_through(1),
        )))
        .await;
    assert_eq!(
        actions,
        [
            "record Draining",
            "watermarks through 1",
            "boundary 1",
            "forward",
            "release"
        ]
    );
    assert_eq!(join.state().variant_name(), "Draining");
}

#[tokio::test]
async fn a_hold_eof_that_completes_a_crossing_promotes_before_the_forward() {
    let prices = witness("prices");
    let witnesses = then_live(
        vec![prices.clone()],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    let mut join = Join::new(hydrating(plan), Some(witnesses), Vec::new());
    let actions = join
        .send(JoinEvent::ReferenceEofRead(eof(
            prices.stage_id,
            EofKind::Natural,
            true,
            caught_up_through(1),
        )))
        .await;
    assert_eq!(
        actions,
        [
            "record Enriching",
            "watermarks through 1",
            "boundary 1",
            "promote Stream 1",
            "forward",
            "heartbeat",
            "enriching_entered 1",
        ]
    );
}

#[tokio::test]
async fn a_join_crossing_fails_when_its_archive_entered_a_later_phase() {
    let witnesses = then_live(
        vec![witness("prices")],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    let archived = vec![JoinPhaseFact::LiveEntered {
        generation: 0,
        ended_by: Vec::new(),
    }];

    let mut join = Join::new(holding(plan), Some(witnesses.clone()), archived.clone());
    let actions = join.send(watermark(1)).await;
    assert!(
        actions
            .iter()
            .all(|action| !action.starts_with("watermarks")),
        "{actions:?}"
    );
    match join.state() {
        JoinState::Failing(cause) => {
            assert!(
                cause.contains("its archive had already entered live"),
                "{cause}"
            );
        }
        other => panic!("a join behind its archived phase must fail: {other:?}"),
    }
    assert!(join.journal.markers().is_empty());

    let mut caught_up = Join::new(live(plan), Some(witnesses), archived);
    caught_up.send_and_run_catch_up(watermark(1)).await;
    assert_eq!(caught_up.state().variant_name(), "Live");
    assert_eq!(caught_up.journal.markers(), vec![1]);
}

#[tokio::test]
async fn ready_leaves_each_reading_state_as_it_was() {
    let prices = witness("prices");
    let witnesses = then_live(
        vec![prices.clone()],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    let reading = JoinReading {
        plan,
        catch_up: CatchUpState::Reconstructing {
            crossed: ReaderGeneration(1),
        },
        worst_eof: Some(EofKind::Poison),
        worst_cause: None,
    };
    let hold = JoinHold {
        reading: reading.clone(),
        witnessed: Arc::new(BTreeMap::from([(prices.stage_key, EofKind::Natural)])),
    };
    for state in [
        JoinState::Hydrating(hold.clone()),
        JoinState::Enriching(JoinEnrichment::Holding(hold)),
        JoinState::Enriching(JoinEnrichment::ToEnd(reading.clone())),
        JoinState::Live(JoinLive {
            reading,
            reads: LiveReads::Preference,
        }),
    ] {
        let mut join = Join::new(state.clone(), Some(witnesses.clone()), Vec::new());
        assert!(join.send(JoinEvent::Ready).await.is_empty());
        assert_eq!(join.state(), &state);
    }
}

#[tokio::test]
async fn a_promotion_without_its_held_subscription_fails() {
    let plan = plan(JoinReferenceMode::FiniteEof, None);
    for (side, input) in [
        (JoinSubscriptionSide::Reference, "catalog"),
        (JoinSubscriptionSide::Stream, "stream"),
    ] {
        let mut join = Join::new(hydrating(plan), None, Vec::new());
        let error = JoinAction::<Handler>::PromoteHeld {
            side,
            generation: ReaderGeneration(1),
        }
        .execute(&mut join.ctx)
        .await
        .unwrap_err();
        let expected = format!("join 'posted' has no {input} subscription to promote");
        assert!(
            matches!(&error, FsmError::HandlerError(detail) if *detail == expected),
            "{error:?}"
        );
    }
}

#[test]
fn every_join_state_keeps_its_name() {
    let plan = plan(JoinReferenceMode::FiniteEof, None);
    let drain = JoinDrain {
        step: DrainStep::Flush,
        worst_eof: None,
        worst_cause: None,
        clock: None,
    };
    let names: Vec<_> = [
        JoinState::Created(plan),
        JoinState::Initializing(plan),
        JoinState::Initialized(plan),
        JoinState::Starting(plan),
        hydrating(plan),
        holding(plan),
        to_end(plan),
        JoinState::Live(JoinLive {
            reading: reading(plan),
            reads: LiveReads::Preference,
        }),
        JoinState::Draining(drain),
        JoinState::Finalizing,
        JoinState::Drained,
        JoinState::Failing(String::new()),
        JoinState::Failed(String::new()),
        JoinState::Cancelling(String::new()),
        JoinState::Cancelled(String::new()),
    ]
    .iter()
    .map(|state| state.variant_name().to_string())
    .collect();
    assert_eq!(
        names,
        [
            "Created",
            "Initializing",
            "Initialized",
            "Starting",
            "Hydrating",
            "Enriching",
            "Enriching",
            "Live",
            "Draining",
            "Finalizing",
            "Drained",
            "Failing",
            "Failed",
            "Cancelling",
            "Cancelled",
        ]
    );
}

#[test]
fn a_plan_without_a_live_phase_has_no_live_read_policy() {
    let batch = then_live(
        vec![witness("prices")],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let live_only = then_live(vec![witness("prices")], Vec::new(), LiveStream::Present);
    let batch_only = then_live(
        vec![witness("prices")],
        vec![witness("orders")],
        LiveStream::Absent,
    );
    for (plan, reads) in [
        (
            plan(JoinReferenceMode::FiniteThenLive, Some(&batch)),
            Some(LiveReads::Preference),
        ),
        (
            plan(JoinReferenceMode::FiniteThenLive, Some(&live_only)),
            Some(LiveReads::Preference),
        ),
        (
            plan(JoinReferenceMode::FiniteThenLive, Some(&batch_only)),
            None,
        ),
        (plan(JoinReferenceMode::FiniteEof, None), None),
        (
            JoinPlan::new(JoinReferenceMode::Live, None, LiveReads::Recorded),
            Some(LiveReads::Recorded),
        ),
    ] {
        assert_eq!(plan.live_reads(), reads, "{plan:?}");
    }
}

async fn hydrate(
    prices: &PhaseWitness,
    mode: JoinReferenceMode,
    witnesses: Option<PhaseWitnesses>,
) -> (JoinPlan, Vec<String>, JoinState) {
    let plan = JoinPlan::new(mode, witnesses.as_ref(), LiveReads::Canonical);
    let mut join = Join::new(hydrating(plan), witnesses, Vec::new());
    let actions = join
        .send(JoinEvent::ReferenceEofRead(eof(
            prices.stage_id,
            EofKind::Natural,
            true,
            not_crossing(),
        )))
        .await;
    (plan, actions, join.state().clone())
}

fn loaded(plan: JoinPlan) -> JoinReading {
    JoinReading {
        worst_eof: Some(EofKind::Natural),
        worst_cause: Some(EofCause::Input),
        ..JoinReading::new(plan)
    }
}

#[tokio::test]
async fn each_plan_hydrates_into_the_phase_it_names() {
    let prices = witness("prices");
    let batch = then_live(
        vec![prices.clone()],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let batch_only = then_live(
        vec![prices.clone()],
        vec![witness("orders")],
        LiveStream::Absent,
    );
    let live_only = then_live(vec![prices.clone()], Vec::new(), LiveStream::Present);

    let (plan, actions, state) = hydrate(&prices, JoinReferenceMode::FiniteEof, None).await;
    assert_eq!(
        actions,
        [
            "record Enriching",
            "forward",
            "heartbeat",
            "enriching_entered 0"
        ]
    );
    assert_eq!(
        state,
        JoinState::Enriching(JoinEnrichment::ToEnd(loaded(plan)))
    );

    for witnesses in [batch, batch_only] {
        let (plan, actions, state) =
            hydrate(&prices, JoinReferenceMode::FiniteThenLive, Some(witnesses)).await;
        assert_eq!(
            actions,
            [
                "record Enriching",
                "forward",
                "heartbeat",
                "enriching_entered 0"
            ]
        );
        assert_eq!(
            state,
            JoinState::Enriching(JoinEnrichment::Holding(JoinHold::new(loaded(plan))))
        );
    }

    let (plan, actions, state) =
        hydrate(&prices, JoinReferenceMode::FiniteThenLive, Some(live_only)).await;
    assert_eq!(
        actions,
        ["record Live", "forward", "heartbeat", "live_entered 0"]
    );
    assert_eq!(
        state,
        JoinState::Live(JoinLive {
            reading: loaded(plan),
            reads: LiveReads::Canonical,
        })
    );
}

#[tokio::test]
async fn live_reads_by_the_policy_its_plan_was_built_with() {
    let opened = JoinPlan::new(JoinReferenceMode::Live, None, LiveReads::Recorded);
    let mut join = Join::new(JoinState::Starting(opened), None, Vec::new());
    join.send(JoinEvent::ActivationCompleted).await;
    assert!(
        matches!(
            join.state(),
            JoinState::Live(JoinLive {
                reads: LiveReads::Recorded,
                ..
            })
        ),
        "{:?}",
        join.state()
    );

    let orders = witness("orders");
    let witnesses = then_live(
        vec![witness("prices")],
        vec![orders.clone()],
        LiveStream::Present,
    );
    let batch = JoinPlan::new(
        JoinReferenceMode::FiniteThenLive,
        Some(&witnesses),
        LiveReads::Canonical,
    );
    let mut join = Join::new(holding(batch), Some(witnesses), Vec::new());
    join.send(JoinEvent::StreamEofRead(eof(
        orders.stage_id,
        EofKind::Natural,
        false,
        not_crossing(),
    )))
    .await;
    assert!(
        matches!(
            join.state(),
            JoinState::Live(JoinLive {
                reads: LiveReads::Canonical,
                ..
            })
        ),
        "{:?}",
        join.state()
    );
}

async fn transition_facts(join: &mut Join, events: Vec<JoinEvent>) -> Vec<(N, V, N)> {
    let mut facts = Vec::new();
    for event in events {
        let actions = join
            .machine
            .handle(event, &mut join.ctx)
            .await
            .expect("the join machine handles the fact");
        facts.extend(actions.iter().filter_map(|action| match action {
            JoinAction::Host(SupervisorAction::RecordTransition(fact)) => {
                Some((fact.from_state, fact.event, fact.to_state))
            }
            _ => None,
        }));
    }
    facts
}

#[tokio::test]
async fn join_transitions_write_ordered_facts() {
    use crate::stages::common::stage_handle::FORCE_SHUTDOWN_MESSAGE;
    let (prices, orders) = (witness("prices"), witness("orders"));
    let witnesses = then_live(
        vec![prices.clone()],
        vec![orders.clone()],
        LiveStream::Present,
    );
    let batch = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    let mut live_join = Join::new(
        JoinState::Created(plan(JoinReferenceMode::Live, None)),
        None,
        Vec::new(),
    );
    let mut facts = transition_facts(
        &mut live_join,
        vec![
            JoinEvent::Initialize,
            JoinEvent::InitializationCompleted,
            JoinEvent::Ready,
            JoinEvent::ActivationCompleted,
            JoinEvent::StreamEofRead(eof(orders.stage_id, EofKind::Natural, true, not_crossing())),
            JoinEvent::DrainStepEnded,
            JoinEvent::DrainComplete,
            JoinEvent::FinalizationCompleted,
        ],
    )
    .await;
    assert_eq!(live_join.state().variant_name(), "Drained");
    let mut batch_join = Join::new(hydrating(batch), Some(witnesses), Vec::new());
    facts.extend(
        transition_facts(
            &mut batch_join,
            vec![
                JoinEvent::ReferenceEofRead(eof(
                    prices.stage_id,
                    EofKind::Natural,
                    true,
                    not_crossing(),
                )),
                JoinEvent::StreamEofRead(eof(
                    orders.stage_id,
                    EofKind::Natural,
                    false,
                    not_crossing(),
                )),
                JoinEvent::Error("lost".into()),
                JoinEvent::TerminationSettled,
            ],
        )
        .await,
    );
    let mut cancelled_join = Join::new(
        to_end(plan(JoinReferenceMode::FiniteEof, None)),
        None,
        Vec::new(),
    );
    facts.extend(
        transition_facts(
            &mut cancelled_join,
            vec![
                JoinEvent::Error(FORCE_SHUTDOWN_MESSAGE.into()),
                JoinEvent::Error(FORCE_SHUTDOWN_MESSAGE.into()),
                JoinEvent::Error("lost".into()),
                JoinEvent::TerminationSettled,
            ],
        )
        .await,
    );
    assert_eq!(
        facts,
        [
            (N::Created, V::Initialize, N::Initializing),
            (N::Initializing, V::InitializationCompleted, N::Initialized),
            (N::Initialized, V::Ready, N::Starting),
            (N::Starting, V::ActivationCompleted, N::Live),
            (N::Live, V::StreamEofRead, N::Draining),
            (N::Draining, V::DrainComplete, N::Finalizing),
            (N::Hydrating, V::ReferenceEofRead, N::Enriching),
            (N::Enriching, V::StreamEofRead, N::Live),
            (N::Live, V::Error, N::Failing),
            (N::Enriching, V::Error, N::Cancelling),
        ]
    );
}

#[tokio::test]
async fn join_watermark_crossing_omits_fact() {
    let witnesses = then_live(
        vec![witness("prices")],
        vec![witness("orders")],
        LiveStream::Present,
    );
    let then_live_plan = plan(JoinReferenceMode::FiniteThenLive, Some(&witnesses));
    for state in [
        hydrating(then_live_plan),
        holding(then_live_plan),
        to_end(plan(JoinReferenceMode::FiniteEof, None)),
        live(then_live_plan),
    ] {
        let mut join = Join::new(state, Some(witnesses.clone()), Vec::new());
        assert!(transition_facts(&mut join, vec![watermark(1)])
            .await
            .is_empty());
        assert!(matches!(
            reading_of(join.state()).catch_up,
            CatchUpState::Reconstructing { .. }
        ));
    }
}
