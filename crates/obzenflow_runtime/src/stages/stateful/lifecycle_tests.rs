// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use obzenflow_core::event::observability::StageActivity;
use obzenflow_core::event::payloads::execution_payload::{ExecutionPayload, StageLifecycleFact};
use obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload;
use obzenflow_core::event::payloads::supervisor_transition::{
    SupervisorEventName as V, SupervisorStateName as N,
};
use obzenflow_core::event::types::SeqNo;
use obzenflow_core::event::{ChainEventFactory, ChainPayload};
use obzenflow_core::journal::journal_owner::JournalOwner;
use obzenflow_core::journal::Journal;
use obzenflow_core::{ChainEvent, FlowId, StageId, SystemId, TypedPayload, WriterId};
use obzenflow_fsm::StateVariant;
use serde::{Deserialize, Serialize};

use super::builder::StatefulBuilder;
use super::config::StatefulConfig;
use super::fsm::{StatefulEvent, StatefulState};
use super::handle::{StatefulHandle, StatefulHandleExt};
use crate::backpressure::BackpressurePlan;
use crate::commands::AnswersEffect;
use crate::effects::{Call, EffectError};
use crate::id_conversions::StageIdExt;
use crate::messaging::upstream_subscription::ReaderSelectionPolicy;
use crate::metrics::instrumentation::StageInstrumentation;
use crate::stages::common::handlers::{
    StatefulEmission, TypedStatefulHandler, TypedStatefulHandlerAdapter,
};
use crate::stages::common::heartbeat::LivenessSnapshots;
use crate::stages::common::stage_handle::FORCE_SHUTDOWN_MESSAGE;
use crate::stages::common::stage_lifecycle::{LifecycleExit, StageMilestone};
use crate::stages::resources_builder::{
    StageResources, StageResourcesBuilder, SubscriptionFactory,
};
use crate::stages::source::finite::fsm::tests::TestJournal;
use crate::supervised_base::{SupervisorBuilder, SupervisorHandle};
use crate::systems::Port;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Reading {
    value: u64,
}

impl TypedPayload for Reading {
    const EVENT_TYPE: &'static str = "stateful_lifecycle.reading";
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Total {
    value: u64,
}

impl TypedPayload for Total {
    const EVENT_TYPE: &'static str = "stateful_lifecycle.total";
}

#[derive(Clone, Debug)]
struct Totals;

impl TypedStatefulHandler for Totals {
    type State = u64;
    type Input = Reading;
    type Output = Total;

    fn initial_state(&self) -> u64 {
        0
    }

    fn accumulate(&self, total: &mut u64, reading: Reading) {
        *total += reading.value;
    }

    fn should_emit(&self, total: &u64) -> bool {
        *total > 0
    }

    fn emit(&self, total: &u64) -> StatefulEmission<Total> {
        StatefulEmission::ResetEpoch {
            outputs: vec![Total { value: *total }, Total { value: *total * 2 }],
        }
    }

    fn post_emit(&self, total: &mut u64) {
        *total = 0;
    }

    fn drain(&self, _: &u64) -> Vec<Total> {
        Vec::new()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Row {
    Output,
    Transition(N, V, N),
}

#[derive(Clone, Debug, Serialize)]
struct Audit;

struct AuditLog;

#[obzenflow_runtime::effects::port]
impl AuditLog {
    #[effect(type = "stateful_lifecycle.audit", exactly_once, records = reply)]
    fn call(&self, _: &Audit) -> Result<(), EffectError> {
        Ok(())
    }
}

struct Fixture {
    handle: StatefulHandle<TypedStatefulHandlerAdapter<Totals>>,
    instrumentation: Arc<StageInstrumentation>,
    heartbeats: LivenessSnapshots,
    stage: StageId,
    input: StageId,
    input_journal: Arc<dyn Journal<ChainEvent>>,
    written: AtomicU64,
    data: Arc<TestJournal<ChainEvent>>,
}

impl Fixture {
    async fn new(window: Option<NonZeroU64>) -> Self {
        Self::with(window, |_| {}).await
    }

    async fn with(window: Option<NonZeroU64>, adjust: impl FnOnce(&mut StageResources)) -> Self {
        let mut topology = obzenflow_topology::TopologyBuilder::new();
        let input = StageId::from_topology_id(topology.add_stage(Some("input".into())));
        let stage = StageId::from_topology_id(topology.add_stage(Some("total".into())));
        let output = StageId::from_topology_id(topology.add_stage(Some("output".into())));
        let plan = match window {
            Some(window) => BackpressurePlan::disabled().with_stage_enforced(
                stage,
                window,
                Duration::from_secs(30),
            ),
            None => BackpressurePlan::disabled(),
        };
        let journal = |owner: StageId| {
            Arc::new(TestJournal::<ChainEvent>::new(JournalOwner::stage(owner)))
                as Arc<dyn Journal<ChainEvent>>
        };
        let data = Arc::new(TestJournal::<ChainEvent>::new(JournalOwner::stage(stage)));
        let mut resources = StageResourcesBuilder::new(
            FlowId::new(),
            SystemId::new(),
            Arc::new(topology.build_unchecked().unwrap()),
            Arc::new(TestJournal::new(JournalOwner::stage(stage))),
            HashMap::from([
                (input, journal(input)),
                (stage, data.clone() as Arc<dyn Journal<ChainEvent>>),
                (output, journal(output)),
            ]),
            HashMap::from([
                (input, journal(input)),
                (stage, journal(stage)),
                (output, journal(output)),
            ]),
        )
        .with_backpressure_plan(plan)
        .build()
        .await
        .unwrap();
        let input_journal = resources.take_stage_resources(input).unwrap().data_journal;
        let mut resources = resources.take_stage_resources(stage).unwrap();
        resources.effect_declarations =
            vec![AnswersEffect::<Call<Audit>>::declaration(&Port::to(AuditLog)).unwrap()];
        adjust(&mut resources);
        let heartbeats = resources.liveness_snapshots.clone();
        let instrumentation = Arc::new(StageInstrumentation::new());
        let handle = StatefulBuilder::new(
            TypedStatefulHandlerAdapter::new(Totals),
            StatefulConfig::new(stage, "total", "lifecycle", vec![input]),
            resources,
        )
        .with_instrumentation(instrumentation.clone())
        .build()
        .await
        .unwrap();
        Self {
            handle,
            instrumentation,
            heartbeats,
            stage,
            input,
            input_journal,
            written: AtomicU64::new(0),
            data,
        }
    }

    async fn start(&self) {
        self.handle.initialize().await.unwrap();
        self.handle
            .wait_for_milestone(StageMilestone::Initialized)
            .await
            .unwrap();
        self.handle.ready().await.unwrap();
        self.handle
            .wait_for_milestone(StageMilestone::Started)
            .await
            .unwrap();
    }

    async fn read(&self, value: u64) {
        self.input_journal
            .append(
                ChainEventFactory::data_event(
                    WriterId::from(self.input),
                    Reading::event_type_name(),
                    Reading::payload_schema_version(),
                    serde_json::json!({ "value": value }),
                ),
                Default::default(),
            )
            .await
            .unwrap();
        self.written.fetch_add(1, Ordering::SeqCst);
    }

    async fn end(&self) {
        let mut eof = ChainEventFactory::eof_event(WriterId::from(self.input), true);
        if let ChainPayload::FlowControl(FlowControlPayload::Eof {
            writer_id,
            writer_seq,
            ..
        }) = &mut eof.payload
        {
            *writer_id = Some(WriterId::from(self.input));
            *writer_seq = Some(SeqNo(self.written.load(Ordering::SeqCst)));
        }
        self.input_journal
            .append(eof, Default::default())
            .await
            .unwrap();
    }

    async fn rows(&self) -> Vec<Row> {
        self.data
            .read_causally_ordered()
            .await
            .unwrap()
            .iter()
            .filter_map(|record| match &record.payload {
                ChainPayload::Fact(_) => Some(Row::Output),
                ChainPayload::Execution(ExecutionPayload::SupervisorTransition(fact)) => {
                    assert_eq!(record.event_type(), "supervisor.stage.total.transitioned");
                    assert!(record.envelope.observability.is_some());
                    Some(Row::Transition(fact.from_state, fact.event, fact.to_state))
                }
                _ => None,
            })
            .collect()
    }

    async fn transitions(&self) -> Vec<(N, V, N)> {
        self.rows()
            .await
            .into_iter()
            .filter_map(|row| match row {
                Row::Transition(from, event, to) => Some((from, event, to)),
                Row::Output => None,
            })
            .collect()
    }
}

fn lifecycle(event: &ChainEvent, fact: fn(&StageLifecycleFact) -> bool) -> bool {
    matches!(
        &event.payload,
        ChainPayload::Execution(ExecutionPayload::StageLifecycle(lifecycle)) if fact(lifecycle)
    )
}

#[tokio::test]
async fn emission_facts_per_input_bracket_outputs() {
    let fixture = Fixture::new(None).await;
    fixture.read(3).await;
    fixture.read(4).await;
    fixture.end().await;
    fixture.start().await;
    tokio::time::timeout(Duration::from_secs(3), fixture.handle.wait_for_completion())
        .await
        .expect("the stage drains")
        .unwrap();
    let emitted = Row::Transition(N::Accumulating, V::ShouldEmit, N::Emitting);
    let accepted = Row::Transition(N::Emitting, V::EmitComplete, N::Accumulating);
    let emissions: Vec<Row> = fixture
        .rows()
        .await
        .into_iter()
        .filter(|row| {
            matches!(row, Row::Output)
                || matches!(row, Row::Transition(from, _, to) if *from == N::Emitting || *to == N::Emitting)
        })
        .collect();
    assert_eq!(
        emissions,
        [
            emitted,
            Row::Output,
            Row::Output,
            accepted,
            emitted,
            Row::Output,
            Row::Output,
            accepted,
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn stateful_held_record_reports_wait() {
    let quiet = StageId::new();
    let fixture = Fixture::with(None, |resources| {
        let mut journals = resources.upstream_journals.clone();
        journals.push((
            quiet,
            Arc::new(TestJournal::new(JournalOwner::stage(quiet))),
        ));
        let mut inputs = SubscriptionFactory::new(HashMap::new()).bind(&journals);
        inputs.reader_selection = ReaderSelectionPolicy::CanonicalMerge;
        resources.upstream_subscription_factory = inputs;
    })
    .await;
    let waits = || {
        fixture
            .heartbeats
            .get(fixture.stage)
            .map(|tick| matches!(tick.activity, StageActivity::WaitingOnQuietInput { .. }))
    };
    fixture.start().await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(waits(), Some(false), "both inputs are idle");

    fixture.read(3).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(waits(), Some(true), "one input holds a record");
}

#[tokio::test]
async fn stateful_build_binds_unit_calls() {
    let fixture = Fixture::new(None).await;
    assert!(fixture
        .instrumentation
        .call_counter("stateful_lifecycle.audit")
        .is_some());
}

#[tokio::test(start_paused = true)]
async fn stalled_emission_latest_fact_enters_emitting() {
    let fixture = Fixture::new(NonZeroU64::new(1)).await;
    fixture.read(3).await;
    fixture.start().await;
    assert!(
        tokio::time::timeout(Duration::from_secs(1), fixture.handle.wait_for_completion())
            .await
            .is_err(),
        "the stage waits for credit"
    );
    let rows = fixture.rows().await;
    assert_eq!(rows.iter().filter(|row| **row == Row::Output).count(), 1);
    assert_eq!(
        fixture.transitions().await.last(),
        Some(&(N::Accumulating, V::ShouldEmit, N::Emitting))
    );
    assert!(matches!(
        fixture.handle.current_state(),
        StatefulState::Emitting
    ));
}

#[tokio::test]
async fn repeated_cancel_mid_plan_exits_cancelled() {
    let fixture = Fixture::new(None).await;
    let (cancelling, release) = fixture.data.block_matching_append(|event| {
        lifecycle(event, |fact| {
            matches!(fact, StageLifecycleFact::Cancelled { .. })
        })
    });
    fixture.start().await;
    fixture
        .handle
        .send_event(StatefulEvent::Error(FORCE_SHUTDOWN_MESSAGE.into()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), cancelling.notified())
        .await
        .expect("the stage publishes its cancellation");
    fixture
        .handle
        .send_event(StatefulEvent::Error(FORCE_SHUTDOWN_MESSAGE.into()))
        .await
        .unwrap();
    release.notify_one();
    let exit = tokio::time::timeout(Duration::from_secs(3), fixture.handle.wait_for_stage_exit())
        .await
        .expect("the stage settles");
    assert!(matches!(exit, LifecycleExit::Cancelled { .. }), "{exit:?}");
    assert!(matches!(
        fixture.handle.current_state(),
        StatefulState::Cancelled(_)
    ));
    assert_eq!(
        fixture.transitions().await.last(),
        Some(&(N::Accumulating, V::Error, N::Cancelling))
    );
}

#[tokio::test]
async fn error_during_settlement_records_no_transition() {
    let fixture = Fixture::new(None).await;
    let completion = |event: &ChainEvent| {
        lifecycle(event, |fact| {
            matches!(fact, StageLifecycleFact::Completed { .. })
        })
    };
    let (settling, release) = fixture.data.block_matching_append(completion);
    fixture.data.fail_matching_append(completion);
    fixture.read(3).await;
    fixture.end().await;
    fixture.start().await;
    tokio::time::timeout(Duration::from_secs(3), settling.notified())
        .await
        .expect("the stage settles its completion");
    release.notify_one();
    let exit = tokio::time::timeout(Duration::from_secs(3), fixture.handle.wait_for_stage_exit())
        .await
        .expect("the stage settles");
    assert!(matches!(exit, LifecycleExit::Failed(_)), "{exit:?}");
    assert_eq!(
        fixture.transitions().await.last(),
        Some(&(N::DrainingFinalOutput, V::DrainComplete, N::Finalizing))
    );
}

#[tokio::test]
async fn replaced_plan_keeps_transition_record() {
    let fixture = Fixture::new(None).await;
    let (publishing, release) = fixture.data.block_matching_append(|event| {
        lifecycle(event, |fact| {
            matches!(fact, StageLifecycleFact::Running { .. })
        })
    });
    fixture.handle.initialize().await.unwrap();
    fixture
        .handle
        .wait_for_milestone(StageMilestone::Initialized)
        .await
        .unwrap();
    fixture.handle.ready().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), publishing.notified())
        .await
        .expect("the stage publishes that it runs");
    let mut states = fixture.handle.state_receiver();
    for (cause, entered) in [(FORCE_SHUTDOWN_MESSAGE, "Cancelling"), ("lost", "Failing")] {
        fixture
            .handle
            .send_event(StatefulEvent::Error(cause.into()))
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(3),
            states.wait_for(|state| state.variant_name() == entered),
        )
        .await
        .expect("the stage takes the command")
        .unwrap();
    }
    release.notify_one();
    let exit = tokio::time::timeout(Duration::from_secs(3), fixture.handle.wait_for_stage_exit())
        .await
        .expect("the stage settles");
    assert!(matches!(exit, LifecycleExit::Failed(_)), "{exit:?}");
    assert_eq!(
        fixture.transitions().await.last(),
        Some(&(N::Starting, V::Error, N::Cancelling))
    );
}
