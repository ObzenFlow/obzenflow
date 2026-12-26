// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use std::collections::HashMap;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;

use futures::FutureExt;
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::payloads::execution_payload::{ExecutionPayload, StageLifecycleFact};
use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::event::{ChainEventFactory, ChainPayload};
use obzenflow_core::journal::{journal_owner::JournalOwner, Journal};
use obzenflow_core::{ChainEvent, FlowId, StageId};

use super::fsm::{MergeContext, MergeEvent, MergeResources, MergeState};
use super::handle::{MergeHandle, MergeHandleExt};
use super::supervisor::MergeSupervisor;
use crate::backpressure::BackpressureWriter;
use crate::execution::{RuntimeExecution, RuntimeMode};
use crate::feed_plan::OutcomeContract;
use crate::metrics::instrumentation::StageInstrumentation;
use crate::stages::common::control_strategies::JonestownSignalStrategy;
use crate::stages::common::stage_handle::FORCE_SHUTDOWN_MESSAGE;
use crate::stages::common::stage_lifecycle::{LifecycleExit, StageMilestone};
use crate::stages::common::supervision::catch_up::test_support::context;
use crate::stages::common::supervision::flow_context_factory::make_flow_context;
use crate::stages::merges::MergeStrategyKind;
use crate::stages::resources_builder::SubscriptionFactory;
use crate::stages::source::finite::fsm::tests::TestJournal;
use crate::supervised_base::with_external_events::stage_commands;
use crate::supervised_base::{
    ChannelBuilder, HandleBuilder, HandlerSupervisedWithExternalEvents, SupervisorHandle,
    SupervisorTaskBuilder,
};

struct Fixture {
    handle: MergeHandle,
    data: Arc<TestJournal<ChainEvent>>,
    batch: Arc<TestJournal<ChainEvent>>,
    batch_id: StageId,
}

fn fixture() -> Fixture {
    let stage_id = StageId::new();
    let batch_id = StageId::new();
    let live_id = StageId::new();
    let data = Arc::new(TestJournal::new(JournalOwner::stage(stage_id)));
    let batch = Arc::new(TestJournal::new(JournalOwner::stage(batch_id)));
    let live: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(live_id)));
    let execution = RuntimeExecution::new(RuntimeMode::Live, None);
    let flow_id = FlowId::new();
    let instrumentation = Arc::new(StageInstrumentation::new());
    instrumentation.bind_observations(flow_id, stage_id.into(), &execution);
    let resources = MergeResources {
        stage_id,
        stage_name: "trades".to_string(),
        strategy: MergeStrategyKind::ThenLive,
        writer_id: None,
        runtime_execution: execution.clone(),
        lineage_policy: Default::default(),
        data_journal: data.clone(),
        instrumentation,
        control_strategy: Arc::new(JonestownSignalStrategy),
        processing_context: Default::default(),
        first_phase_subscription_factory: SubscriptionFactory::new(HashMap::new())
            .bind(&[(batch_id, batch.clone() as Arc<dyn Journal<ChainEvent>>)]),
        held_subscription_factory: SubscriptionFactory::new(HashMap::new())
            .bind(&[(live_id, live)]),
        first_phase: Default::default(),
        held: Default::default(),
        held_producers: vec![live_id],
        backpressure_writer: BackpressureWriter::disabled(),
        backpressure_readers: HashMap::new(),
        output_contract: OutcomeContract::empty(),
        pending: None,
        backpressure_stall: Default::default(),
        heartbeat: None,
        catch_up: context(stage_id, "trades", execution, None),
        flow_context: Arc::new(make_flow_context(
            "flow",
            &flow_id.to_string(),
            "trades",
            stage_id,
            StageType::Merge,
        )),
    };
    let (sender, receiver, watcher) = ChannelBuilder::new().build(MergeState::Created);
    let supervisor = HandlerSupervisedWithExternalEvents::new(
        MergeSupervisor::new("trades".to_string(), stage_id),
        receiver,
        watcher.clone(),
        stage_commands(data.clone(), FlowContext::new("trades", stage_id)),
    );
    let task = SupervisorTaskBuilder::new("merge_trades").spawn_handler_supervised(
        supervisor,
        MergeState::Created,
        MergeContext::new(resources),
    );
    let handle = HandleBuilder::new()
        .with_event_sender(sender)
        .with_state_watcher(watcher)
        .with_supervisor_task(task)
        .build_standard()
        .unwrap();
    Fixture {
        handle,
        data,
        batch,
        batch_id,
    }
}

#[tokio::test]
async fn failure_is_visible_while_a_merge_row_and_its_failure_publication_are_blocked() {
    let fixture = fixture();
    fixture
        .batch
        .append(
            ChainEventFactory::data_event(
                fixture.batch_id.into(),
                "trades.row",
                NonZeroU32::MIN,
                serde_json::json!({"trade": 1}),
            ),
            Default::default(),
        )
        .await
        .unwrap();
    let (writing, release_row) = fixture
        .data
        .block_matching_append(|event| matches!(event.payload, ChainPayload::Fact(_)));
    fixture.handle.initialize().await.unwrap();
    fixture
        .handle
        .wait_for_milestone(StageMilestone::Initialized)
        .await
        .unwrap();
    fixture.handle.ready().await.unwrap();
    fixture
        .handle
        .wait_for_milestone(StageMilestone::Started)
        .await
        .unwrap();
    writing.notified().await;
    assert!(matches!(
        fixture.handle.current_state(),
        MergeState::FirstPhase(_)
    ));

    fixture
        .handle
        .send_event(MergeEvent::Error("original failure".into()))
        .await
        .unwrap();
    let failure = fixture.handle.wait_for_failure().await.unwrap();
    assert!(failure.cause.to_string().contains("original failure"));
    assert_eq!(
        fixture.handle.current_state(),
        MergeState::Failing("original failure".into())
    );

    let (publishing, release_failure) = fixture.data.block_matching_append(|event| {
        matches!(
            event.payload,
            ChainPayload::Execution(ExecutionPayload::StageLifecycle(
                StageLifecycleFact::Failed { .. }
            ))
        )
    });
    fixture
        .handle
        .send_event(MergeEvent::Error(FORCE_SHUTDOWN_MESSAGE.into()))
        .await
        .unwrap();
    assert!(fixture
        .handle
        .wait_for_stage_exit()
        .now_or_never()
        .is_none());

    release_row.notify_one();
    publishing.notified().await;
    assert_eq!(
        fixture.handle.current_state(),
        MergeState::Failing("original failure".into())
    );
    assert_eq!(
        fixture
            .data
            .read_all_unordered()
            .await
            .unwrap()
            .iter()
            .filter(|record| matches!(record.payload, ChainPayload::Fact(_)))
            .count(),
        1
    );
    assert!(fixture
        .handle
        .wait_for_stage_exit()
        .now_or_never()
        .is_none());

    release_failure.notify_one();
    let LifecycleExit::Failed(failure) = fixture.handle.wait_for_stage_exit().await else {
        panic!("a cancel during settlement leaves the failure in place")
    };
    assert!(failure.cause.to_string().contains("original failure"));
    assert_eq!(
        fixture.handle.current_state(),
        MergeState::Failed("original failure".into())
    );
}

#[tokio::test]
async fn failure_is_visible_while_the_running_publication_is_blocked() {
    let fixture = fixture();
    let (publishing, release) = fixture.data.block_matching_append(|event| {
        matches!(
            event.payload,
            ChainPayload::Execution(ExecutionPayload::StageLifecycle(
                StageLifecycleFact::Running { .. }
            ))
        )
    });
    fixture.handle.initialize().await.unwrap();
    fixture
        .handle
        .wait_for_milestone(StageMilestone::Initialized)
        .await
        .unwrap();
    fixture.handle.ready().await.unwrap();
    publishing.notified().await;
    assert_eq!(fixture.handle.current_state(), MergeState::Starting);

    fixture
        .handle
        .send_event(MergeEvent::Error("original failure".into()))
        .await
        .unwrap();
    let failure = fixture.handle.wait_for_failure().await.unwrap();
    assert!(failure.cause.to_string().contains("original failure"));
    assert_eq!(
        fixture.handle.current_state(),
        MergeState::Failing("original failure".into())
    );

    release.notify_one();
    let LifecycleExit::Failed(failure) = fixture.handle.wait_for_stage_exit().await else {
        panic!("the failure decided while the publication was blocked stands")
    };
    assert!(failure.cause.to_string().contains("original failure"));
}

#[tokio::test]
async fn a_failed_verdict_write_fails_the_merge_before_it_completes() {
    let fixture = fixture();
    let batch_id = fixture.batch_id;
    fixture
        .batch
        .append(
            ChainEventFactory::eof_event(batch_id.into(), true),
            Default::default(),
        )
        .await
        .unwrap();
    fixture.data.fail_matching_append(move |event| {
        matches!(
            &event.payload,
            ChainPayload::Execution(ExecutionPayload::ContractStatus { upstream, .. })
                if *upstream == batch_id
        )
    });
    fixture.handle.initialize().await.unwrap();
    fixture
        .handle
        .wait_for_milestone(StageMilestone::Initialized)
        .await
        .unwrap();
    fixture.handle.ready().await.unwrap();

    let LifecycleExit::Failed(failure) = fixture.handle.wait_for_stage_exit().await else {
        panic!("a merge whose verdict write fails ends failed")
    };
    assert!(failure.cause.to_string().contains("Journal is full"));
    let records = fixture.data.read_all_unordered().await.unwrap();
    assert!(!records.iter().any(|record| matches!(
        &record.payload,
        ChainPayload::Execution(
            ExecutionPayload::ContractStatus { .. }
                | ExecutionPayload::StageLifecycle(StageLifecycleFact::Completed { .. })
        )
    )));
}

mod measurements {
    use super::*;
    use crate::backpressure::{BackpressurePlan, BackpressureRegistry};
    use crate::id_conversions::StageIdExt;
    use crate::messaging::upstream_subscription::ReaderSelectionPolicy;
    use crate::stages::common::heartbeat::{HeartbeatHandle, HeartbeatState};
    use crate::stages::merge::fsm::{MergeAction, MergeInputs};
    use crate::supervised_base::{EventLoopDirective, HandlerSupervised};
    use obzenflow_core::event::observability::{
        CaptureReason, StageActivityKind, TimingMeasurements,
    };
    use obzenflow_core::event::payloads::flow_control_payload::{EofKind, FlowControlPayload};
    use std::time::Duration;

    struct MergeStage {
        supervisor: MergeSupervisor,
        ctx: MergeContext,
        registry: BackpressureRegistry,
        stage_id: StageId,
        batch_id: StageId,
        sink_id: StageId,
        batch: Arc<TestJournal<ChainEvent>>,
        data: Arc<TestJournal<ChainEvent>>,
    }

    async fn merge_stage(window: u64, stall_timeout: Duration) -> MergeStage {
        let mut builder = obzenflow_topology::TopologyBuilder::new();
        let batch_id = StageId::from_topology_id(builder.add_stage(Some("batch".into())));
        let live_id = StageId::from_topology_id(builder.add_stage(Some("live".into())));
        let stage_id = StageId::from_topology_id(builder.add_stage(Some("trades".into())));
        let sink_id = StageId::from_topology_id(builder.add_stage(Some("sink".into())));
        let topology = builder.build_unchecked().expect("topology");
        let plan = BackpressurePlan::disabled()
            .with_stage_enforced(
                batch_id,
                NonZeroU64::new(8).unwrap(),
                Duration::from_secs(30),
            )
            .with_stage_enforced(stage_id, NonZeroU64::new(window).unwrap(), stall_timeout);
        let registry = BackpressureRegistry::new(&topology, &plan);
        let data = Arc::new(TestJournal::new(JournalOwner::stage(stage_id)));
        let batch = Arc::new(TestJournal::new(JournalOwner::stage(batch_id)));
        let live: Arc<dyn Journal<ChainEvent>> =
            Arc::new(TestJournal::new(JournalOwner::stage(live_id)));
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let flow_id = FlowId::new();
        let instrumentation = Arc::new(StageInstrumentation::new());
        instrumentation.bind_observations(flow_id, stage_id.into(), &execution);
        let mut resources = MergeResources {
            stage_id,
            stage_name: "trades".to_string(),
            strategy: MergeStrategyKind::ThenLive,
            writer_id: None,
            runtime_execution: execution.clone(),
            lineage_policy: Default::default(),
            data_journal: data.clone(),
            instrumentation,
            control_strategy: Arc::new(JonestownSignalStrategy),
            processing_context: Default::default(),
            first_phase_subscription_factory: SubscriptionFactory::new(HashMap::new())
                .bind(&[(batch_id, batch.clone() as Arc<dyn Journal<ChainEvent>>)]),
            held_subscription_factory: SubscriptionFactory::new(HashMap::new())
                .bind(&[(live_id, live)]),
            first_phase: Default::default(),
            held: Default::default(),
            held_producers: vec![live_id],
            backpressure_writer: registry.writer(stage_id),
            backpressure_readers: HashMap::from([(batch_id, registry.reader(batch_id, stage_id))]),
            output_contract: OutcomeContract::empty(),
            pending: None,
            backpressure_stall: Default::default(),
            heartbeat: None,
            catch_up: context(stage_id, "trades", execution, None),
            flow_context: Arc::new(make_flow_context(
                "flow",
                &flow_id.to_string(),
                "trades",
                stage_id,
                StageType::Merge,
            )),
        };
        MergeAction::AllocateResources
            .execute_resources(&mut resources)
            .await
            .expect("allocate the merge's subscriptions");
        MergeStage {
            supervisor: MergeSupervisor::new("trades".to_string(), stage_id),
            ctx: MergeContext::new(resources),
            registry,
            stage_id,
            batch_id,
            sink_id,
            batch,
            data,
        }
    }

    impl MergeStage {
        async fn row(&self, trade: u64) {
            self.registry
                .writer(self.batch_id)
                .reserve(1)
                .expect("batch credit")
                .commit(1);
            self.batch
                .append(
                    ChainEventFactory::data_event(
                        self.batch_id.into(),
                        "trades.row",
                        NonZeroU32::MIN,
                        serde_json::json!({ "trade": trade }),
                    ),
                    Default::default(),
                )
                .await
                .unwrap();
        }

        async fn dispatch(
            &mut self,
        ) -> Result<EventLoopDirective<MergeEvent>, Box<dyn std::error::Error + Send + Sync>>
        {
            self.supervisor
                .dispatch_state(
                    &MergeState::FirstPhase(MergeInputs::default()),
                    &mut self.ctx,
                )
                .await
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

        async fn forwarded(&self) -> Vec<ChainEvent> {
            self.data
                .read_all_unordered()
                .await
                .unwrap()
                .into_iter()
                .filter(|record| matches!(record.payload, ChainPayload::Fact(_)))
                .map(|record| record.authored())
                .collect()
        }
    }

    #[tokio::test]
    async fn merge_forwarded_input_records_duration() {
        let mut merge = merge_stage(4, Duration::from_secs(30)).await;
        merge.row(1).await;
        merge.row(2).await;
        merge.dispatch().await.unwrap();
        merge.dispatch().await.unwrap();
        assert_eq!(merge.forwarded().await.len(), 2);
        let timing = merge.timing();
        assert_eq!(timing.success.processing_time_count, 2);
        assert!(timing.error.is_none());
    }

    #[tokio::test]
    async fn merge_live_output_carries_processing_time() {
        let mut merge = merge_stage(4, Duration::from_secs(30)).await;
        merge.row(1).await;
        merge.dispatch().await.unwrap();
        let [forwarded] = merge.forwarded().await.try_into().unwrap();
        let packet = forwarded.envelope.observability.clone().unwrap();
        assert!(packet.processing_time.is_some());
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

    #[tokio::test]
    async fn merge_credit_wait_counts_duration() {
        let wait = Duration::from_millis(60);
        let mut merge = merge_stage(1, Duration::from_secs(30)).await;
        merge.row(1).await;
        merge.row(2).await;
        merge.dispatch().await.unwrap();
        merge.dispatch().await.unwrap();
        assert_eq!(merge.timing().success.processing_time_count, 1);
        tokio::time::sleep(wait).await;
        merge
            .registry
            .reader(merge.stage_id, merge.sink_id)
            .ack_consumed(1);
        merge.dispatch().await.unwrap();
        let timing = merge.timing();
        assert_eq!(timing.success.processing_time_count, 2);
        assert!(timing.success.processing_time_sum_nanos >= wait.as_nanos() as u64);
    }

    #[tokio::test]
    async fn merge_stalled_hold_counts_error_duration() {
        let mut merge = merge_stage(1, Duration::from_millis(200)).await;
        merge.row(1).await;
        merge.row(2).await;
        merge.dispatch().await.unwrap();
        let error = loop {
            if let Err(error) = merge.dispatch().await {
                break error;
            }
        };
        assert!(
            error.to_string().starts_with("backpressure.stalled"),
            "{error}"
        );
        let timing = merge.timing();
        assert_eq!(timing.success.processing_time_count, 1);
        assert_eq!(timing.error.unwrap().processing_time_count, 1);
        let poison = merge
            .data
            .read_all_unordered()
            .await
            .unwrap()
            .into_iter()
            .find(|record| {
                matches!(
                    record.payload,
                    ChainPayload::FlowControl(FlowControlPayload::Eof {
                        kind: EofKind::Poison,
                        ..
                    })
                )
            })
            .expect("the stall writes a poison EOF");
        let packet = poison.envelope.observability.clone().unwrap();
        assert_eq!(
            packet
                .runtime
                .unwrap()
                .timing
                .unwrap()
                .error
                .unwrap()
                .processing_time_count,
            1
        );
    }

    #[tokio::test]
    async fn merge_live_fact_carries_context() {
        use crate::supervised_base::base::Supervisor;
        use obzenflow_core::event::payloads::supervisor_transition::{
            SupervisorEventName, SupervisorStateName, SupervisorTransitionFact,
        };
        let merge = merge_stage(4, Duration::from_secs(30)).await;
        merge
            .supervisor
            .transition_record(
                &merge.ctx,
                SupervisorTransitionFact {
                    from_state: SupervisorStateName::Starting,
                    event: SupervisorEventName::ActivationCompleted,
                    to_state: SupervisorStateName::Running,
                },
            )
            .await
            .unwrap();
        let rows = merge.data.read_all_unordered().await.unwrap();
        assert!(rows[0].envelope.observability.is_some());
    }

    #[tokio::test]
    async fn merge_stage_held_record_reports_wait() {
        let mut merge = merge_stage(4, Duration::from_secs(30)).await;
        let other_id = StageId::new();
        let other = Arc::new(TestJournal::new(JournalOwner::stage(other_id)));
        let mut inputs = SubscriptionFactory::new(HashMap::new()).bind(&[
            (merge.batch_id, merge.batch.clone()),
            (other_id, other.clone()),
        ]);
        inputs.reader_selection = ReaderSelectionPolicy::CanonicalMerge;
        let state = HeartbeatState::new(vec![merge.batch_id, other_id]);
        let resources = merge.ctx.resources_mut().unwrap();
        resources.first_phase_subscription_factory = inputs;
        resources.heartbeat = Some(HeartbeatHandle::unsampled(state.clone()));
        MergeAction::AllocateResources
            .execute_resources(resources)
            .await
            .expect("subscribe to both batch producers");
        let waited = || {
            state
                .activity_seconds()
                .get(StageActivityKind::WaitingOnQuietInput)
        };

        merge.dispatch().await.unwrap();
        assert_eq!(waited(), 0.0);

        merge.row(1).await;
        merge.dispatch().await.unwrap();
        assert!(waited() > 0.0);

        other
            .append(
                ChainEventFactory::eof_event(other_id.into(), true),
                Default::default(),
            )
            .await
            .unwrap();
        merge.dispatch().await.unwrap();
        assert_eq!(merge.forwarded().await.len(), 1);
        let before = waited();
        merge.dispatch().await.unwrap();
        assert_eq!(waited(), before);
    }

    #[tokio::test]
    async fn merge_contract_append_counts_nothing() {
        let mut merge = merge_stage(4, Duration::from_secs(30)).await;
        for trade in 1..=3 {
            merge.row(trade).await;
            merge.dispatch().await.unwrap();
        }
        let records = merge.data.read_all_unordered().await.unwrap();
        assert!(records.iter().any(|record| matches!(
            record.payload,
            ChainPayload::FlowControl(FlowControlPayload::ConsumptionProgress { .. })
        )));
        assert_eq!(merge.timing().success.processing_time_count, 3);
        assert!(records
            .iter()
            .filter(|record| matches!(
                record.payload,
                ChainPayload::FlowControl(FlowControlPayload::ConsumptionProgress { .. })
            ))
            .all(|record| record.envelope.observability.is_none()));
    }
}
