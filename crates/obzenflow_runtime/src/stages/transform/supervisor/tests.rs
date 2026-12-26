// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Transform supervisor tests

use super::*;
use crate::backpressure::{
    BackpressurePlan, BackpressureRegistry, DirectFactAdmission, EdgeCounts,
};
use crate::effects::{BindingAuthorityFault, BindingMismatchKind, EffectPortRegistry};
use crate::feed_plan::OutcomeContract;
use crate::id_conversions::StageIdExt;
use crate::pipeline::config::CycleGuardConfig;
use crate::stages::common::control_strategies::JonestownSignalStrategy;
use crate::stages::common::cycle_guard::CycleGuard;
use crate::stages::common::handler_error::{HandlerError, StageFatal};
use crate::stages::common::handlers::{TransformHandler, TypedTransformHandlerAdapter};
use crate::stages::resources_builder::SubscriptionFactory;
use crate::stages::transform::fsm::{
    DirectFactContinuation, DirectFactContinuationStart, DirectFactPollState,
};
use crate::stages::transform::TryMapTyped;
use crate::supervised_base::HandlerSupervised;
use async_trait::async_trait;
use obzenflow_core::event::identity::JournalWriterId;
use obzenflow_core::event::journal_event::JournalEvent;
use obzenflow_core::event::journal_record::JournalRecord;
use obzenflow_core::event::payloads::execution_payload::{BackpressureFact, ExecutionPayload};
use obzenflow_core::event::{
    ChainEventFactory, ChainPayload, StageFatalCode, StageFatalReason, StageFatalRecorded,
};
use obzenflow_core::id::JournalId;
use obzenflow_core::journal::journal_error::JournalError;
use obzenflow_core::journal::journal_owner::JournalOwner;
use obzenflow_core::journal::reader::JournalReader;
use obzenflow_core::journal::AppendOptions;
use obzenflow_core::journal::Journal;
use obzenflow_core::{ChainEvent, FlowId, StageId, TypedPayload, WriterId};
use obzenflow_fsm::FsmAction;
use obzenflow_topology::TopologyBuilder;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio_test::{assert_pending, assert_ready};

#[path = "deferred_ack_tests.rs"]
mod deferred_ack;

fn live_catch_up(
    stage_id: StageId,
    data_journal: Arc<dyn Journal<ChainEvent>>,
    instrumentation: Arc<crate::metrics::instrumentation::StageInstrumentation>,
    execution: crate::execution::RuntimeExecution,
) -> crate::stages::common::supervision::catch_up::CatchUpHandle {
    crate::stages::common::supervision::catch_up::CatchUpHandle::producing(
        crate::stages::common::supervision::flow_context_factory::make_flow_context(
            "test_flow",
            "test_flow_id",
            "t",
            stage_id,
            obzenflow_core::event::context::StageType::Transform,
        ),
        data_journal,
        instrumentation,
        execution,
    )
}

async fn build_cycle_entry_harness<
    H: TransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
    F: FnOnce(StageId) -> H,
>(
    handler_factory: F,
) -> TransformHarness<H> {
    let mut builder = TopologyBuilder::new();
    let s_top = builder.add_stage(Some("s".to_string())); // external upstream
    let t_top = builder.add_stage(Some("t".to_string())); // entry point
    let u_top = builder.add_stage(Some("u".to_string())); // cycle peer
    builder.add_backward_edge(u_top, t_top); // u -> t (backflow)
    let topology = builder.build_unchecked().expect("topology");

    let s = StageId::from_topology_id(s_top);
    let t = StageId::from_topology_id(t_top);
    let u = StageId::from_topology_id(u_top);

    let plan = BackpressurePlan::disabled()
        .track_only_edge(t, u)
        .track_only_edge(u, t);
    let registry = BackpressureRegistry::new(&topology, &plan);

    let upstream_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(s)));
    let internal_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(u)));
    let data_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(t)));
    let error_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(t)));

    let mut stage_names = HashMap::new();
    stage_names.insert(s, "s".to_string());
    stage_names.insert(t, "t".to_string());
    stage_names.insert(u, "u".to_string());
    let subscription_factory = SubscriptionFactory::new(stage_names);
    let mut upstream_subscription_factory =
        subscription_factory.bind(&[(s, upstream_journal.clone()), (u, internal_journal.clone())]);
    upstream_subscription_factory.owner_label = "t".to_string();

    let instrumentation = Arc::new(crate::metrics::instrumentation::StageInstrumentation::new());
    let control_strategy: Arc<dyn crate::stages::common::control_strategies::SignalGate> =
        Arc::new(JonestownSignalStrategy);

    let mut backpressure_readers = HashMap::new();
    backpressure_readers.insert(s, registry.reader(s, t));
    backpressure_readers.insert(u, registry.reader(u, t));

    let cycle_guard_config = CycleGuardConfig {
        max_iterations: crate::pipeline::MaxIterations::new(30),
        scc_id: obzenflow_core::SccId::from_ulid(obzenflow_core::Ulid::from(0u128)),
        external_upstreams: [s].into_iter().collect(),
        internal_upstreams: [u].into_iter().collect(),
        is_entry_point: true,
        scc_internal_edges: vec![(t, u), (u, t)],
    };

    let handler = handler_factory(t);
    let runtime_execution =
        crate::execution::RuntimeExecution::new(crate::execution::RuntimeMode::Live, None);
    let catch_up = live_catch_up(
        t,
        data_journal.clone(),
        instrumentation.clone(),
        runtime_execution.clone(),
    );
    let flow_id = FlowId::new();
    let flow_context = Arc::new(make_flow_context(
        "cycle_test_flow",
        &flow_id.to_string(),
        "t",
        t,
        StageType::Transform,
    ));
    let resources = TransformResources {
        sink_batch: None,
        handler: Some(handler),
        stage_id: t,
        stage_name: "t".to_string(),
        observers: crate::stages::observer::StageObserverBundle::default(),
        flow_name: "cycle_test_flow".to_string(),
        flow_id,
        data_journal: data_journal.clone(),
        effect_history: None,
        current_run_history: crate::effects::CurrentRunHistory::new(data_journal.clone()),
        runtime_execution,
        effect_ports: EffectPortRegistry::new(),
        effect_declarations: Vec::new(),
        direct_fact_plan: crate::stages::resources_builder::DirectFactPlan::default(),
        direct_fact_continuation: None,
        error_journal,
        writer_id: None,
        lineage_policy: obzenflow_core::config::LineagePolicy::default(),
        subscription: None,
        contract_state: Vec::new(),
        last_contract_check: None,
        control_strategy,
        processing_context: crate::stages::common::control_strategies::ProcessingContext::default(),
        buffered_eof: None,
        terminal_eof_kind: None,
        terminal_eof_cause: Default::default(),
        instrumentation,
        upstream_subscription_factory,
        backpressure_writer: registry.writer(t),
        output_contract: OutcomeContract::empty(),
        backpressure_readers,
        pending_outputs: std::collections::VecDeque::new(),
        pending_parent: None,
        pending_ack_upstream: None,
        backpressure_stall: Default::default(),
        backpressure_registry: std::sync::Arc::new(registry.clone()),
        cycle_guard_config: Some(cycle_guard_config),
        external_eofs_received: std::collections::HashSet::new(),
        drain_received: false,
        buffered_terminal_envelope: None,
        heartbeat: None,
        catch_up,
        flow_context,
        stage_constants: None,
    };

    let mut ctx = TransformContext::new(resources);

    TransformAction::AllocateResources
        .execute(&mut ctx)
        .await
        .expect("allocate resources");

    let supervisor = TransformSupervisor::<H> {
        name: "transform_test".to_string(),
        data_journal: data_journal.clone(),
        stage_id: t,
        stage_type: obzenflow_core::event::context::StageType::Transform,
        subscription: None,
        cycle_guard: Some(CycleGuard::new(
            crate::pipeline::MaxIterations::new(30),
            obzenflow_core::SccId::from_ulid(obzenflow_core::Ulid::from(0u128)),
            true,
            "t".to_string(),
        )),
        _marker: std::marker::PhantomData,
    };

    (
        supervisor,
        ctx,
        registry,
        s,
        t,
        u,
        upstream_journal,
        internal_journal,
    )
}

struct TestJournal<T: JournalEvent> {
    id: JournalId,
    owner: Option<JournalOwner>,
    events: Arc<Mutex<Vec<JournalRecord<T::Payload>>>>,
}

impl<T: JournalEvent> TestJournal<T> {
    fn new(owner: JournalOwner) -> Self {
        Self {
            id: JournalId::new(),
            owner: Some(owner),
            events: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

struct TestJournalReader<T: JournalEvent> {
    events: Arc<Mutex<Vec<JournalRecord<T::Payload>>>>,
    pos: usize,
}

#[async_trait]
impl<T: JournalEvent + 'static> obzenflow_core::journal::JournalStorage<T> for TestJournal<T> {
    fn storage_id(&self) -> &JournalId {
        &self.id
    }

    fn storage_owner(&self) -> Option<&JournalOwner> {
        self.owner.as_ref()
    }

    async fn storage_append(
        &self,
        event: T,
        mut options: AppendOptions<T>,
    ) -> Result<JournalRecord<T::Payload>, JournalError> {
        let event = options.capture.prepare(0, event);
        let mut guard = self.events.lock().unwrap();
        let env = crate::testing::causal_fixture::commit(self.id, event, &options, &guard)?;
        guard.push(env.clone());
        Ok(env)
    }

    async fn storage_append_group(
        &self,
        group_id: &str,
        events: Vec<T>,
        mut options: AppendOptions<T>,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        let size = events.len() as u32;
        let events: Vec<T> = events
            .into_iter()
            .enumerate()
            .map(|(index, event)| options.capture.prepare(index, event))
            .collect();
        let mut guard = self.events.lock().unwrap();
        let mut prepared = guard.clone();
        let mut members = Vec::new();
        for (index, event) in events.into_iter().enumerate() {
            let mut member = crate::testing::causal_fixture::commit_member(
                self.id,
                event,
                options.frontier.member(index)?,
                &prepared,
            )?;
            member.envelope.provenance.journal.journal_group_id = Some(group_id.to_string());
            member.envelope.provenance.journal.journal_group_member =
                Some(obzenflow_core::event::provenance::JournalGroupMember {
                    index: index as u32,
                    size,
                });
            prepared.push(member.clone());
            members.push(member);
        }
        *guard = prepared;
        Ok(members)
    }

    async fn storage_read_all_unordered(
        &self,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        let guard = self.events.lock().unwrap();
        Ok(guard.clone())
    }

    async fn storage_read_event(
        &self,
        _event_id: &obzenflow_core::EventId,
    ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
        Ok(None)
    }

    async fn storage_reader_from(
        &self,
        position: u64,
    ) -> Result<Box<dyn JournalReader<T>>, JournalError> {
        Ok(Box::new(TestJournalReader {
            events: self.events.clone(),
            pos: position as usize,
        }))
    }

    async fn storage_read_last_n(
        &self,
        count: usize,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        let guard = self.events.lock().unwrap();
        let len = guard.len();
        let start = len.saturating_sub(count);
        Ok(guard[start..].iter().rev().cloned().collect())
    }
}

#[async_trait]
impl<T: JournalEvent + 'static> obzenflow_core::journal::JournalStorageReader<T>
    for TestJournalReader<T>
{
    async fn storage_next(&mut self) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
        let guard = self.events.lock().unwrap();
        if self.pos >= guard.len() {
            Ok(None)
        } else {
            let env = guard.get(self.pos).cloned();
            self.pos += 1;
            Ok(env)
        }
    }

    fn storage_position(&self) -> u64 {
        self.pos as u64
    }

    fn storage_is_at_end(&self) -> bool {
        let guard = self.events.lock().unwrap();
        self.pos >= guard.len()
    }
}

#[derive(Clone, Debug)]
struct ExpandHandler {
    writer_id: WriterId,
}

#[async_trait]
impl TransformHandler for ExpandHandler {
    fn process(&self, _event: ChainEvent) -> Result<Vec<ChainEvent>, HandlerError> {
        Ok(vec![
            ChainEventFactory::data_event(
                self.writer_id,
                "bp_test.expand_out",
                std::num::NonZeroU32::MIN,
                json!({ "n": 1 }),
            ),
            ChainEventFactory::data_event(
                self.writer_id,
                "bp_test.expand_out",
                std::num::NonZeroU32::MIN,
                json!({ "n": 2 }),
            ),
        ])
    }

    async fn drain(&mut self) -> Result<(), HandlerError> {
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct FilterHandler;

#[async_trait]
impl TransformHandler for FilterHandler {
    fn process(&self, _event: ChainEvent) -> Result<Vec<ChainEvent>, HandlerError> {
        Ok(Vec::new())
    }

    async fn drain(&mut self) -> Result<(), HandlerError> {
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct BindingFatalHandler {
    error: HandlerError,
}

#[async_trait]
impl TransformHandler for BindingFatalHandler {
    fn process(&self, _event: ChainEvent) -> Result<Vec<ChainEvent>, HandlerError> {
        Err(self.error.clone())
    }

    async fn drain(&mut self) -> Result<(), HandlerError> {
        Ok(())
    }
}

fn held_handler() -> BindingFatalHandler {
    BindingFatalHandler {
        error: HandlerError::Held(recording_ended()),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FallibleTypedValue {
    index: u64,
}

impl TypedPayload for FallibleTypedValue {
    const EVENT_TYPE: &'static str = "flowip_134b.try_map.supervisor_value";
}

fn generated_continuation(
    poll_state: DirectFactPollState,
) -> (DirectFactContinuation, Arc<tokio::sync::Notify>) {
    let release = Arc::new(tokio::sync::Notify::new());
    let future_release = release.clone();
    let continuation = continuation_of(poll_state, async move {
        future_release.notified().await;
        Ok(Vec::new())
    });
    (continuation, release)
}

fn continuation_of(
    poll_state: DirectFactPollState,
    future: impl std::future::Future<
            Output = Result<Vec<ChainEvent>, Box<dyn std::error::Error + Send + Sync>>,
        > + Send
        + 'static,
) -> DirectFactContinuation {
    let event = ChainEventFactory::data_event(
        WriterId::from(StageId::new()),
        "test.generated.non_quiescent",
        std::num::NonZeroU32::MIN,
        json!({}),
    );
    let envelope = JournalRecord::new(JournalWriterId::new(), event);
    let admission = DirectFactAdmission::new(
        envelope.event_type().into(),
        NonZeroU64::new(3).expect("non-zero generated bound"),
    );
    DirectFactContinuation::new(
        DirectFactContinuationStart {
            envelope: envelope.into(),
            upstream_stage: None,
            input_position: Some(crate::messaging::upstream_subscription::StageInputPosition(
                1,
            )),
            scope: obzenflow_core::MiddlewareExecutionScope::ResumeHandler,
            admission,
            poll_state,
        },
        Box::pin(future),
    )
}

#[derive(Clone, Debug)]
struct CountingFilterHandler {
    calls: Arc<AtomicU64>,
}

#[async_trait]
impl TransformHandler for CountingFilterHandler {
    fn process(&self, _event: ChainEvent) -> Result<Vec<ChainEvent>, HandlerError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }

    async fn drain(&mut self) -> Result<(), HandlerError> {
        Ok(())
    }
}

type TransformHarness<H> = (
    TransformSupervisor<H>,
    TransformContext<H>,
    BackpressureRegistry,
    StageId,
    StageId,
    StageId,
    Arc<dyn Journal<ChainEvent>>,
    Arc<dyn Journal<ChainEvent>>,
);

async fn build_transform_harness<
    H: TransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
    F: FnOnce(StageId) -> H,
>(
    handler_factory: F,
    upstream_window: u64,
    transform_window: u64,
) -> TransformHarness<H> {
    build_transform_harness_with(handler_factory, upstream_window, transform_window, |_| {}).await
}

async fn build_transform_harness_with<
    H: crate::stages::common::handlers::UnifiedTransformHandler
        + Clone
        + std::fmt::Debug
        + Send
        + Sync
        + 'static,
    F: FnOnce(StageId) -> H,
    C: FnOnce(&mut TransformResources<H>),
>(
    handler_factory: F,
    upstream_window: u64,
    transform_window: u64,
    configure: C,
) -> TransformHarness<H> {
    let mut builder = TopologyBuilder::new();
    let s_top = builder.add_stage(Some("s".to_string()));
    let t_top = builder.add_stage(Some("t".to_string()));
    let k_top = builder.add_stage(Some("k".to_string()));
    let topology = builder.build_unchecked().expect("topology");

    let s = StageId::from_topology_id(s_top);
    let t = StageId::from_topology_id(t_top);
    let k = StageId::from_topology_id(k_top);

    let plan = BackpressurePlan::disabled()
        .with_stage_enforced(
            s,
            NonZeroU64::new(upstream_window).expect("upstream_window"),
            std::time::Duration::from_secs(30),
        )
        .with_stage_enforced(
            t,
            NonZeroU64::new(transform_window).expect("transform_window"),
            std::time::Duration::from_secs(30),
        );
    let registry = BackpressureRegistry::new(&topology, &plan);

    let upstream_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(s)));
    let data_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(t)));
    let error_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(TestJournal::new(JournalOwner::stage(t)));

    let mut stage_names = HashMap::new();
    stage_names.insert(s, "s".to_string());
    stage_names.insert(t, "t".to_string());
    stage_names.insert(k, "k".to_string());
    let subscription_factory = SubscriptionFactory::new(stage_names);
    let mut upstream_subscription_factory =
        subscription_factory.bind(&[(s, upstream_journal.clone())]);
    upstream_subscription_factory.owner_label = "t".to_string();

    let instrumentation = Arc::new(crate::metrics::instrumentation::StageInstrumentation::new());
    let control_strategy: Arc<dyn crate::stages::common::control_strategies::SignalGate> =
        Arc::new(JonestownSignalStrategy);

    let mut backpressure_readers = HashMap::new();
    backpressure_readers.insert(s, registry.reader(s, t));

    let handler = handler_factory(t);
    let runtime_execution =
        crate::execution::RuntimeExecution::new(crate::execution::RuntimeMode::Live, None);
    let catch_up = live_catch_up(
        t,
        data_journal.clone(),
        instrumentation.clone(),
        runtime_execution.clone(),
    );
    let flow_id = FlowId::new();
    let flow_context = Arc::new(make_flow_context(
        "bp_test_flow",
        &flow_id.to_string(),
        "t",
        t,
        StageType::Transform,
    ));
    let resources = TransformResources {
        sink_batch: None,
        handler: Some(handler),
        stage_id: t,
        stage_name: "t".to_string(),
        observers: crate::stages::observer::StageObserverBundle::default(),
        flow_name: "bp_test_flow".to_string(),
        flow_id,
        data_journal: data_journal.clone(),
        effect_history: None,
        current_run_history: crate::effects::CurrentRunHistory::new(data_journal.clone()),
        runtime_execution,
        effect_ports: EffectPortRegistry::new(),
        effect_declarations: Vec::new(),
        direct_fact_plan: crate::stages::resources_builder::DirectFactPlan::default(),
        direct_fact_continuation: None,
        error_journal,
        writer_id: None,
        lineage_policy: obzenflow_core::config::LineagePolicy::default(),
        subscription: None,
        contract_state: Vec::new(),
        last_contract_check: None,
        control_strategy,
        processing_context: crate::stages::common::control_strategies::ProcessingContext::default(),
        buffered_eof: None,
        terminal_eof_kind: None,
        terminal_eof_cause: Default::default(),
        instrumentation,
        upstream_subscription_factory,
        backpressure_writer: registry.writer(t),
        output_contract: OutcomeContract::empty(),
        backpressure_readers,
        pending_outputs: std::collections::VecDeque::new(),
        pending_parent: None,
        pending_ack_upstream: None,
        backpressure_stall: Default::default(),
        backpressure_registry: std::sync::Arc::new(registry.clone()),
        cycle_guard_config: None,
        external_eofs_received: std::collections::HashSet::new(),
        drain_received: false,
        buffered_terminal_envelope: None,
        heartbeat: None,
        catch_up,
        flow_context,
        stage_constants: None,
    };
    let mut resources = resources;
    configure(&mut resources);

    let mut ctx = TransformContext::new(resources);

    TransformAction::AllocateResources
        .execute(&mut ctx)
        .await
        .expect("allocate resources");

    let supervisor = TransformSupervisor::<H> {
        name: "transform_test".to_string(),
        data_journal: data_journal.clone(),
        stage_id: t,
        stage_type: obzenflow_core::event::context::StageType::Transform,
        subscription: None,
        cycle_guard: None,
        _marker: std::marker::PhantomData,
    };

    (
        supervisor,
        ctx,
        registry,
        s,
        t,
        k,
        upstream_journal,
        data_journal,
    )
}

fn assert_forwarded_control(
    event: &ChainEvent,
    original: &ChainEvent,
    stage_id: StageId,
    name: &str,
) {
    assert_eq!(event.id, original.id);
    assert_eq!(event.writer_id, original.writer_id);
    assert_eq!(event.flow_context.flow_id, original.flow_context.flow_id);
    assert_eq!(
        event.flow_context.flow_name,
        original.flow_context.flow_name
    );
    assert_eq!(event.flow_context.stage_id, stage_id);
    assert_eq!(event.flow_context.stage_name, name);
    assert_eq!(
        event.flow_context.stage_type,
        obzenflow_core::event::context::StageType::Transform
    );
    assert!(event.runtime.is_none());
}

#[tokio::test]
async fn forwarding_uses_stage_name_in_running_and_draining_without_reauthoring() {
    use crate::stages::common::supervision::flow_context_factory::make_flow_context;
    use obzenflow_core::event::context::StageType;

    for state in [TransformState::Running, TransformState::Draining] {
        let (mut supervisor, mut ctx, _, s, t, _, upstream, data) =
            build_transform_harness(|_| FilterHandler, 1, 1).await;
        // The authored stage name deliberately differs from the supervisor's log name.
        ctx.resources_mut().unwrap().stage_name = "actual_transform".into();
        // Draining deliberately defers EOF; a watermark exercises immediate
        // forwarding in both states without changing that terminal contract.
        let original = ChainEventFactory::watermark_event(WriterId::from(s), 42, None)
            .with_flow_context(make_flow_context(
                "original_flow",
                "original_run",
                "source",
                s,
                StageType::FiniteSource,
            ))
            .with_runtime_provenance(
                crate::metrics::instrumentation::StageInstrumentation::new().snapshot(),
            );
        upstream
            .append(original.clone(), Default::default())
            .await
            .unwrap();
        supervisor.dispatch_state(&state, &mut ctx).await.unwrap();
        let rows = data.read_causally_ordered().await.unwrap();
        let forwarded = rows
            .iter()
            .find(|env| env.envelope.provenance.event.id == original.id)
            .expect("forwarded watermark");
        assert_forwarded_control(
            &forwarded.authored(),
            &original,
            t,
            &ctx.resources_mut().unwrap().stage_name,
        );
        let source_rows = upstream.read_causally_ordered().await.unwrap();
        assert_eq!(
            serde_json::to_value(source_rows[0].authored()).unwrap(),
            serde_json::to_value(&original).unwrap()
        );
    }
}

#[tokio::test]
async fn forwarding_fan_out_keeps_independent_local_contexts() {
    let (left, left_ctx, _, s, t, _, upstream, left_data) =
        build_transform_harness(|_| FilterHandler, 1, 1).await;
    let (right, right_ctx, _, _, right_id, _, _, right_data) =
        build_transform_harness(|_| FilterHandler, 1, 1).await;
    let original = ChainEventFactory::eof_event(WriterId::from(s), true);
    let envelope = upstream
        .append(original.clone(), Default::default())
        .await
        .unwrap();
    let envelope = envelope.into();
    left.forward_control_event(&envelope, &left_ctx.resources.as_ref().unwrap().stage_name)
        .await
        .unwrap();
    right
        .forward_control_event(&envelope, &right_ctx.resources.as_ref().unwrap().stage_name)
        .await
        .unwrap();
    let left_rows = left_data.read_causally_ordered().await.unwrap();
    let right_rows = right_data.read_causally_ordered().await.unwrap();
    assert_forwarded_control(
        &left_rows.last().unwrap().authored(),
        &original,
        t,
        &left_ctx.resources.as_ref().unwrap().stage_name,
    );
    assert_forwarded_control(
        &right_rows.last().unwrap().authored(),
        &original,
        right_id,
        &right_ctx.resources.as_ref().unwrap().stage_name,
    );
    assert_eq!(
        serde_json::to_value(envelope.authored()).unwrap(),
        serde_json::to_value(&original).unwrap()
    );
}

#[tokio::test]
async fn expand_transform_defers_upstream_ack_until_all_outputs_written() {
    let (mut supervisor, mut ctx, registry, s, t, k, upstream_journal, data_journal) =
        build_transform_harness(
            |t| ExpandHandler {
                writer_id: WriterId::from(t),
            },
            1,
            1,
        )
        .await;

    // Seed upstream writer_seq to make ack effects observable via credit changes.
    let upstream_writer = registry.writer(s);
    upstream_writer.reserve(1).expect("seed reserve").commit(1);

    let input = ChainEventFactory::data_event(
        WriterId::from(s),
        "bp_test.in",
        std::num::NonZeroU32::MIN,
        json!({}),
    );
    upstream_journal
        .append(input, Default::default())
        .await
        .expect("append input");

    let state = TransformState::<ExpandHandler>::Running;
    let directive = supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch");
    assert!(matches!(directive, EventLoopDirective::Continue));

    // One output written, one pending due to window=1.
    let events = data_journal
        .read_causally_ordered()
        .await
        .expect("read outputs");
    let outputs_written = events
        .iter()
        .filter(|env| env.consumes_data_credit() && env.event_type() == "bp_test.expand_out")
        .count();
    assert_eq!(outputs_written, 1);
    assert_eq!(ctx.resources_mut().unwrap().pending_outputs.len(), 1);
    assert_eq!(
        upstream_writer.min_downstream_credit(),
        0,
        "upstream should not be acked yet"
    );

    // Unblock downstream and drain pending output; this should trigger the deferred upstream ack.
    registry.reader(t, k).ack_consumed(1);
    supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch drain");

    let events = data_journal
        .read_causally_ordered()
        .await
        .expect("read outputs");
    let outputs_written = events
        .iter()
        .filter(|env| env.consumes_data_credit() && env.event_type() == "bp_test.expand_out")
        .count();
    assert_eq!(outputs_written, 2);
    assert!(ctx.resources_mut().unwrap().pending_outputs.is_empty());
    assert_eq!(
        upstream_writer.min_downstream_credit(),
        1,
        "upstream ack should be observed"
    );
}

#[tokio::test]
async fn filter_transform_acks_upstream_even_with_zero_outputs() {
    let (mut supervisor, mut ctx, registry, s, _t, _k, upstream_journal, _data_journal) =
        build_transform_harness(|_| FilterHandler, 1, 1).await;

    let upstream_writer = registry.writer(s);
    upstream_writer.reserve(1).expect("seed reserve").commit(1);

    let input = ChainEventFactory::data_event(
        WriterId::from(s),
        "bp_test.in",
        std::num::NonZeroU32::MIN,
        json!({}),
    );
    upstream_journal
        .append(input, Default::default())
        .await
        .expect("append input");

    let state = TransformState::<FilterHandler>::Running;
    supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch");

    assert_eq!(
        upstream_writer.min_downstream_credit(),
        1,
        "filter must ack upstream even when it emits 0 outputs"
    );
}

#[tokio::test]
async fn typed_try_map_failure_has_identical_running_and_draining_credit_contracts() {
    for draining in [false, true] {
        let (mut supervisor, mut ctx, registry, s, t, k, upstream_journal, data_journal) =
            build_transform_harness(
                |_| {
                    TypedTransformHandlerAdapter::new(TryMapTyped::new(
                        |value: FallibleTypedValue| -> Result<FallibleTypedValue, &'static str> {
                            if value.index == 0 {
                                Err("index zero is invalid")
                            } else {
                                Ok(value)
                            }
                        },
                    ))
                },
                1,
                1,
            )
            .await;
        TransformHandler::install_writer_id(
            ctx.resources_mut().unwrap().handler.as_mut().unwrap(),
            WriterId::from(t),
        );

        let upstream_writer = registry.writer(s);
        upstream_writer.reserve(1).expect("seed reserve").commit(1);
        let original = upstream_journal
            .append(
                ChainEventFactory::data_event(
                    WriterId::from(s),
                    FallibleTypedValue::event_type_name(),
                    FallibleTypedValue::payload_schema_version(),
                    json!({ "index": 0 }),
                ),
                Default::default(),
            )
            .await
            .expect("append typed try-map input");

        let directive = if draining {
            supervisor
                .dispatch_state(&TransformState::Draining, &mut ctx)
                .await
                .expect("dispatch typed try-map failure while draining")
        } else {
            supervisor
                .dispatch_state(&TransformState::Running, &mut ctx)
                .await
                .expect("dispatch typed try-map failure while running")
        };
        assert!(
            matches!(directive, EventLoopDirective::Continue),
            "draining={draining}, directive={directive:?}"
        );

        let errors = ctx
            .resources_mut()
            .unwrap()
            .error_journal
            .read_causally_ordered()
            .await
            .expect("read typed try-map error journal")
            .into_iter()
            .filter(|envelope| envelope.consumes_data_credit())
            .collect::<Vec<_>>();
        assert_eq!(errors.len(), 1, "one terminal error parent is journalled");
        assert_eq!(
            errors[0].envelope.provenance.event.event_type,
            "runtime.stage.processing_failed"
        );
        assert_eq!(
            errors[0].envelope.provenance.event.causality.parent_ids,
            vec![original.envelope.provenance.event.id]
        );
        assert_eq!(
            errors[0].envelope.provenance.event.writer_id,
            WriterId::from(t)
        );
        assert_eq!(errors[0].envelope.provenance.event.flow_context.stage_id, t);
        assert!(matches!(
            &errors[0].envelope.provenance.event.processing.status,
            obzenflow_core::event::status::processing_status::ProcessingStatus::Error {
                kind: Some(obzenflow_core::event::status::processing_status::ErrorKind::Unknown),
                message,
                ..
            } if message == "index zero is invalid"
        ));

        assert!(
            data_journal
                .read_causally_ordered()
                .await
                .expect("read typed try-map data journal")
                .iter()
                .all(|envelope| !envelope.consumes_data_credit()),
            "a failed conversion authors no data fact"
        );
        assert_eq!(
            registry.edge_in_flight(t, k),
            Some(0),
            "a failed conversion consumes no downstream data credit"
        );
        assert_eq!(
            upstream_writer.min_downstream_credit(),
            1,
            "the failed input is acknowledged after its error parent commits"
        );
    }
}

#[tokio::test]
async fn binding_fatal_records_once_and_redacted_in_running_and_draining() {
    const AUTHORITY_CANARY: &str = "credential-canary://user:secret@provider.example";

    for draining in [false, true] {
        let fault = BindingAuthorityFault::binding_mismatch(
            "https://credential-canary.example",
            "chat",
            BindingMismatchKind::Evidence,
        );
        let fatal = fault.stage_fatal();
        assert!(!fatal.detail.contains(AUTHORITY_CANARY));
        assert!(!fatal.detail.contains("credential-canary"));
        let (mut supervisor, mut ctx, registry, s, t, _k, upstream_journal, _data_journal) =
            build_transform_harness(
                |_| BindingFatalHandler {
                    error: HandlerError::Fatal(fatal.clone()),
                },
                1,
                1,
            )
            .await;
        TransformHandler::install_writer_id(
            ctx.resources_mut().unwrap().handler.as_mut().unwrap(),
            WriterId::from(t),
        );

        let upstream_writer = registry.writer(s);
        upstream_writer.reserve(1).expect("seed reserve").commit(1);
        upstream_journal
            .append(
                ChainEventFactory::data_event(
                    WriterId::from(s),
                    "test.binding_fatal_input",
                    std::num::NonZeroU32::MIN,
                    json!({ "value": 1 }),
                ),
                Default::default(),
            )
            .await
            .expect("append binding-fatal input");

        let directive = if draining {
            supervisor
                .dispatch_state(&TransformState::Draining, &mut ctx)
                .await
                .expect("dispatch binding fatal while draining")
        } else {
            supervisor
                .dispatch_state(&TransformState::Running, &mut ctx)
                .await
                .expect("dispatch binding fatal while running")
        };
        assert!(
            matches!(
                directive,
                EventLoopDirective::Transition(TransformEvent::Error(_))
            ),
            "draining={draining}, directive={directive:?}"
        );

        let error_events = ctx
            .resources_mut()
            .unwrap()
            .error_journal
            .read_causally_ordered()
            .await
            .expect("read binding-fatal error journal");
        let fatals = error_events
            .iter()
            .filter_map(|envelope| StageFatalRecorded::try_from_event(&envelope.authored()).ok())
            .collect::<Vec<_>>();
        assert_eq!(fatals.len(), 1, "draining={draining}");
        assert_eq!(fatals[0].code, StageFatalCode::Configuration);
        assert_eq!(
            fatals[0].reason,
            StageFatalReason::EffectPortBindingMismatch
        );
        assert_eq!(fatals[0].input_position, Some(1));
        assert!(fatals[0].detail.contains("invalid_effect_type"));
        let serialized = serde_json::to_string(&error_events).expect("fatal events serialize");
        assert!(!serialized.contains(AUTHORITY_CANARY));
        assert!(!serialized.contains("credential-canary"));
    }
}

#[tokio::test]
async fn transform_rebuild_hold_writes_truncated_eof() {
    for named in [false, true] {
        rebuild_hold_writes_truncated_eof(named).await;
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct HoldInput {
    value: u64,
}

impl TypedPayload for HoldInput {
    const EVENT_TYPE: &'static str = "test.hold_input";
}

#[derive(Clone, Debug, Serialize)]
struct HoldRow {
    value: u64,
}

#[derive(Clone)]
struct HoldRegister(Arc<std::sync::atomic::AtomicUsize>);

#[crate::effects::port]
impl HoldRegister {
    #[effect(type = "test.hold_append", exactly_once, records = reply)]
    fn append(&self, row: &HoldRow) -> Result<u64, crate::effects::EffectError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(row.value)
    }
}

fn hold_row(input: &HoldInput) -> HoldRow {
    HoldRow { value: input.value }
}

#[derive(Debug)]
struct AdmitAllSinkBoundary;

#[async_trait]
impl crate::effects::EffectBoundary for AdmitAllSinkBoundary {
    fn supports_sink_groups(&self) -> bool {
        true
    }

    async fn around_repeatable_effect(
        &self,
        _: &crate::effects::EffectIdentity,
        _: &ChainEvent,
        mut operation: crate::effects::RepeatableEffectOperation,
    ) -> crate::effects::EffectBoundaryReport {
        crate::effects::EffectBoundaryReport {
            outcome: crate::effects::EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _: &crate::effects::EffectIdentity,
        _: &ChainEvent,
        operation: crate::effects::SingleUseEffectOperation,
    ) -> crate::effects::SingleUseEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }
}

async fn hold_sink_harness(
    calls: &Arc<std::sync::atomic::AtomicUsize>,
    history: Option<Arc<crate::effects::EffectHistory>>,
    heartbeat: Option<Arc<crate::stages::common::heartbeat::HeartbeatState>>,
) -> TransformHarness<
    impl crate::stages::common::handlers::UnifiedTransformHandler + Clone + std::fmt::Debug + 'static,
> {
    use crate::commands::{perform, AnswersEffect};
    let port = crate::systems::Port::to(HoldRegister(calls.clone()));
    let declaration =
        AnswersEffect::<crate::effects::Call<HoldRow>>::declaration(&port).expect("declaration");
    let registry = EffectPortRegistry::collect_from_declarations([&declaration])
        .expect("registry")
        .into_run_registry();
    let role = perform(hold_row as fn(&HoldInput) -> HoldRow).through(port);
    let adapter = crate::stages::common::handlers::EffectfulTransformHandlerAdapter::new(
        crate::effects::SinkHandler::<_, HoldInput>::new(role),
        Arc::new(AdmitAllSinkBoundary),
    );
    build_transform_harness_with(
        |_| adapter,
        8,
        8,
        |resources| {
            resources.sink_batch = Some(super::sink_batch::SinkBatch::new(
                8,
                std::time::Duration::ZERO,
            ));
            resources.effect_ports = registry;
            resources.effect_declarations = vec![declaration.runtime_projection()];
            if history.is_some() {
                resources.runtime_execution = crate::execution::RuntimeExecution::new(
                    crate::execution::RuntimeMode::Rebuild {
                        stages: vec![resources.stage_id],
                    },
                    None,
                );
            }
            resources.effect_history = history;
            resources.heartbeat = heartbeat.map(|state| {
                crate::stages::common::heartbeat::spawn_heartbeat(
                    resources.stage_id,
                    resources.stage_name.clone(),
                    Arc::new(crate::metrics::instrumentation::StageInstrumentation::new()),
                    crate::stages::common::heartbeat::new_liveness_snapshots(),
                    state,
                    crate::stages::common::heartbeat::HeartbeatConfig {
                        enabled: false,
                        ..crate::stages::common::heartbeat::HeartbeatConfig::default()
                    },
                    crate::execution::RuntimeExecution::new(
                        crate::execution::RuntimeMode::Live,
                        None,
                    ),
                )
            });
        },
    )
    .await
}

async fn append_hold_inputs(
    registry: &BackpressureRegistry,
    upstream: StageId,
    journal: &Arc<dyn Journal<ChainEvent>>,
    values: std::ops::RangeInclusive<u64>,
) {
    for value in values {
        registry
            .writer(upstream)
            .reserve(1)
            .expect("seed reserve")
            .commit(1);
        journal
            .append(
                ChainEventFactory::data_event(
                    WriterId::from(upstream),
                    HoldInput::EVENT_TYPE,
                    std::num::NonZeroU32::MIN,
                    json!({ "value": value }),
                ),
                Default::default(),
            )
            .await
            .expect("append an input");
    }
}

async fn effect_records_in(
    journal: &Arc<dyn Journal<ChainEvent>>,
) -> Vec<obzenflow_core::event::payloads::effect_payload::EffectRecord> {
    journal
        .read_causally_ordered()
        .await
        .expect("read the data journal")
        .iter()
        .filter_map(|envelope| match &envelope.payload {
            ChainPayload::Execution(ExecutionPayload::EffectRecord(record)) => {
                Some(record.as_ref().clone())
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn fan_in_held_record_reports_wait() {
    use crate::messaging::upstream_subscription::ReaderSelectionPolicy;
    use crate::stages::common::heartbeat::{HeartbeatHandle, HeartbeatState};
    use obzenflow_core::event::observability::StageActivityKind;

    let [web, store] = [StageId::new(), StageId::new()];
    let [web_journal, store_journal] = [web, store].map(|owner| -> Arc<dyn Journal<ChainEvent>> {
        Arc::new(TestJournal::new(JournalOwner::stage(owner)))
    });
    let mut inputs = SubscriptionFactory::new(HashMap::new())
        .bind(&[(web, web_journal.clone()), (store, store_journal)]);
    inputs.reader_selection = ReaderSelectionPolicy::CanonicalMerge;
    let state = HeartbeatState::new(vec![web, store]);
    let heartbeat = HeartbeatHandle::unsampled(state.clone());
    let (mut supervisor, mut ctx, ..) = build_transform_harness_with(
        |_| FilterHandler,
        1,
        1,
        |resources| {
            resources.upstream_subscription_factory = inputs;
            resources.heartbeat = Some(heartbeat);
        },
    )
    .await;
    let waited = || {
        state
            .activity_seconds()
            .get(StageActivityKind::WaitingOnQuietInput)
    };

    supervisor
        .dispatch_state(&TransformState::Running, &mut ctx)
        .await
        .expect("dispatch with both inputs idle");
    assert_eq!(waited(), 0.0);

    web_journal
        .append(
            ChainEventFactory::data_event(
                WriterId::from(web),
                "bp_test.in",
                std::num::NonZeroU32::MIN,
                json!({}),
            ),
            Default::default(),
        )
        .await
        .expect("append an order");
    supervisor
        .dispatch_state(&TransformState::Running, &mut ctx)
        .await
        .expect("dispatch with one input quiet");
    assert!(waited() > 0.0);
}

#[tokio::test]
async fn sink_group_delivery_counts_calling() {
    use crate::stages::common::heartbeat::HeartbeatState;
    use obzenflow_core::event::observability::StageActivityKind;
    let recorded_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let state = HeartbeatState::new(Vec::new());
    let (mut supervisor, mut ctx, registry, s, _t, _k, upstream_journal, _data_journal) =
        hold_sink_harness(&recorded_calls, None, Some(state.clone())).await;
    append_hold_inputs(&registry, s, &upstream_journal, 1..=2).await;
    for _ in 0..8 {
        if recorded_calls.load(Ordering::SeqCst) == 2 {
            break;
        }
        supervisor
            .dispatch_state(&TransformState::Running, &mut ctx)
            .await
            .expect("dispatch a sink input");
    }
    assert_eq!(recorded_calls.load(Ordering::SeqCst), 2);
    assert!(state.activity_seconds().get(StageActivityKind::Calling) > 0.0);
}

#[tokio::test]
async fn rebuild_open_group_commits_before_cancel() {
    use obzenflow_core::event::payloads::flow_control_payload::{EofKind, FlowControlPayload};
    let recorded_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (mut supervisor, mut ctx, registry, s, _t, _k, upstream_journal, data_journal) =
        hold_sink_harness(&recorded_calls, None, None).await;
    append_hold_inputs(&registry, s, &upstream_journal, 1..=2).await;
    for _ in 0..8 {
        if recorded_calls.load(Ordering::SeqCst) == 2 {
            break;
        }
        supervisor
            .dispatch_state(&TransformState::Running, &mut ctx)
            .await
            .expect("dispatch a recorded input");
    }
    let records = effect_records_in(&data_journal).await;
    assert_eq!(records.len(), 2, "the recorded run settles two calls");
    let history = Arc::new(
        crate::effects::EffectHistory::from_records(
            records[0].cursor.recorded_flow_id.clone(),
            records,
        )
        .expect("index the recorded calls"),
    );

    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (mut supervisor, mut ctx, registry, s, _t, _k, upstream_journal, data_journal) =
        hold_sink_harness(&calls, Some(history), None).await;
    append_hold_inputs(&registry, s, &upstream_journal, 1..=3).await;
    let mut directive = None;
    for _ in 0..8 {
        let next = supervisor
            .dispatch_state(&TransformState::Running, &mut ctx)
            .await
            .expect("dispatch a rebuild input");
        if matches!(
            next,
            EventLoopDirective::Transition(TransformEvent::RecordingEnded)
        ) {
            directive = Some(next);
            break;
        }
    }
    assert!(
        directive.is_some(),
        "the third input has no recorded outcome"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(effect_records_in(&data_journal).await.len(), 2);

    let resources = ctx.resources_mut().unwrap();
    for action in [TransformAction::TruncateEnd, TransformAction::ForwardEOF] {
        action.execute_resources(resources).await.unwrap();
    }
    let ends: Vec<EofKind> = data_journal
        .read_causally_ordered()
        .await
        .unwrap()
        .iter()
        .filter_map(|envelope| match &envelope.payload {
            ChainPayload::FlowControl(FlowControlPayload::Eof { kind, .. }) => Some(*kind),
            _ => None,
        })
        .collect();
    assert_eq!(ends, vec![EofKind::Truncated]);
}

fn recording_ended() -> StageFatal {
    StageFatal::new(
        StageFatalCode::Replay,
        StageFatalReason::RecordingEnded,
        "replay reached the end of its recording at stage 't', input 1",
    )
}

fn held_generated_continuation() -> (DirectFactContinuation, DirectFactAdmission) {
    let event = ChainEventFactory::data_event(
        WriterId::from(StageId::new()),
        "test.generated.recording_end",
        std::num::NonZeroU32::MIN,
        json!({}),
    );
    let envelope = JournalRecord::new(JournalWriterId::new(), event);
    let admission = DirectFactAdmission::new(
        envelope.event_type().into(),
        NonZeroU64::new(3).expect("non-zero generated bound"),
    );
    let future = Box::pin(async move {
        Err(Box::new(HandlerError::Held(recording_ended()))
            as Box<dyn std::error::Error + Send + Sync>)
    });
    let start = DirectFactContinuationStart {
        envelope: envelope.into(),
        upstream_stage: None,
        input_position: Some(crate::messaging::upstream_subscription::StageInputPosition(
            1,
        )),
        scope: obzenflow_core::MiddlewareExecutionScope::StrictReplayHandler,
        admission: admission.clone(),
        poll_state: DirectFactPollState::DrivingReconstruction,
    };
    (DirectFactContinuation::new(start, future), admission)
}

#[tokio::test]
async fn generated_rebuild_hold_writes_truncated_eof() {
    use obzenflow_core::event::payloads::flow_control_payload::{EofKind, FlowControlPayload};
    for state in [
        TransformState::<FilterHandler>::Running,
        TransformState::Draining,
    ] {
        let (mut supervisor, mut ctx, _, _, _, _, _, data_journal) =
            build_transform_harness(|_| FilterHandler, 3, 3).await;
        let (continuation, admission) = held_generated_continuation();
        let resources = ctx.resources_mut().unwrap();
        resources.runtime_execution = crate::execution::RuntimeExecution::new(
            crate::execution::RuntimeMode::Rebuild { stages: Vec::new() },
            None,
        );
        resources.direct_fact_continuation = Some(continuation);

        let directive = supervisor.dispatch_state(&state, &mut ctx).await.unwrap();
        assert!(
            matches!(
                directive,
                EventLoopDirective::Transition(TransformEvent::RecordingEnded)
            ),
            "{state:?}: {directive:?}"
        );
        let resources = ctx.resources_mut().unwrap();
        assert!(resources.direct_fact_continuation.is_none());
        assert!(admission.close().is_err(), "the hold closes the admission");
        assert!(
            resources
                .error_journal
                .read_causally_ordered()
                .await
                .unwrap()
                .is_empty(),
            "a held stage records no failure"
        );
        for action in [
            TransformAction::<FilterHandler>::TruncateEnd,
            TransformAction::<FilterHandler>::ForwardEOF,
        ] {
            action.execute_resources(resources).await.unwrap();
        }
        let ends: Vec<EofKind> = data_journal
            .read_causally_ordered()
            .await
            .unwrap()
            .iter()
            .filter_map(|record| match &record.payload {
                ChainPayload::FlowControl(FlowControlPayload::Eof { kind, .. }) => Some(*kind),
                _ => None,
            })
            .collect();
        assert_eq!(ends, vec![EofKind::Truncated], "{state:?}");
    }
}

#[tokio::test]
async fn rebuild_hold_releases_upstream_window() {
    let (_supervisor, mut ctx, registry, s, _t, _k, _upstream_journal, _data_journal) =
        build_transform_harness(|_| held_handler(), 1, 1).await;
    let upstream = registry.writer(s);
    assert_eq!(upstream.min_downstream_credit(), 1);
    TransformAction::<BindingFatalHandler>::ReleaseInputs
        .execute_resources(ctx.resources_mut().unwrap())
        .await
        .unwrap();
    assert_eq!(upstream.min_downstream_credit(), u64::MAX);
}

#[tokio::test]
async fn held_milestone_follows_truncated_end() {
    use crate::stages::common::stage_lifecycle::LifecyclePhase;
    use crate::supervised_base::handler_supervised::SupervisorAction;
    let (supervisor, mut ctx, _registry, _s, _t, _k, _upstream_journal, _data_journal) =
        build_transform_harness(|_| held_handler(), 1, 1).await;
    for from in [TransformState::Running, TransformState::Draining] {
        let mut machine = supervisor.build_state_machine(from);
        let actions = machine
            .handle(TransformEvent::RecordingEnded, &mut ctx)
            .await
            .expect("a running stage holds");
        assert!(matches!(machine.state(), TransformState::Holding));
        assert!(matches!(
            machine.state().lifecycle_phase(),
            LifecyclePhase::Active
        ));
        assert!(
            matches!(
                actions.as_slice(),
                [
                    TransformAction::Host(SupervisorAction::RecordTransition(_)),
                    TransformAction::TruncateEnd,
                    TransformAction::ForwardEOF,
                    TransformAction::ReleaseInputs,
                    TransformAction::Host(SupervisorAction::Emit(TransformEvent::HoldSettled)),
                ]
            ),
            "{actions:?}"
        );
        machine
            .handle(TransformEvent::HoldSettled, &mut ctx)
            .await
            .expect("the hold settles");
        assert!(matches!(machine.state(), TransformState::Held));
        assert!(matches!(
            machine.state().lifecycle_phase(),
            LifecyclePhase::Held
        ));
    }
}

async fn rebuild_hold_writes_truncated_eof(named: bool) {
    use obzenflow_core::event::payloads::flow_control_payload::{
        EofCause, EofKind, FlowControlPayload,
    };
    let (mut supervisor, mut ctx, registry, s, t, _k, upstream_journal, data_journal) =
        build_transform_harness(|_| held_handler(), 1, 1).await;
    TransformHandler::install_writer_id(
        ctx.resources_mut().unwrap().handler.as_mut().unwrap(),
        WriterId::from(t),
    );
    ctx.resources_mut().unwrap().runtime_execution = crate::execution::RuntimeExecution::new(
        crate::execution::RuntimeMode::Rebuild {
            stages: if named { vec![t] } else { Vec::new() },
        },
        None,
    );

    registry
        .writer(s)
        .reserve(1)
        .expect("seed reserve")
        .commit(1);
    upstream_journal
        .append(
            ChainEventFactory::data_event(
                WriterId::from(s),
                "test.rebuild_hold_input",
                std::num::NonZeroU32::MIN,
                json!({ "value": 1 }),
            ),
            Default::default(),
        )
        .await
        .expect("append the held input");

    let directive = supervisor
        .dispatch_state(&TransformState::Running, &mut ctx)
        .await
        .expect("dispatch the held input");
    assert!(
        matches!(
            directive,
            EventLoopDirective::Transition(TransformEvent::RecordingEnded)
        ),
        "{directive:?}"
    );
    let errors = ctx
        .resources_mut()
        .unwrap()
        .error_journal
        .read_causally_ordered()
        .await
        .unwrap();
    assert!(errors.is_empty(), "a held stage records no failure");

    let resources = ctx.resources_mut().unwrap();
    for action in [
        TransformAction::<BindingFatalHandler>::TruncateEnd,
        TransformAction::<BindingFatalHandler>::ForwardEOF,
        TransformAction::<BindingFatalHandler>::ReleaseInputs,
    ] {
        action.execute_resources(resources).await.unwrap();
    }

    let written = data_journal.read_causally_ordered().await.unwrap();
    let ends: Vec<(EofKind, EofCause)> = written
        .iter()
        .filter_map(|envelope| match &envelope.payload {
            ChainPayload::FlowControl(FlowControlPayload::Eof { kind, cause, .. }) => {
                Some((*kind, *cause))
            }
            _ => None,
        })
        .collect();
    assert_eq!(ends, vec![(EofKind::Truncated, EofCause::Input)]);
    assert!(
        matches!(
            &written.last().unwrap().payload,
            ChainPayload::FlowControl(FlowControlPayload::Eof { .. })
        ),
        "nothing follows the truncated end"
    );
}

#[tokio::test]
async fn transport_filtered_data_completes_one_physical_credit_without_handler_delivery() {
    let calls = Arc::new(AtomicU64::new(0));
    let handler_calls = calls.clone();
    let (mut supervisor, mut ctx, registry, s, _t, _k, upstream_journal, _data_journal) =
        build_transform_harness(
            |_| CountingFilterHandler {
                calls: handler_calls,
            },
            1,
            1,
        )
        .await;

    let mut selected = HashMap::new();
    selected.insert(
        s,
        vec![
            crate::messaging::upstream_subscription::SelectedFeedMetadata::new(
                crate::testing::causal_fixture::fact_descriptor("bp_test.selected_a", 1),
                crate::messaging::upstream_subscription::SelectedFeedRole::Input,
            ),
            crate::messaging::upstream_subscription::SelectedFeedMetadata::new(
                crate::testing::causal_fixture::fact_descriptor("bp_test.selected_b", 1),
                crate::messaging::upstream_subscription::SelectedFeedRole::Stream,
            ),
        ],
    );
    let subscription = ctx
        .resources_mut()
        .unwrap()
        .subscription
        .take()
        .expect("allocated subscription");
    ctx.resources_mut().unwrap().subscription =
        Some(subscription.with_selected_feeds(selected).transport_only());

    let upstream_writer = registry.writer(s);
    upstream_writer.reserve(1).expect("seed reserve").commit(1);
    upstream_journal
        .append(
            ChainEventFactory::data_event(
                WriterId::from(s),
                "bp_test.unselected",
                std::num::NonZeroU32::MIN,
                json!({}),
            ),
            Default::default(),
        )
        .await
        .expect("append unselected input");

    let state = TransformState::<CountingFilterHandler>::Running;
    supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch filtered cursor progress");

    assert_eq!(calls.load(Ordering::Relaxed), 0, "handler was not invoked");
    assert_eq!(
        upstream_writer.min_downstream_credit(),
        1,
        "the filtered physical row completed exactly once"
    );
    let subscription = supervisor
        .subscription
        .as_ref()
        .expect("subscription moved");
    assert_eq!(subscription.last_delivered_stage_input_position(), None);
    assert_eq!(subscription.last_delivered_upstream_stage(), None);

    // An empty follow-up poll must not fabricate another completion.
    supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch empty cursor");
    assert_eq!(upstream_writer.min_downstream_credit(), 1);
    assert_eq!(
        registry.edge_in_flight(s, ctx.resources_mut().unwrap().stage_id),
        Some(0)
    );
}

#[tokio::test]
async fn backpressure_ack_uses_subscription_upstream_stage_not_event_writer_id() {
    let (mut supervisor, mut ctx, registry, s, t, _k, upstream_journal, _data_journal) =
        build_transform_harness(|_| FilterHandler, 1, 1).await;

    let upstream_writer = registry.writer(s);
    upstream_writer.reserve(1).expect("seed reserve").commit(1);

    // WriterId is not required to match the topology upstream stage; it can be preserved
    // across stages for attribution. Backpressure MUST still ack the edge based on which
    // upstream journal produced the event.
    let input = ChainEventFactory::data_event(
        WriterId::from(t),
        "bp_test.in",
        std::num::NonZeroU32::MIN,
        json!({}),
    );
    upstream_journal
        .append(input, Default::default())
        .await
        .expect("append input");

    let state = TransformState::<FilterHandler>::Running;
    supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch");

    assert_eq!(
        upstream_writer.min_downstream_credit(),
        1,
        "ack should be based on subscription upstream stage, not event.writer_id"
    );
}

#[tokio::test]
async fn downstream_stall_parks_on_credit_wait_no_hot_loop() {
    tokio::time::pause();

    let (mut supervisor, mut ctx, registry, _s, t, k, _upstream_journal, _data_journal) =
        build_transform_harness(
            |t| ExpandHandler {
                writer_id: WriterId::from(t),
            },
            1,
            1,
        )
        .await;

    // Exhaust downstream credits for this stage so the next reserve will block.
    ctx.resources_mut()
        .unwrap()
        .backpressure_writer
        .reserve(1)
        .expect("seed reserve")
        .commit(1);
    ctx.resources_mut().unwrap().pending_outputs.push_back(
        crate::stages::common::supervision::backpressure_drain::PendingOutput {
            causal: crate::supervised_base::publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(t),
                "bp_test.pending",
                std::num::NonZeroU32::MIN,
                json!({}),
            ),
            scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
    );

    let state = TransformState::<ExpandHandler>::Running;
    let mut task =
        tokio_test::task::spawn(async { supervisor.dispatch_state(&state, &mut ctx).await });

    // Parked on the credit notify: pending across polls, no hot loop, and no
    // timer needed for the wake.
    assert_pending!(task.poll());
    assert_pending!(task.poll());

    // The downstream ack fires the writer's waker; the chunk ends and the
    // loop returns to dispatch_state with no clock advance at all.
    registry.reader(t, k).ack_consumed(1);
    let result = assert_ready!(task.poll());
    assert!(result.is_ok());
    drop(task);

    // The re-entered dispatch flushes the pending output, still with no
    // clock advance: the unblock is ack-driven, never timer-driven.
    let mut task =
        tokio_test::task::spawn(async { supervisor.dispatch_state(&state, &mut ctx).await });
    assert_pending!(task.poll());
    drop(task);
    assert!(
        ctx.resources_mut().unwrap().pending_outputs.is_empty(),
        "ack-driven wake flushed the pending output"
    );

    // Block again: with no ack, one chunk of the credit wait elapses and the
    // loop returns to dispatch_state with the measured wait recorded.
    ctx.resources_mut().unwrap().pending_outputs.push_back(
        crate::stages::common::supervision::backpressure_drain::PendingOutput {
            causal: crate::supervised_base::publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(t),
                "bp_test.pending2",
                std::num::NonZeroU32::MIN,
                json!({}),
            ),
            scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
    );
    let mut task =
        tokio_test::task::spawn(async { supervisor.dispatch_state(&state, &mut ctx).await });
    assert_pending!(task.poll());
    tokio::time::advance(
        crate::stages::common::supervision::backpressure_drain::CONTROL_RESPONSIVENESS_CAP
            + std::time::Duration::from_millis(1),
    )
    .await;
    let result = assert_ready!(task.poll());
    assert!(result.is_ok());
    let waited = registry
        .metrics_snapshot()
        .stage_wait_nanos_total
        .get(&t)
        .copied()
        .unwrap_or(0);
    assert!(
        (250_000_000..300_000_000).contains(&waited),
        "one control-cap chunk of the credit wait recorded, got {waited}"
    );
}

#[tokio::test]
async fn transform_finalization_records_queued_controls_before_terminal_dispatch() {
    for state in [
        TransformState::Failed("archive corruption".into()),
        TransformState::Drained,
    ] {
        let (supervisor, mut ctx, ..) = build_transform_harness(
            |t| ExpandHandler {
                writer_id: WriterId::from(t),
            },
            1,
            1,
        )
        .await;
        let (sender, receiver, watcher) = crate::supervised_base::ChannelBuilder::<
            TransformEvent<ExpandHandler>,
            TransformState<ExpandHandler>,
        >::new()
        .build(state.clone());
        sender.send(TransformEvent::Ready).await.unwrap();
        sender
            .send(TransformEvent::Error("late failure".into()))
            .await
            .unwrap();
        let mut wrapped = crate::supervised_base::HandlerSupervisedWithExternalEvents::new(
            supervisor,
            receiver,
            watcher,
            crate::supervised_base::with_external_events::stage_commands(
                ctx.resources.as_ref().unwrap().data_journal.clone(),
                obzenflow_core::event::provenance::FlowContext::new(
                    ctx.resources.as_ref().unwrap().stage_name.clone(),
                    ctx.resources.as_ref().unwrap().stage_id,
                ),
            ),
        );
        let pending = match &state {
            TransformState::Failed(cause) => TransformState::Failing(cause.clone()),
            TransformState::Drained => TransformState::Finalizing,
            _ => unreachable!(),
        };
        wrapped.close_mailbox(&pending).await.unwrap();
        assert!(matches!(
            wrapped.dispatch_state(&state, &mut ctx).await.unwrap(),
            EventLoopDirective::Terminate
        ));
        assert!(sender.send(TransformEvent::Ready).await.is_err());
        assert!(matches!(
            wrapped.dispatch_state(&state, &mut ctx).await.unwrap(),
            EventLoopDirective::Terminate
        ));
        let records = ctx
            .resources
            .as_ref()
            .unwrap()
            .data_journal
            .read_all_unordered()
            .await
            .unwrap();
        assert_eq!(records.len(), 2);
        assert!(
            matches!(&records[0].payload, ChainPayload::Execution(obzenflow_core::event::payloads::execution_payload::ExecutionPayload::SupervisorCommandDiscarded {
            command, disposition: obzenflow_core::event::CommandDiscardDisposition::ObsoleteControl, ..
        }) if command == "Ready")
        );
        assert!(
            matches!(&records[1].payload, ChainPayload::Execution(obzenflow_core::event::payloads::execution_payload::ExecutionPayload::SupervisorCommandDiscarded {
            terminal_state, disposition: obzenflow_core::event::CommandDiscardDisposition::UnexpectedError, error: Some(error), ..
        }) if terminal_state == pending.variant_name() && error == "late failure")
        );
    }
}

#[tokio::test]
async fn queued_external_event_is_observed_within_one_cap_while_wedged() {
    tokio::time::pause();

    let (supervisor, mut ctx, _registry, _s, t, _k, _upstream_journal, _data_journal) =
        build_transform_harness(
            |t| ExpandHandler {
                writer_id: WriterId::from(t),
            },
            1,
            1,
        )
        .await;

    ctx.resources_mut()
        .unwrap()
        .backpressure_writer
        .reserve(1)
        .expect("seed reserve")
        .commit(1);
    ctx.resources_mut().unwrap().pending_outputs.push_back(
        crate::stages::common::supervision::backpressure_drain::PendingOutput {
            causal: crate::supervised_base::publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(t),
                "bp_test.pending",
                std::num::NonZeroU32::MIN,
                json!({}),
            ),
            scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
    );

    // Wrap the supervisor exactly as the builders do: queued control is
    // delivered by the wrapper at dispatch entry (Poll mode in Running).
    let (sender, receiver, watcher) = crate::supervised_base::ChannelBuilder::<
        TransformEvent<ExpandHandler>,
        TransformState<ExpandHandler>,
    >::new()
    .build(TransformState::Running);
    let mut wrapped = crate::supervised_base::HandlerSupervisedWithExternalEvents::new(
        supervisor,
        receiver,
        watcher,
        crate::supervised_base::with_external_events::stage_commands(
            ctx.resources.as_ref().unwrap().data_journal.clone(),
            obzenflow_core::event::provenance::FlowContext::new(
                ctx.resources.as_ref().unwrap().stage_name.clone(),
                ctx.resources.as_ref().unwrap().stage_id,
            ),
        ),
    );

    let state = TransformState::<ExpandHandler>::Running;
    let mut task =
        tokio_test::task::spawn(async { wrapped.dispatch_state(&state, &mut ctx).await });
    assert_pending!(task.poll());

    // A control event arrives mid-wait. The chunk boundary returns the loop
    // to dispatch_state, and the next entry delivers the queued event, so
    // observation latency is at most one control cap plus one dispatch.
    sender
        .send(TransformEvent::BeginDrain)
        .await
        .expect("send external event");
    tokio::time::advance(
        crate::stages::common::supervision::backpressure_drain::CONTROL_RESPONSIVENESS_CAP
            + std::time::Duration::from_millis(1),
    )
    .await;
    let result = assert_ready!(task.poll());
    assert!(matches!(result, Ok(EventLoopDirective::Continue)));
    drop(task);

    let mut task =
        tokio_test::task::spawn(async { wrapped.dispatch_state(&state, &mut ctx).await });
    let result = assert_ready!(task.poll());
    assert!(
        matches!(
            result,
            Ok(EventLoopDirective::Transition(TransformEvent::BeginDrain))
        ),
        "queued control delivered at the next dispatch entry"
    );
}

#[tokio::test]
async fn wedged_downstream_authors_stalled_fact_and_fails_stage() {
    tokio::time::pause();

    let (mut supervisor, mut ctx, _registry, _s, t, k, _upstream_journal, data_journal) =
        build_transform_harness(
            |t| ExpandHandler {
                writer_id: WriterId::from(t),
            },
            1,
            1,
        )
        .await;

    ctx.resources_mut()
        .unwrap()
        .backpressure_writer
        .reserve(1)
        .expect("seed reserve")
        .commit(1);
    ctx.resources_mut().unwrap().pending_outputs.push_back(
        crate::stages::common::supervision::backpressure_drain::PendingOutput {
            causal: crate::supervised_base::publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(t),
                "bp_test.pending",
                std::num::NonZeroU32::MIN,
                json!({}),
            ),
            scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
    );

    let state = TransformState::<ExpandHandler>::Running;

    // Never ack: each chunk returns the loop to dispatch_state until the
    // continuous stall exhausts the 30s ceiling and the dispatch fails.
    let mut stall_error = None;
    for _ in 0..250 {
        let mut task =
            tokio_test::task::spawn(async { supervisor.dispatch_state(&state, &mut ctx).await });
        let result = match task.poll() {
            std::task::Poll::Ready(result) => result,
            std::task::Poll::Pending => {
                tokio::time::advance(std::time::Duration::from_millis(251)).await;
                assert_ready!(task.poll())
            }
        };
        drop(task);
        match result {
            Ok(_) => continue,
            Err(error) => {
                stall_error = Some(error.to_string());
                break;
            }
        }
    }
    let message = stall_error.expect("the ceiling fails the dispatch");
    assert!(
        message.contains("backpressure.stalled"),
        "unexpected error: {message}"
    );

    // The named fact is in the data journal with the limiting edge, window,
    // ceiling, elapsed wait, and in-flight count.
    let events = data_journal
        .read_all_unordered()
        .await
        .expect("read data journal");
    let stalled = events
        .iter()
        .find_map(|envelope| match &envelope.payload {
            ChainPayload::Execution(ExecutionPayload::Backpressure(
                BackpressureFact::Stalled {
                    upstream,
                    downstream,
                    window,
                    stall_timeout_ms,
                    elapsed_ms,
                    in_flight,
                },
            )) => Some((
                *upstream,
                *downstream,
                *window,
                *stall_timeout_ms,
                *elapsed_ms,
                *in_flight,
            )),
            _ => None,
        })
        .expect("backpressure.stalled fact authored");
    assert_eq!(stalled.0, t);
    assert_eq!(
        stalled.1, k,
        "the limiting edge names the wedged downstream"
    );
    assert_eq!(stalled.2, 1, "window");
    assert_eq!(stalled.3, 30_000, "configured ceiling in ms");
    assert!(stalled.4 >= 30_000, "elapsed covers the ceiling");
    assert_eq!(stalled.5, 1, "one event in flight at expiry");

    let poison_eof = events
        .iter()
        .find_map(|envelope| match &envelope.payload {
            ChainPayload::FlowControl(
                obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::Eof {
                    kind,
                    writer_id,
                    ..
                },
            ) if kind.is_poison() => Some(*writer_id),
            _ => None,
        })
        .expect("backpressure stall passes Jonestown poison EOF downstream");
    assert_eq!(poison_eof, Some(WriterId::from(t)));
}

#[tokio::test]
async fn entry_point_buffers_external_eof_until_scc_quiescent() {
    let (mut supervisor, mut ctx, registry, s, t, u, upstream_journal, _) =
        build_cycle_entry_harness(|_| FilterHandler).await;

    // Simulate in-flight cycle work on u -> t so the buffered EOF cannot be released immediately.
    let u_writer = registry.writer(u);
    u_writer.reserve(1).expect("reserve").commit(1);

    upstream_journal
        .append(
            ChainEventFactory::eof_event(WriterId::from(s), true),
            Default::default(),
        )
        .await
        .expect("append eof");

    let state = TransformState::<FilterHandler>::Running;
    let directive = supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch eof");
    assert!(
        matches!(directive, EventLoopDirective::Continue),
        "expected entry point to buffer EOF and continue"
    );
    assert!(ctx
        .resources_mut()
        .unwrap()
        .buffered_terminal_envelope
        .is_some());
    let original = ctx
        .resources_mut()
        .unwrap()
        .buffered_terminal_envelope
        .as_ref()
        .unwrap()
        .authored()
        .clone();
    assert!(ctx
        .resources_mut()
        .unwrap()
        .external_eofs_received
        .contains(&s));

    let forwarded = ctx
        .resources_mut()
        .unwrap()
        .data_journal
        .read_causally_ordered()
        .await
        .expect("read data journal")
        .into_iter()
        .any(|env| env.is_eof());
    assert!(
        !forwarded,
        "expected EOF not to be forwarded while in-flight"
    );

    // Once the SCC is quiescent, the next dispatch releases the buffered EOF.
    registry.reader(u, t).ack_consumed(1);
    let directive = supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch release");
    assert!(matches!(
        directive,
        EventLoopDirective::Transition(TransformEvent::ReceivedEOF)
    ));

    let forwarded = ctx
        .resources_mut()
        .unwrap()
        .data_journal
        .read_causally_ordered()
        .await
        .expect("read data journal")
        .into_iter()
        .any(|env| env.is_eof());
    assert!(forwarded, "expected EOF to be forwarded after quiescence");
    let rows = ctx
        .resources_mut()
        .unwrap()
        .data_journal
        .read_causally_ordered()
        .await
        .unwrap();
    let forwarded = rows
        .iter()
        .find(|env| env.envelope.provenance.event.id == original.id)
        .expect("released terminal");
    assert_forwarded_control(
        &forwarded.authored(),
        &original,
        t,
        &ctx.resources_mut().unwrap().stage_name,
    );
}

#[tokio::test]
async fn entry_point_buffers_drain_until_scc_quiescent() {
    let (mut supervisor, mut ctx, registry, s, t, u, upstream_journal, _) =
        build_cycle_entry_harness(|_| FilterHandler).await;

    // Simulate in-flight cycle work on u -> t so the buffered Drain cannot be released immediately.
    let u_writer = registry.writer(u);
    u_writer.reserve(1).expect("reserve").commit(1);

    upstream_journal
        .append(
            ChainEventFactory::drain_event(WriterId::from(s)),
            Default::default(),
        )
        .await
        .expect("append drain");

    let state = TransformState::<FilterHandler>::Running;
    let directive = supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch drain");
    assert!(
        matches!(directive, EventLoopDirective::Continue),
        "expected entry point to buffer drain and continue"
    );
    assert!(ctx
        .resources_mut()
        .unwrap()
        .buffered_terminal_envelope
        .is_some());
    let original = ctx
        .resources_mut()
        .unwrap()
        .buffered_terminal_envelope
        .as_ref()
        .unwrap()
        .authored()
        .clone();
    assert!(ctx.resources_mut().unwrap().drain_received);

    let forwarded = ctx
        .resources_mut()
        .unwrap()
        .data_journal
        .read_causally_ordered()
        .await
        .expect("read data journal")
        .into_iter()
        .any(|env| {
            matches!(
                env.payload,
                ChainPayload::FlowControl(
                    obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::Drain
                )
            )
        });
    assert!(
        !forwarded,
        "expected drain not to be forwarded while in-flight"
    );

    // Once the SCC is quiescent, the next dispatch releases the buffered Drain.
    registry.reader(u, t).ack_consumed(1);
    let directive = supervisor
        .dispatch_state(&state, &mut ctx)
        .await
        .expect("dispatch release");
    assert!(matches!(
        directive,
        EventLoopDirective::Transition(TransformEvent::ReceivedEOF)
    ));

    let forwarded = ctx
        .resources_mut()
        .unwrap()
        .data_journal
        .read_causally_ordered()
        .await
        .expect("read data journal")
        .into_iter()
        .any(|env| {
            matches!(
                env.payload,
                ChainPayload::FlowControl(
                    obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::Drain
                )
            )
        });
    assert!(forwarded, "expected drain to be forwarded after quiescence");
    let rows = ctx
        .resources_mut()
        .unwrap()
        .data_journal
        .read_causally_ordered()
        .await
        .unwrap();
    let forwarded = rows
        .iter()
        .find(|env| env.envelope.provenance.event.id == original.id)
        .expect("released terminal");
    assert_forwarded_control(
        &forwarded.authored(),
        &original,
        t,
        &ctx.resources_mut().unwrap().stage_name,
    );
}

#[tokio::test]
async fn generated_continuations_remain_non_quiescent_for_eof_and_drain_completion() {
    tokio::time::pause();

    let (mut eof_supervisor, mut eof_ctx, registry, s, _t, u, upstream_journal, _) =
        build_cycle_entry_harness(|_| FilterHandler).await;
    let u_writer = registry.writer(u);
    u_writer.reserve(1).expect("reserve").commit(1);
    upstream_journal
        .append(
            ChainEventFactory::eof_event(WriterId::from(s), true),
            Default::default(),
        )
        .await
        .expect("append eof");
    let running = TransformState::<FilterHandler>::Running;
    assert!(matches!(
        eof_supervisor
            .dispatch_state(&running, &mut eof_ctx)
            .await
            .expect("buffer eof"),
        EventLoopDirective::Continue
    ));
    registry
        .reader(u, eof_ctx.resources_mut().unwrap().stage_id)
        .ack_consumed(1);

    let (active, release) = generated_continuation(DirectFactPollState::DrivingReconstruction);
    eof_ctx.resources_mut().unwrap().direct_fact_continuation = Some(active);
    let mut active_dispatch = tokio_test::task::spawn(async {
        eof_supervisor.dispatch_state(&running, &mut eof_ctx).await
    });
    assert_pending!(active_dispatch.poll());
    tokio::task::yield_now().await;
    assert_pending!(active_dispatch.poll());
    tokio::time::advance(
        crate::stages::common::supervision::backpressure_drain::CONTROL_RESPONSIVENESS_CAP
            + std::time::Duration::from_millis(1),
    )
    .await;
    assert!(matches!(
        assert_ready!(active_dispatch.poll()),
        Ok(EventLoopDirective::Continue)
    ));
    drop(active_dispatch);
    assert!(
        eof_ctx
            .resources_mut()
            .unwrap()
            .direct_fact_continuation
            .is_some(),
        "an active generated future must prevent clean EOF release"
    );
    assert!(
        eof_ctx
            .resources_mut()
            .unwrap()
            .buffered_terminal_envelope
            .is_some(),
        "the authored EOF remains buffered while generated work is active"
    );

    release.notify_one();
    assert!(matches!(
        eof_supervisor
            .dispatch_state(&running, &mut eof_ctx)
            .await
            .expect("complete generated continuation"),
        EventLoopDirective::Continue
    ));
    assert!(eof_ctx
        .resources_mut()
        .unwrap()
        .direct_fact_continuation
        .is_none());
    assert!(matches!(
        eof_supervisor
            .dispatch_state(&running, &mut eof_ctx)
            .await
            .expect("release buffered eof"),
        EventLoopDirective::Transition(TransformEvent::ReceivedEOF)
    ));

    let (mut drain_supervisor, mut drain_ctx, _registry, _s, _t, _k, _, _) =
        build_transform_harness(|_| FilterHandler, 3, 3).await;
    drain_supervisor.subscription = None;
    drain_ctx.resources_mut().unwrap().subscription = None;
    drain_ctx
        .resources_mut()
        .unwrap()
        .backpressure_writer
        .reserve(1)
        .expect("occupy one of three credits")
        .commit(1);
    let (parked, _release) = generated_continuation(DirectFactPollState::FreshUnpolled);
    drain_ctx.resources_mut().unwrap().direct_fact_continuation = Some(parked);
    let draining = TransformState::<FilterHandler>::Draining;
    let mut parked_dispatch = tokio_test::task::spawn(async {
        drain_supervisor
            .dispatch_state(&draining, &mut drain_ctx)
            .await
    });
    assert_pending!(parked_dispatch.poll());
    tokio::task::yield_now().await;
    assert_pending!(parked_dispatch.poll());
    tokio::time::advance(
        crate::stages::common::supervision::backpressure_drain::CONTROL_RESPONSIVENESS_CAP
            + std::time::Duration::from_millis(1),
    )
    .await;
    assert!(matches!(
        assert_ready!(parked_dispatch.poll()),
        Ok(EventLoopDirective::Continue)
    ));
    drop(parked_dispatch);
    assert!(
        drain_ctx
            .resources_mut()
            .unwrap()
            .direct_fact_continuation
            .is_some(),
        "a credit-parked admission must prevent DrainComplete"
    );
}

async fn drain_cycle_entry_to_closing(
    supervisor: &mut TransformSupervisor<FilterHandler>,
    ctx: &mut TransformContext<FilterHandler>,
    upstream_journal: &Arc<dyn Journal<ChainEvent>>,
    s: StageId,
) {
    upstream_journal
        .append(
            ChainEventFactory::eof_event(WriterId::from(s), true),
            Default::default(),
        )
        .await
        .expect("append eof");
    let running = TransformState::<FilterHandler>::Running;
    assert!(matches!(
        supervisor
            .dispatch_state(&running, ctx)
            .await
            .expect("buffer eof"),
        EventLoopDirective::Continue
    ));
    assert!(matches!(
        supervisor
            .dispatch_state(&running, ctx)
            .await
            .expect("release eof"),
        EventLoopDirective::Transition(TransformEvent::ReceivedEOF)
    ));
    assert!(matches!(
        supervisor
            .dispatch_state(&TransformState::Draining, ctx)
            .await
            .expect("drain"),
        EventLoopDirective::Transition(TransformEvent::CycleDrained)
    ));
}

#[tokio::test]
async fn entry_point_reads_its_cycle_to_its_end_before_closing() {
    let (mut supervisor, mut ctx, _registry, s, t, u, upstream_journal, internal_journal) =
        build_cycle_entry_harness(|_| FilterHandler).await;
    drain_cycle_entry_to_closing(&mut supervisor, &mut ctx, &upstream_journal, s).await;

    let closing = TransformState::<FilterHandler>::ClosingCycle;
    assert!(matches!(
        supervisor
            .dispatch_state(&closing, &mut ctx)
            .await
            .expect("wait for the cycle"),
        EventLoopDirective::Continue
    ));

    let mut cycle_eof = ChainEventFactory::eof_event(WriterId::from(u), true);
    if let ChainPayload::FlowControl(
        obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::Eof {
            writer_seq,
            ..
        },
    ) = &mut cycle_eof.payload
    {
        *writer_seq = Some(obzenflow_core::event::types::SeqNo(0));
    }
    internal_journal
        .append(cycle_eof, Default::default())
        .await
        .expect("append the cycle's eof");

    assert!(matches!(
        supervisor
            .dispatch_state(&closing, &mut ctx)
            .await
            .expect("read the cycle's eof"),
        EventLoopDirective::Continue
    ));
    assert!(matches!(
        supervisor
            .dispatch_state(&closing, &mut ctx)
            .await
            .expect("close the cycle"),
        EventLoopDirective::Transition(TransformEvent::CycleClosed)
    ));

    let rows = ctx
        .resources_mut()
        .unwrap()
        .data_journal
        .read_causally_ordered()
        .await
        .expect("read data journal");
    assert!(
        rows.iter().any(|row| matches!(
            &row.payload,
            ChainPayload::Execution(ExecutionPayload::ContractStatus {
                upstream,
                reader,
                pass: true,
                ..
            }) if *upstream == u && *reader == t
        )),
        "the edge back into the entry point records a passing verdict"
    );
}

#[tokio::test]
async fn entry_point_fails_on_a_cycle_row_after_its_cycle_closed() {
    let (mut supervisor, mut ctx, _registry, s, _t, u, upstream_journal, internal_journal) =
        build_cycle_entry_harness(|_| FilterHandler).await;
    drain_cycle_entry_to_closing(&mut supervisor, &mut ctx, &upstream_journal, s).await;

    internal_journal
        .append(
            ChainEventFactory::data_event(
                WriterId::from(u),
                "cycle.iteration",
                std::num::NonZeroU32::MIN,
                json!({}),
            ),
            Default::default(),
        )
        .await
        .expect("append a late cycle row");

    match supervisor
        .dispatch_state(&TransformState::ClosingCycle, &mut ctx)
        .await
        .expect("read the late row")
    {
        EventLoopDirective::Transition(TransformEvent::Error(message)) => assert_eq!(
            message,
            "transform 't' read a row from 'u' after its cycle closed"
        ),
        other => panic!("expected the late row to fail the stage, got {other:?}"),
    }
}

#[test]
fn quiescence_needs_two_identical_passes_with_nothing_in_flight() {
    let counts = |written, read| EdgeCounts { written, read };
    let idle = [counts(5, 5), counts(4, 4)];
    assert!(cycle_is_quiescent(&idle, &idle));
    assert!(
        !cycle_is_quiescent(&idle, &[counts(6, 5), counts(4, 4)]),
        "a row admitted between passes is in flight"
    );
    assert!(
        !cycle_is_quiescent(&idle, &[counts(6, 6), counts(4, 4)]),
        "a row that moved between passes breaks agreement"
    );
    let busy = [counts(5, 4), counts(4, 4)];
    assert!(
        !cycle_is_quiescent(&busy, &busy),
        "agreeing passes with a row in flight"
    );
}

mod measurements {
    use super::super::direct_fact_continuation;
    use super::super::sink_batch::SinkBatch;
    use super::*;
    use crate::effects::{Call, EffectError, SinkHandler};
    use crate::messaging::upstream_subscription::StageInputPosition;
    use crate::stages::common::handlers::{
        EffectfulTransformHandlerAdapter, UnifiedTransformHandler,
    };
    use crate::systems::Port;
    use crate::testing::causal_fixture::committed_input;
    use obzenflow_core::event::observability::{CaptureReason, TimingMeasurements};
    use obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload;
    use obzenflow_core::time::MetricsDuration;
    use std::fmt::Debug;
    use std::num::NonZeroU32;
    use std::ops::RangeInclusive;
    use std::time::Duration;

    fn bound<H>(resources: &mut TransformResources<H>)
    where
        H: UnifiedTransformHandler + Clone + Debug + Send + Sync + 'static,
    {
        resources.instrumentation.bind_observations(
            resources.flow_id,
            resources.stage_id.into(),
            &resources.runtime_execution,
        );
    }

    fn timing<H>(ctx: &mut TransformContext<H>) -> TimingMeasurements
    where
        H: UnifiedTransformHandler + Clone + Debug + Send + Sync + 'static,
    {
        ctx.resources_mut()
            .unwrap()
            .instrumentation
            .capture_observability(CaptureReason::Record)
            .unwrap()
            .runtime
            .unwrap()
            .timing
            .unwrap()
    }

    fn input(s: StageId) -> ChainEvent {
        ChainEventFactory::data_event(WriterId::from(s), "bp_test.in", NonZeroU32::MIN, json!({}))
    }

    const CREDIT_WAIT: Duration = Duration::from_millis(60);

    async fn expanded_after_credit_wait() -> (TimingMeasurements, Vec<ChainEvent>) {
        let (mut supervisor, mut ctx, registry, s, t, k, upstream_journal, data_journal) =
            build_transform_harness_with(
                |t| ExpandHandler {
                    writer_id: WriterId::from(t),
                },
                1,
                1,
                bound,
            )
            .await;
        registry
            .writer(s)
            .reserve(1)
            .expect("seed reserve")
            .commit(1);
        upstream_journal
            .append(input(s), Default::default())
            .await
            .unwrap();
        let state = TransformState::<ExpandHandler>::Running;
        supervisor.dispatch_state(&state, &mut ctx).await.unwrap();
        assert_eq!(ctx.resources_mut().unwrap().pending_outputs.len(), 1);
        assert_eq!(timing(&mut ctx).success.processing_time_count, 0);
        tokio::time::sleep(CREDIT_WAIT).await;
        registry.reader(t, k).ack_consumed(1);
        supervisor.dispatch_state(&state, &mut ctx).await.unwrap();
        let outputs = data_journal
            .read_causally_ordered()
            .await
            .unwrap()
            .into_iter()
            .filter(|record| record.consumes_data_credit())
            .map(|record| record.authored())
            .collect();
        (timing(&mut ctx), outputs)
    }

    #[tokio::test]
    async fn transform_output_credit_wait_counts_duration() {
        let (timing, outputs) = expanded_after_credit_wait().await;
        assert_eq!(outputs.len(), 2);
        assert_eq!(timing.success.processing_time_count, 1);
        assert!(timing.success.processing_time_sum_nanos >= CREDIT_WAIT.as_nanos() as u64);
    }

    #[tokio::test]
    async fn transform_earlier_outputs_omit_processing_time() {
        let (_, outputs) = expanded_after_credit_wait().await;
        let times: Vec<_> = outputs
            .iter()
            .map(|output| {
                output
                    .envelope
                    .observability
                    .as_ref()
                    .unwrap()
                    .processing_time
            })
            .collect();
        assert!(times[0].is_none());
        assert!(times[1].unwrap() >= MetricsDuration::from_millis(60));
    }

    #[tokio::test]
    async fn transform_handler_error_counts_error_duration() {
        let (mut supervisor, mut ctx, registry, s, t, _, upstream_journal, _) =
            build_transform_harness_with(
                |_| {
                    TypedTransformHandlerAdapter::new(TryMapTyped::new(
                        |value: FallibleTypedValue| -> Result<FallibleTypedValue, &'static str> {
                            if value.index == 0 {
                                Err("index zero is invalid")
                            } else {
                                Ok(value)
                            }
                        },
                    ))
                },
                1,
                1,
                bound,
            )
            .await;
        TransformHandler::install_writer_id(
            ctx.resources_mut().unwrap().handler.as_mut().unwrap(),
            WriterId::from(t),
        );
        registry
            .writer(s)
            .reserve(1)
            .expect("seed reserve")
            .commit(1);
        upstream_journal
            .append(
                ChainEventFactory::data_event(
                    WriterId::from(s),
                    FallibleTypedValue::event_type_name(),
                    FallibleTypedValue::payload_schema_version(),
                    json!({ "index": 0 }),
                ),
                Default::default(),
            )
            .await
            .unwrap();
        supervisor
            .dispatch_state(&TransformState::Running, &mut ctx)
            .await
            .unwrap();
        let timing = timing(&mut ctx);
        assert_eq!(timing.success.processing_time_count, 0);
        assert_eq!(timing.error.unwrap().processing_time_count, 1);
    }

    #[tokio::test]
    async fn filter_dropped_input_publishes_duration() {
        let (mut supervisor, mut ctx, registry, s, _, _, upstream_journal, data_journal) =
            build_transform_harness_with(|_| FilterHandler, 1, 1, bound).await;
        registry
            .writer(s)
            .reserve(1)
            .expect("seed reserve")
            .commit(1);
        upstream_journal
            .append(input(s), Default::default())
            .await
            .unwrap();
        supervisor
            .dispatch_state(&TransformState::<FilterHandler>::Running, &mut ctx)
            .await
            .unwrap();
        let report = data_journal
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

    #[derive(Clone, Debug, Serialize)]
    struct GroupRow {
        value: u64,
    }

    fn group_row(input: &HoldInput) -> GroupRow {
        GroupRow { value: input.value }
    }

    #[derive(Clone)]
    struct RefusingRegister;

    #[crate::effects::port]
    impl RefusingRegister {
        #[effect(type = "test.refusing_append", exactly_once, records = reply)]
        fn append(&self, row: &GroupRow) -> Result<u64, EffectError> {
            if row.value.is_multiple_of(2) {
                Err(EffectError::Permanent("refused".to_string()))
            } else {
                Ok(row.value)
            }
        }
    }

    async fn refusing_group_timing(values: RangeInclusive<u64>) -> TimingMeasurements {
        use crate::commands::{perform, AnswersEffect};
        let port = Port::to(RefusingRegister);
        let declaration = AnswersEffect::<Call<GroupRow>>::declaration(&port).expect("declaration");
        let ports = EffectPortRegistry::collect_from_declarations([&declaration])
            .expect("registry")
            .into_run_registry();
        let role = perform(group_row as fn(&HoldInput) -> GroupRow).through(port);
        let adapter = EffectfulTransformHandlerAdapter::new(
            SinkHandler::<_, HoldInput>::new(role),
            Arc::new(AdmitAllSinkBoundary),
        );
        let (mut supervisor, mut ctx, registry, s, _, _, upstream_journal, _) =
            build_transform_harness_with(
                |_| adapter,
                8,
                8,
                |resources| {
                    resources.sink_batch = Some(SinkBatch::new(8, Duration::ZERO));
                    resources.effect_ports = ports;
                    resources.effect_declarations = vec![declaration.runtime_projection()];
                    bound(resources);
                },
            )
            .await;
        let inputs = values.clone().count() as u64;
        append_hold_inputs(&registry, s, &upstream_journal, values).await;
        for _ in 0..8 {
            let timing = timing(&mut ctx);
            if timing.success.processing_time_count
                + timing.error.map_or(0, |error| error.processing_time_count)
                > 0
            {
                break;
            }
            supervisor
                .dispatch_state(&TransformState::Running, &mut ctx)
                .await
                .expect("dispatch a sink input");
        }
        assert_eq!(
            ctx.resources_mut()
                .unwrap()
                .instrumentation
                .events_processed_total
                .load(Ordering::Relaxed),
            inputs,
            "one group call delivers every input"
        );
        timing(&mut ctx)
    }

    #[tokio::test]
    async fn sink_group_partial_refusal_counts_success() {
        let timing = refusing_group_timing(1..=2).await;
        assert_eq!(timing.success.processing_time_count, 1);
        assert!(timing.error.is_none());
    }

    #[tokio::test]
    async fn sink_group_all_refused_counts_error() {
        let timing = refusing_group_timing(2..=2).await;
        assert_eq!(timing.success.processing_time_count, 0);
        assert_eq!(timing.error.unwrap().processing_time_count, 1);
    }

    #[tokio::test]
    async fn transform_first_credit_wait_counts_duration() {
        let (mut supervisor, mut ctx, registry, _, t, k, _, _) =
            build_transform_harness_with(|_| FilterHandler, 1, 3, bound).await;
        registry
            .writer(t)
            .reserve(3)
            .expect("fill window")
            .commit(3);
        let event = ChainEventFactory::data_event(
            WriterId::from(StageId::new()),
            "test.generated.lease",
            NonZeroU32::MIN,
            json!({}),
        );
        let envelope = committed_input(JournalWriterId::new(), event);
        let admission = DirectFactAdmission::new(
            envelope.event_type().into(),
            NonZeroU64::new(3).expect("non-zero generated bound"),
        );
        ctx.resources_mut().unwrap().direct_fact_continuation = Some(DirectFactContinuation::new(
            DirectFactContinuationStart {
                envelope: envelope.into(),
                upstream_stage: None,
                input_position: Some(StageInputPosition(1)),
                scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
                admission,
                poll_state: DirectFactPollState::FreshUnpolled,
            },
            Box::pin(async { Ok(Vec::new()) }),
        ));
        let flow_context = Arc::clone(&ctx.resources_mut().unwrap().flow_context);
        direct_fact_continuation::service(
            &mut supervisor,
            ctx.resources_mut().unwrap(),
            &flow_context,
        )
        .await
        .unwrap();
        assert!(ctx
            .resources_mut()
            .unwrap()
            .direct_fact_continuation
            .is_some());
        tokio::time::sleep(CREDIT_WAIT).await;
        registry.reader(t, k).ack_consumed(3);
        while ctx
            .resources_mut()
            .unwrap()
            .direct_fact_continuation
            .is_some()
        {
            direct_fact_continuation::service(
                &mut supervisor,
                ctx.resources_mut().unwrap(),
                &flow_context,
            )
            .await
            .unwrap();
        }
        let timing = timing(&mut ctx);
        assert_eq!(timing.success.processing_time_count, 1);
        assert!(timing.success.processing_time_sum_nanos >= CREDIT_WAIT.as_nanos() as u64);
    }
}

#[tokio::test]
async fn transform_transitions_write_ordered_facts() {
    use crate::supervised_base::handler_supervised::SupervisorAction;
    use obzenflow_core::event::payloads::supervisor_transition::{
        SupervisorEventName as V, SupervisorStateName as N,
    };
    let (supervisor, mut ctx, ..) = build_transform_harness(|_| held_handler(), 1, 1).await;
    let mut facts = Vec::new();
    for (initial, events) in [
        (
            TransformState::Created,
            vec![
                TransformEvent::Initialize,
                TransformEvent::InitializationCompleted,
                TransformEvent::Ready,
                TransformEvent::ActivationCompleted,
                TransformEvent::ReceivedEOF,
                TransformEvent::ReceivedEOF,
                TransformEvent::CycleDrained,
                TransformEvent::CycleClosed,
                TransformEvent::FinalizationCompleted,
            ],
        ),
        (
            TransformState::Running,
            vec![
                TransformEvent::RecordingEnded,
                TransformEvent::HoldSettled,
                TransformEvent::Error("held".into()),
                TransformEvent::TerminationSettled,
            ],
        ),
        (
            TransformState::Running,
            vec![
                TransformEvent::BeginDrain,
                TransformEvent::DrainComplete,
                TransformEvent::Error("settling".into()),
            ],
        ),
    ] {
        let mut machine = supervisor.build_state_machine(initial);
        for event in events {
            let actions = machine.handle(event, &mut ctx).await.unwrap();
            let recorded =
                SupervisorAction::recorded_first(actions.into_iter().map(|action| match action {
                    TransformAction::Host(host) => Some(host),
                    _ => None,
                }));
            facts.extend(recorded.map(|fact| (fact.from_state, fact.event, fact.to_state)));
        }
    }
    assert_eq!(
        facts,
        [
            (N::Created, V::Initialize, N::Initializing),
            (N::Initializing, V::InitializationCompleted, N::Initialized),
            (N::Initialized, V::Ready, N::Starting),
            (N::Starting, V::ActivationCompleted, N::Running),
            (N::Running, V::ReceivedEof, N::Draining),
            (N::Draining, V::CycleDrained, N::ClosingCycle),
            (N::ClosingCycle, V::CycleClosed, N::Finalizing),
            (N::Running, V::RecordingEnded, N::Holding),
            (N::Holding, V::HoldSettled, N::Held),
            (N::Held, V::Error, N::Failing),
            (N::Running, V::BeginDrain, N::Draining),
            (N::Draining, V::DrainComplete, N::Finalizing),
        ]
    );
}

#[tokio::test]
async fn unhandled_event_omits_fact() {
    let (supervisor, mut ctx, ..) = build_transform_harness(|_| held_handler(), 1, 1).await;
    let mut machine = supervisor.build_state_machine(TransformState::Running);
    let actions = machine
        .handle(TransformEvent::Initialize, &mut ctx)
        .await
        .unwrap();
    assert!(actions.is_empty());
    assert_eq!(machine.state(), &TransformState::Running);
}

#[tokio::test]
async fn drained_transform_writes_no_terminal_fact() {
    let (supervisor, mut ctx, ..) = build_transform_harness(|_| held_handler(), 1, 1).await;
    let mut machine = supervisor.build_state_machine(TransformState::Finalizing);
    let actions = machine
        .handle(TransformEvent::FinalizationCompleted, &mut ctx)
        .await
        .unwrap();
    assert!(actions.is_empty());
    assert_eq!(machine.state(), &TransformState::Drained);
}

#[tokio::test]
async fn strict_replay_fact_omits_context() {
    use crate::execution::{RuntimeExecution, RuntimeMode};
    use obzenflow_core::event::payloads::supervisor_transition::{
        SupervisorEventName, SupervisorStateName, SupervisorTransitionFact,
    };
    let fact = SupervisorTransitionFact {
        from_state: SupervisorStateName::Running,
        event: SupervisorEventName::ReceivedEof,
        to_state: SupervisorStateName::Draining,
    };
    let mut observed = Vec::new();
    for mode in [RuntimeMode::Live, RuntimeMode::Replay] {
        let (supervisor, mut ctx, .., data_journal) =
            build_transform_harness(|_| held_handler(), 1, 1).await;
        let resources = ctx.resources_mut().unwrap();
        resources.runtime_execution = RuntimeExecution::new(mode, None);
        resources.instrumentation.bind_observations(
            resources.flow_id,
            resources.stage_id.into(),
            &resources.runtime_execution,
        );
        supervisor.transition_record(&ctx, fact).await.unwrap();
        let records = data_journal.read_causally_ordered().await.unwrap();
        observed.push(records.last().unwrap().envelope.observability.is_some());
    }
    assert_eq!(observed, [true, false]);
}

#[derive(Clone, Debug, Serialize)]
struct Prompt;

struct ChatModel;

#[crate::effects::port]
impl ChatModel {
    #[effect(type = "test.chat", at_least_once, records = reply)]
    fn complete(&self, _: &Prompt) -> Result<(), crate::effects::EffectError> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn parked_call_cancel_attaches_in_flight() {
    use crate::commands::AnswersEffect;
    use crate::effects::{Call, Port};
    use crate::stages::common::stage_handle::STOP_REASON_USER_STOP;
    use crate::supervised_base::handler_supervised::SupervisorAction;
    use obzenflow_core::event::observability::ObservationRecord;
    let (mut supervisor, mut ctx, .., data_journal) =
        build_transform_harness(|_| FilterHandler, 3, 3).await;
    let resources = ctx.resources_mut().unwrap();
    resources.instrumentation.bind_observations(
        resources.flow_id,
        resources.stage_id.into(),
        &resources.runtime_execution,
    );
    let chat = AnswersEffect::<Call<Prompt>>::declaration(&Port::to(ChatModel)).unwrap();
    resources.instrumentation.bind_unit_calls(
        &crate::metrics::unit_calls::UnitCalls::new("t".into()),
        StageType::Transform,
        &[chat],
    );
    let counter = resources.instrumentation.call_counter("test.chat").unwrap();
    resources.direct_fact_continuation = Some(continuation_of(
        DirectFactPollState::DrivingReconstruction,
        async move {
            let _call = counter.start_call();
            std::future::pending().await
        },
    ));
    supervisor
        .dispatch_state(&TransformState::Running, &mut ctx)
        .await
        .expect("the stage parks the call");

    let mut machine = supervisor.build_state_machine(TransformState::Running);
    let actions = machine
        .handle(
            TransformEvent::Error(STOP_REASON_USER_STOP.into()),
            &mut ctx,
        )
        .await
        .unwrap();
    assert!(matches!(machine.state(), TransformState::Cancelling(_)));
    let stop = actions
        .iter()
        .find_map(|action| match action {
            TransformAction::Host(SupervisorAction::RecordTransition(fact)) => Some(*fact),
            _ => None,
        })
        .expect("the stop records its transition");
    supervisor.transition_record(&ctx, stop).await.unwrap();

    let records = data_journal.read_causally_ordered().await.unwrap();
    let attached = records.last().unwrap().envelope.observability.as_ref();
    let in_flight: Vec<_> = attached
        .expect("the transition carries a capture")
        .records
        .iter()
        .filter_map(|record| match record {
            ObservationRecord::EffectCallMeasurements(calls) => Some(calls.in_flight),
            _ => None,
        })
        .collect();
    assert_eq!(in_flight, [1]);
}
