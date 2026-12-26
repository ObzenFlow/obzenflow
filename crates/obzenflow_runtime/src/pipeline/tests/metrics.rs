// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Pipeline metrics preparation, topology metadata and child lifetime coordination.

#[cfg(test)]
use crate::id_conversions::StageIdExt;
use crate::pipeline::fsm::{PipelineAction, PipelineFsmEvent, PipelineFsmState};
#[cfg(test)]
use crate::pipeline::metrics::composite_boundaries_from_topology;
use crate::pipeline::tests::support::{
    make_context, make_fsm_context, new_stage_journal, new_system_journal, owned_test_stage,
    source_sink_topology_with_source, test_context, ControlledJournal, DiscardSnapshots, StartGate,
    TerminalAppendGate,
};
use crate::pipeline::PipelineState;
use crate::supervised_base::{ChannelBuilder, SupervisorHandle};
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::payloads::system_payload::{
    MetricsCoordinationEvent as MetricsFact, PipelineLifecycleEvent as PipelineFact,
    SystemPayload as SystemFact,
};
use obzenflow_core::event::provenance::ExecutionAccounting;
use obzenflow_core::event::{
    ChainEvent, MetricsCoordinationEvent, SystemEvent, SystemEventFactory, SystemPayload,
};
use obzenflow_core::journal::factory::FlowJournalFactory;
use obzenflow_core::journal::Journal;
use obzenflow_core::metrics::{AppMetricsSnapshot, InfraMetricsSnapshot, MetricsSnapshotExporter};
use obzenflow_core::{FlowId, StageId, SystemId};
use obzenflow_fsm::FsmAction;
#[cfg(test)]
use obzenflow_topology::{
    BoundarySpec, CompositeBoundaryRef, DirectedEdge, EdgeKind, StageInfo,
    StageType as TopologyStageType, SubgraphInternalEdge, Topology, TopologySubgraphInfo,
};
use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;

#[derive(Default)]
struct RecordingSnapshots(std::sync::Mutex<Vec<AppMetricsSnapshot>>);
impl MetricsSnapshotExporter for RecordingSnapshots {
    fn publish_app_snapshot(&self, value: AppMetricsSnapshot) {
        self.0.lock().unwrap().push(value);
    }
    fn publish_infra_snapshot(&self, _value: InfraMetricsSnapshot) {}
}

#[test]
fn retry_attachment_topology_seeds_unit() {
    use crate::metrics::control_fold::SeededUnits;
    use crate::metrics::MetricsStore;
    use crate::pipeline::metrics::control_units;
    use obzenflow_core::event::provenance::RetryAccounting;
    use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
    use obzenflow_topology::{
        MiddlewareAttachmentInfo, MiddlewareAttachmentKey, MiddlewareAuthoredSite,
        MiddlewareDetailsInfo, MiddlewareInfo, MiddlewareOperation,
    };

    let attachment = |key: u8, details: MiddlewareDetailsInfo| {
        MiddlewareInfo::try_new(vec![MiddlewareAttachmentInfo {
            key: MiddlewareAttachmentKey::from_bytes([key; 16]),
            label: "payments".into(),
            authored_site: MiddlewareAuthoredSite::Effect {
                effect_type: "payment.authorize".into(),
            },
            operation: MiddlewareOperation::Effect {
                effect_type: "payment.authorize".into(),
            },
            details,
        }])
        .unwrap()
    };
    let ids: Vec<_> = (1_u128..=3)
        .map(|value| obzenflow_topology::StageId::from_bytes(value.to_be_bytes()))
        .collect();
    let topology = Topology::new_unvalidated(
        vec![
            StageInfo::new(ids[0], "authorize_payment", TopologyStageType::Transform)
                .with_middleware(attachment(
                    1,
                    MiddlewareDetailsInfo::Retry(Default::default()),
                )),
            StageInfo::new(ids[1], "allocate_stock", TopologyStageType::Transform).with_middleware(
                attachment(2, MiddlewareDetailsInfo::CircuitBreaker(Default::default())),
            ),
            StageInfo::new(ids[2], "validate_order", TopologyStageType::Transform),
        ],
        vec![
            DirectedEdge::new(ids[2], ids[0], EdgeKind::Forward),
            DirectedEdge::new(ids[0], ids[1], EdgeKind::Forward),
        ],
    )
    .unwrap();
    let stages: Vec<StageId> = ids
        .iter()
        .map(|id| StageId::from_topology_id(*id))
        .collect();

    let unit = |stage: StageId| {
        ControlUnit::new(
            ControlUnitOwner::Stage(stage),
            ControlSurface::of_call(StageType::Transform, &"payment.authorize".into()),
        )
    };
    let units = control_units(&topology);
    assert_eq!(
        units,
        SeededUnits {
            breakers: [unit(stages[1])].into(),
            limiters: Default::default(),
            retries: [(unit(stages[0]), stages[0])].into(),
            several_callers: Default::default(),
            calls: Default::default(),
        }
    );

    let mut store = MetricsStore::default();
    store.seed_control_units(units);
    assert_eq!(
        store.retry_by_stage(),
        HashMap::from([((unit(stages[0]), stages[0]), RetryAccounting::default())])
    );
}

#[test]
fn effect_unit_seeded_returns_zeros() {
    use crate::metrics::control_fold::ControlFold;
    use crate::pipeline::metrics::control_units;
    use obzenflow_core::event::observability::EffectCallMeasurements;
    use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
    use obzenflow_topology::{
        Acks, AskRequest, DeliverRequest, ExternalPortInfo, PortRelationInfo, ReadRequest,
        RequestGuarantee, RequestOutcome, StageSubgraphMembership,
    };

    let port = |relation: PortRelationInfo| {
        vec![ExternalPortInfo {
            port: "provider".try_into().unwrap(),
            system: "digest::Provider".try_into().unwrap(),
            instance: 1,
            address: None,
            relation,
        }]
    };
    let chat = "obzenflow.ai.chat_completion";
    let ask = || PortRelationInfo::Asks {
        acks: Acks::System,
        requests: vec![AskRequest {
            effect_type: chat.try_into().unwrap(),
            method: None,
            guarantee: RequestGuarantee::AtLeastOnce,
            outcome: RequestOutcome::RecordedReply,
        }],
    };
    let read = PortRelationInfo::Reads {
        requests: vec![ReadRequest {
            effect_type: "hn.top_stories".try_into().unwrap(),
            method: None,
        }],
    };
    let deliver = PortRelationInfo::Delivers {
        acks: Acks::None,
        requests: vec![DeliverRequest {
            effect_type: "obzenflow.console.output".try_into().unwrap(),
            method: None,
            guarantee: RequestGuarantee::AtLeastOnce,
        }],
    };
    let ids: Vec<_> = (1_u128..=4)
        .map(|value| obzenflow_topology::StageId::from_bytes(value.to_be_bytes()))
        .collect();
    let stage = |id, name: &str, stage_type, ports| {
        let mut info = StageInfo::new(id, name, stage_type);
        info.ports = ports;
        info
    };
    let member = |id, name: &str, role: &str| {
        stage(id, name, TopologyStageType::Transform, port(ask())).with_subgraph(
            StageSubgraphMembership::new(
                "ai_map_reduce:digest",
                "ai_map_reduce",
                "digest",
                role,
                0,
                false,
                false,
            ),
        )
    };
    let topology = Topology::new_unvalidated(
        vec![
            stage(
                ids[0],
                "hn_stories",
                TopologyStageType::FiniteSource,
                port(read),
            ),
            member(ids[1], "digest__map", "map"),
            member(ids[2], "digest__reduce", "reduce"),
            stage(
                ids[3],
                "digest_summary",
                TopologyStageType::Sink,
                port(deliver),
            ),
        ],
        vec![
            DirectedEdge::new(ids[0], ids[1], EdgeKind::Forward),
            DirectedEdge::new(ids[1], ids[2], EdgeKind::Forward),
            DirectedEdge::new(ids[2], ids[3], EdgeKind::Forward),
        ],
    )
    .unwrap();
    let mut fold = ControlFold::default();
    fold.seed(control_units(&topology));

    let mut snapshot = AppMetricsSnapshot::default();
    fold.publish(&HashMap::new(), &mut snapshot);

    let digest = ControlSurface::of_call(StageType::Transform, &chat.into());
    let summary = ControlSurface::of_call(StageType::Sink, &"obzenflow.console.output".into());
    assert_eq!(
        snapshot.effect_calls,
        HashMap::from([
            (
                ControlUnit::new(ControlUnitOwner::Composite("digest".into()), digest.clone()),
                EffectCallMeasurements::new("digest".into(), digest),
            ),
            (
                ControlUnit::new(
                    ControlUnitOwner::Stage(StageId::from_topology_id(ids[3])),
                    summary.clone(),
                ),
                EffectCallMeasurements::new("digest_summary".into(), summary),
            ),
        ])
    );
}

#[test]
fn control_units_counts_calling_stages() {
    use crate::pipeline::metrics::control_units;
    use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
    use obzenflow_topology::{
        MiddlewareAttachmentInfo, MiddlewareAttachmentKey, MiddlewareAuthoredSite,
        MiddlewareDetailsInfo, MiddlewareInfo, MiddlewareOperation, StageSubgraphMembership,
    };

    let policies = |stage: u8, effect_type: &str| {
        MiddlewareInfo::try_new(
            [
                (
                    stage,
                    MiddlewareDetailsInfo::CircuitBreaker(Default::default()),
                ),
                (
                    stage + 100,
                    MiddlewareDetailsInfo::Retry(Default::default()),
                ),
            ]
            .into_iter()
            .map(|(key, details)| MiddlewareAttachmentInfo {
                key: MiddlewareAttachmentKey::from_bytes([key; 16]),
                label: effect_type.into(),
                authored_site: MiddlewareAuthoredSite::Effect {
                    effect_type: effect_type.into(),
                },
                operation: MiddlewareOperation::Effect {
                    effect_type: effect_type.into(),
                },
                details,
            })
            .collect(),
        )
        .unwrap()
    };
    let member = |id, name: &str, binding: &str, role: &str| {
        StageInfo::new(id, name, TopologyStageType::Transform).with_subgraph(
            StageSubgraphMembership::new(binding, "ai", binding, role, 0, false, false),
        )
    };
    let chat = "obzenflow.ai.chat_completion";
    let ids: Vec<_> = (1_u128..=5)
        .map(|value| obzenflow_topology::StageId::from_bytes(value.to_be_bytes()))
        .collect();
    let topology = Topology::new_unvalidated(
        vec![
            StageInfo::new(ids[0], "authorize_payment", TopologyStageType::Transform)
                .with_middleware(policies(1, "payment.authorize")),
            member(ids[1], "digest__map", "digest", "map").with_middleware(policies(2, chat)),
            member(ids[2], "digest__reduce", "digest", "reduce").with_middleware(policies(3, chat)),
            member(ids[3], "summary__chunk", "summary", "chunk"),
            member(ids[4], "summary__map", "summary", "map").with_middleware(policies(5, chat)),
        ],
        vec![
            DirectedEdge::new(ids[3], ids[4], EdgeKind::Forward),
            DirectedEdge::new(ids[4], ids[1], EdgeKind::Forward),
            DirectedEdge::new(ids[1], ids[2], EdgeKind::Forward),
            DirectedEdge::new(ids[2], ids[0], EdgeKind::Forward),
        ],
    )
    .unwrap();

    assert_eq!(
        control_units(&topology).several_callers,
        [ControlUnit::new(
            ControlUnitOwner::Composite("digest".into()),
            ControlSurface::of_call(StageType::Transform, &chat.into()),
        )]
        .into()
    );
}

#[test]
fn composite_retry_facts_fold_by_member() {
    use crate::metrics::MetricsStore;
    use crate::pipeline::metrics::composite_members;
    use obzenflow_core::event::payloads::execution_payload::RetryStopReason;
    use obzenflow_core::event::provenance::{ControlAccounting, RetryAccounting, RetryCallOutcome};
    use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
    use obzenflow_topology::StageSubgraphMembership;

    let ids: Vec<_> = (1_u128..=3)
        .map(|value| obzenflow_topology::StageId::from_bytes(value.to_be_bytes()))
        .collect();
    let member = |id, name: &str, role: &str| {
        StageInfo::new(id, name, TopologyStageType::Transform).with_subgraph(
            StageSubgraphMembership::new(
                "ai_map_reduce:digest",
                "ai_map_reduce",
                "digest",
                role,
                0,
                false,
                false,
            ),
        )
    };
    let topology = Topology::new_unvalidated(
        vec![
            member(ids[0], "digest__map", "map"),
            member(ids[1], "digest__reduce", "reduce"),
            StageInfo::new(ids[2], "authorize_payment", TopologyStageType::Transform),
        ],
        vec![
            DirectedEdge::new(ids[0], ids[1], EdgeKind::Forward),
            DirectedEdge::new(ids[1], ids[2], EdgeKind::Forward),
        ],
    )
    .unwrap();
    let [map, reduce, other] = [ids[0], ids[1], ids[2]].map(StageId::from_topology_id);
    let retry = |scheduled_total, outcome: RetryCallOutcome, backoff_ms_total| RetryAccounting {
        scheduled_total,
        calls_by_outcome: [(outcome, 1)].into(),
        backoff_ms_total,
    };
    let gave_up = RetryCallOutcome::GaveUp(RetryStopReason::AttemptLimit);

    let mut store = MetricsStore {
        composite_members: composite_members(&topology),
        ..MetricsStore::default()
    };
    let chat =
        ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into());
    let payment = ControlSurface::of_call(StageType::Transform, &"payment.authorize".into());
    for (stage, surface, accounting) in [
        (map, &chat, retry(2, gave_up, 500)),
        (reduce, &chat, retry(1, RetryCallOutcome::Succeeded, 250)),
        (other, &payment, retry(1, RetryCallOutcome::Succeeded, 250)),
    ] {
        let mut counts = ControlAccounting::new(surface.clone());
        counts.retry = accounting;
        store
            .stage_metrics
            .entry(stage)
            .or_default()
            .control_by_unit
            .insert(surface.clone(), counts);
    }

    let digest = ControlUnit::new(ControlUnitOwner::Composite("digest".into()), chat);
    assert_eq!(
        store.retry_by_stage(),
        HashMap::from([
            ((digest.clone(), map), retry(2, gave_up, 500)),
            ((digest, reduce), retry(1, RetryCallOutcome::Succeeded, 250)),
            (
                (
                    ControlUnit::new(ControlUnitOwner::Stage(other), payment),
                    other
                ),
                retry(1, RetryCallOutcome::Succeeded, 250)
            ),
        ])
    );
}

#[test]
fn noncollapsible_boundary_returns_named_cut() {
    let ids: Vec<_> = (1_u128..=6)
        .map(|value| obzenflow_topology::StageId::from_bytes(value.to_be_bytes()))
        .collect();
    let (producer, entry, completed, failed, ok_sink, err_sink) =
        (ids[0], ids[1], ids[2], ids[3], ids[4], ids[5]);
    let stages = vec![
        StageInfo::new(producer, "producer", TopologyStageType::FiniteSource),
        StageInfo::new(entry, "entry", TopologyStageType::Transform),
        StageInfo::new(completed, "completed", TopologyStageType::Transform),
        StageInfo::new(failed, "failed", TopologyStageType::Transform),
        StageInfo::new(ok_sink, "ok", TopologyStageType::Sink),
        StageInfo::new(err_sink, "err", TopologyStageType::Sink),
    ];
    let subgraph_id = "saga:checkout";
    let edges = vec![
        DirectedEdge::new(producer, entry, EdgeKind::Forward)
            .with_to_input(CompositeBoundaryRef::new(subgraph_id, "commands")),
        DirectedEdge::new(entry, completed, EdgeKind::Forward),
        DirectedEdge::new(entry, failed, EdgeKind::Forward),
        DirectedEdge::new(completed, ok_sink, EdgeKind::Forward)
            .with_from_output(CompositeBoundaryRef::new(subgraph_id, "completed")),
        DirectedEdge::new(failed, err_sink, EdgeKind::Forward)
            .with_from_output(CompositeBoundaryRef::new(subgraph_id, "failed")),
    ];
    let subgraph = TopologySubgraphInfo::new(
        subgraph_id,
        "saga",
        "checkout",
        "checkout",
        vec![entry, completed, failed],
        vec![
            SubgraphInternalEdge::new(entry, completed, "terminal"),
            SubgraphInternalEdge::new(entry, failed, "terminal"),
        ],
        vec![entry],
        vec![completed, failed],
        false,
    )
    .with_inputs(vec![BoundarySpec::new(
        "commands",
        entry,
        vec!["checkout.command".into()],
        true,
    )])
    .with_outputs(vec![
        BoundarySpec::new(
            "completed",
            completed,
            vec!["checkout.completed".into()],
            true,
        ),
        BoundarySpec::new("failed", failed, vec!["checkout.failed".into()], false),
    ]);
    let topology = Topology::new_unvalidated(stages, edges)
        .unwrap()
        .with_subgraphs(vec![subgraph]);

    let boundaries = composite_boundaries_from_topology(&topology);
    assert_eq!(boundaries.len(), 1);
    let boundary = &boundaries[0];
    assert_eq!(boundary.inputs.len() + boundary.outputs.len(), 3);
    assert_eq!(boundary.edges.len(), 3);
    assert!(boundary.edges.iter().any(|edge| {
        edge.name == "completed"
            && edge.member == obzenflow_core::StageId::from_topology_id(completed)
    }));
    assert!(boundary.edges.iter().any(|edge| {
        edge.name == "failed" && edge.member == obzenflow_core::StageId::from_topology_id(failed)
    }));
}

pub async fn dropping_pipeline_context_cancels_its_metrics_supervisor(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use crate::metrics::fsm::{MetricsAggregatorEvent, MetricsAggregatorState};
    use crate::supervised_base::HandleBuilder;

    let system_id = SystemId::new();
    let mut journals = make_journals();
    let journal = new_system_journal(&mut *journals, system_id);
    let (topology, _, _) = source_sink_topology_with_source();
    let context = test_context(topology, system_id, journal);
    let (sender, _receiver, watcher) =
        ChannelBuilder::<MetricsAggregatorEvent, MetricsAggregatorState>::new()
            .build(MetricsAggregatorState::Running);
    let (started_tx, started_rx) = oneshot::channel();
    let (terminated_tx, terminated_rx) = oneshot::channel::<()>();
    let task = crate::supervised_base::SupervisorTaskBuilder::<()>::new("test_metrics")
        .spawn_for_test(move || async move {
            let _termination = terminated_tx;
            started_tx.send(()).unwrap();
            std::future::pending::<Result<(), Box<dyn std::error::Error + Send + Sync>>>().await
        });
    context.resources.metrics.install_for_test(
        HandleBuilder::new()
            .with_event_sender(sender)
            .with_state_watcher(watcher)
            .with_supervisor_task(task)
            .build_standard()
            .unwrap(),
    );
    started_rx.await.unwrap();
    drop(context);
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), terminated_rx)
            .await
            .expect("metrics task must be cancelled when its pipeline disappears")
            .is_err()
    );
}

pub async fn parent_panic_retains_metrics_publication_until_repeated_flow_joins_finish(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use crate::__private::lifecycle;
    let system_id = SystemId::new();
    let metrics_gate = Arc::new(TerminalAppendGate {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        fail: false,
    });
    let mut journals = make_journals();
    let journal = new_system_journal(&mut *journals, system_id);
    let mut metrics_journals =
        crate::pipeline::tests::support::new_metrics_journals(&mut *journals);
    let mut gated = ControlledJournal::new(metrics_journals.coordination.clone());
    gated.gate_event = Some(|event| {
        matches!(
            &event.payload,
            SystemFact::MetricsCoordination(MetricsFact::Ready)
        )
    });
    gated.gate = Some(metrics_gate.clone());
    metrics_journals.coordination = Arc::new(gated);
    let coordination = metrics_journals.coordination.clone();
    let (topology, source, sink) = source_sink_topology_with_source();
    let (entered, start_entered) = oneshot::channel();
    let (release, start_release) = oneshot::channel();
    let mut stage = owned_test_stage(sink, StageType::Sink, None);
    stage.panic_on_start = true;
    stage.start_gate = Some(StartGate {
        entered: Mutex::new(Some(entered)),
        release: tokio::sync::Mutex::new(Some(start_release)),
        count: Arc::new(AtomicUsize::new(0)),
    });
    let flow = crate::pipeline::PipelineBuilder::new(topology, journal.clone(), FlowId::new())
        .with_sources(vec![Box::new(owned_test_stage(
            source,
            StageType::FiniteSource,
            None,
        ))])
        .with_stages(vec![Box::new(stage)])
        .with_metrics_journals(metrics_journals)
        .with_metrics_exporter(Arc::new(DiscardSnapshots))
        .build()
        .await
        .unwrap();
    let guard = lifecycle::guard_execution(&flow);
    tokio::time::timeout(Duration::from_secs(2), async {
        start_entered.await.unwrap();
        metrics_gate.entered.notified().await;
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while flow.is_running() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut abandoned = Box::pin(lifecycle::wait(&flow));
    assert!(
        futures::poll!(&mut abandoned).is_pending(),
        "accepted metrics publication still owns its join"
    );
    drop(abandoned);
    metrics_gate.release.notify_one();
    for _ in 0..2 {
        let error = tokio::time::timeout(Duration::from_secs(2), lifecycle::wait(&flow))
            .await
            .unwrap()
            .unwrap_err();
        assert!(std::error::Error::source(&error)
            .unwrap()
            .to_string()
            .contains("panicked"));
    }
    guard.disarm();
    let rows = coordination.read_all_unordered().await.unwrap();
    assert_eq!(
        rows.iter()
            .filter(|row| matches!(
                &row.payload,
                SystemFact::MetricsCoordination(MetricsFact::Ready)
            ))
            .count(),
        1
    );
    assert!(!journal
        .read_all_unordered()
        .await
        .unwrap()
        .iter()
        .any(|row| matches!(
            &row.payload,
            SystemFact::PipelineLifecycle(PipelineFact::Drained)
        )));
}

pub async fn metrics_preparation_is_passive_and_cancellation_prevents_late_installation(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let mut ctx = make_fsm_context(make_journals);
    ctx.metrics_exporter = Some(Arc::new(RecordingSnapshots::default()));
    let prepared = crate::pipeline::metrics::prepare_metrics(&ctx)
        .await
        .unwrap()
        .unwrap();
    assert!(ctx
        .system_journal
        .read_all_unordered()
        .await
        .unwrap()
        .is_empty());
    ctx.resources.metrics.request_abort();
    assert!(ctx.resources.metrics.start(prepared).is_err());
    assert!(ctx.resources.metrics.handle().is_none());
    assert!(ctx
        .system_journal
        .read_all_unordered()
        .await
        .unwrap()
        .is_empty());
}

pub async fn metrics_budget_starts_after_terminal_publication_without_readback(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use crate::metrics::{MetricsAggregatorEvent, MetricsAggregatorState};
    use crate::pipeline::supervisor::PipelineSupervisor;
    use crate::supervised_base::{ChannelBuilder, HandleBuilder, SelfSupervised};
    let mut ctx = make_fsm_context(make_journals);
    let (sender, _receiver, watcher) =
        ChannelBuilder::<MetricsAggregatorEvent, MetricsAggregatorState>::new()
            .build(MetricsAggregatorState::Running);
    let task = crate::supervised_base::SupervisorTaskBuilder::<()>::new("test_metrics")
        .spawn_for_test(
            std::future::pending::<Result<(), Box<dyn std::error::Error + Send + Sync>>>,
        );
    ctx.resources.metrics.install_for_test(
        HandleBuilder::new()
            .with_event_sender(sender)
            .with_state_watcher(watcher)
            .with_supervisor_task(task)
            .build_standard()
            .unwrap(),
    );
    PipelineAction::FinalizeMetrics
        .execute(&mut ctx)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() - Duration::from_secs(1);
    ctx.metrics_deadline = Some(deadline);
    let (_sender, receiver, watcher) =
        ChannelBuilder::new().build(PipelineState::FinalizingMetrics);
    let mut supervisor = PipelineSupervisor::new(
        ctx.system_id,
        receiver,
        watcher,
        ctx.resources.failure.clone(),
    );
    assert!(matches!(
        supervisor
            .dispatch_state(&PipelineFsmState::FinalizingMetrics, &mut ctx)
            .await
            .unwrap(),
        crate::supervised_base::EventLoopDirective::Transition(PipelineFsmEvent::MetricsExpired)
    ));
    assert_eq!(ctx.metrics_deadline, Some(deadline));
    ctx.resources.metrics.abort_and_join().await.unwrap();
}

pub async fn drain_metrics_skips_when_metrics_not_started(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let system_id = SystemId::new();
    let mut journals = make_journals();
    let system_journal: Arc<dyn Journal<SystemEvent>> =
        new_system_journal(&mut *journals, system_id);

    let mut ctx = make_context(
        system_id,
        system_journal.clone(),
        Vec::new(),
        Some(Arc::new(RecordingSnapshots::default())),
    );

    PipelineAction::FinalizeMetrics
        .execute(&mut ctx)
        .await
        .unwrap();

    let events = system_journal.read_causally_ordered().await.unwrap();
    assert!(
        events.is_empty(),
        "expected no system events when DrainMetrics is gated off"
    );
}

pub async fn late_metrics_bootstrap_selects_current_values_without_stage_eof(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use obzenflow_core::event::provenance::RuntimeProvenance;
    use obzenflow_core::event::status::processing_status::ErrorKind;
    use obzenflow_core::event::ChainEventFactory;
    let system_id = SystemId::new();
    let mut journals = make_journals();
    let journal: Arc<dyn Journal<SystemEvent>> = new_system_journal(&mut *journals, system_id);
    let data_stage = StageId::new();
    let error_stage = StageId::new();
    let data: Arc<dyn Journal<ChainEvent>> = new_stage_journal(&mut *journals, data_stage, "data");
    let errors: Arc<dyn Journal<ChainEvent>> =
        new_stage_journal(&mut *journals, error_stage, "errors");
    for (stage, rows, target, failed) in [
        (data_stage, 50, &data, false),
        (error_stage, 7, &errors, true),
    ] {
        for count in 1..=rows {
            let mut event = ChainEventFactory::data_event(
                stage.into(),
                "test.fact",
                std::num::NonZeroU32::MIN,
                serde_json::json!({"n":count}),
            );
            event.flow_context.stage_id = stage;
            event = event.with_runtime_provenance(RuntimeProvenance {
                accounting: ExecutionAccounting {
                    events_emitted_total: count,
                    errors_total: if failed { count } else { 0 },
                    errors_by_kind: if failed {
                        HashMap::from([(ErrorKind::Unknown, count)])
                    } else {
                        HashMap::new()
                    },
                    ..Default::default()
                },
            });
            if failed {
                event = event.mark_as_error("expected", ErrorKind::Unknown);
            }
            target.append(event, Default::default()).await.unwrap();
        }
    }
    // The observer starts after publication, with no stage terminal or EOF.
    // Other writers are ignored; the current writer's latest outcome wins.
    journal
        .append(
            SystemEventFactory::new(SystemId::new()).pipeline_not_started(),
            Default::default(),
        )
        .await
        .unwrap();
    let terminal = SystemEventFactory::new(system_id).pipeline_cancelled(
        "test".into(),
        obzenflow_core::event::types::DurationMs(0),
        None,
        None,
    );
    journal.append(terminal, Default::default()).await.unwrap();
    journal
        .append(
            SystemEventFactory::new(system_id).pipeline_failed(
                "outside fixed endpoint".into(),
                obzenflow_core::event::types::DurationMs(0),
                None,
                None,
            ),
            Default::default(),
        )
        .await
        .unwrap();
    let exporter = Arc::new(RecordingSnapshots::default());
    let mut ctx = make_context(
        system_id,
        journal.clone(),
        vec![(data_stage, data)],
        Some(exporter.clone()),
    );
    ctx.metrics_journals = Some(crate::pipeline::tests::support::new_metrics_journals(
        &mut *journals,
    ));
    ctx.stage_error_journals.push((error_stage, errors));
    ctx.resources.prepared_metrics = crate::pipeline::metrics::prepare_metrics(&ctx)
        .await
        .unwrap();
    ctx.resources
        .metrics
        .start(ctx.resources.prepared_metrics.take().unwrap())
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        ctx.resources
            .metrics
            .handle()
            .as_ref()
            .unwrap()
            .wait_for_completion(),
    )
    .await
    .unwrap()
    .unwrap();
    {
        let snapshots = exporter.0.lock().unwrap();
        let snapshot = snapshots.last().unwrap();
        assert_eq!(snapshot.pipeline_state, "failed");
        assert_eq!(snapshot.events_emitted_total[&data_stage], 50);
        assert_eq!(snapshot.events_emitted_total[&error_stage], 7);
        assert_eq!(snapshot.error_counts[&error_stage], 7);
        assert_eq!(
            snapshot.error_counts_by_kind[&error_stage][&ErrorKind::Unknown],
            7
        );
    }
    assert!(ctx
        .metrics_journals
        .as_ref()
        .unwrap()
        .coordination
        .read_all_unordered()
        .await
        .unwrap()
        .iter()
        .any(|row| matches!(
            &row.payload,
            SystemFact::MetricsCoordination(MetricsFact::Drained)
        )));
}

pub async fn stage_cleanup_keeps_metrics_alive_until_the_terminal_fact(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let system_id = SystemId::new();
    let mut journals = make_journals();
    let system_journal: Arc<dyn Journal<SystemEvent>> =
        new_system_journal(&mut *journals, system_id);

    let stage_id = StageId::new();
    let stage_journal: Arc<dyn Journal<ChainEvent>> =
        new_stage_journal(&mut *journals, stage_id, "data");

    let mut ctx = make_context(
        system_id,
        system_journal.clone(),
        vec![(stage_id, stage_journal)],
        Some(Arc::new(RecordingSnapshots::default())),
    );

    ctx.metrics_journals = Some(crate::pipeline::tests::support::new_metrics_journals(
        &mut *journals,
    ));
    ctx.resources.prepared_metrics = crate::pipeline::metrics::prepare_metrics(&ctx)
        .await
        .unwrap();
    ctx.resources
        .metrics
        .start(ctx.resources.prepared_metrics.take().unwrap())
        .unwrap();
    assert!(
        ctx.resources
            .metrics
            .handle()
            .as_ref()
            .map(|h| h.is_running())
            .unwrap_or(false),
        "expected metrics handle to be stored and running"
    );

    PipelineAction::CancelChildren
        .execute(&mut ctx)
        .await
        .unwrap();
    tokio::task::yield_now().await;
    assert!(
        ctx.resources.metrics.handle().unwrap().is_running(),
        "child cleanup keeps metrics available until the terminal publication"
    );
    assert!(!system_journal
        .read_all_unordered()
        .await
        .unwrap()
        .iter()
        .any(|event| matches!(
            &event.payload,
            SystemFact::MetricsCoordination(MetricsFact::Drained)
        )));
    system_journal
        .append(
            SystemEventFactory::new(system_id).pipeline_not_started(),
            Default::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        ctx.resources
            .metrics
            .handle()
            .as_ref()
            .unwrap()
            .wait_for_completion(),
    )
    .await
    .unwrap()
    .unwrap();
    let events = ctx
        .metrics_journals
        .as_ref()
        .unwrap()
        .coordination
        .read_causally_ordered()
        .await
        .unwrap();
    assert!(events.iter().any(|envelope| {
        matches!(
            &envelope.payload,
            SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Drained)
        )
    }));
}
