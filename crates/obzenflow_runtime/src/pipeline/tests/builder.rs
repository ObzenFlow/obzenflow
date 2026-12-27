// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Pipeline construction and cleanup on preparation failures.

use super::*;
#[cfg(test)]
use crate::feed_plan::{FactVisibility, FeedRole, LogicalFeed, PayloadTypeDescriptor};
use crate::pipeline::tests::support::new_system_journal;
use obzenflow_core::journal::factory::FlowJournalFactory;
#[cfg(test)]
use obzenflow_topology::{DirectedEdge, EdgeKind, StageInfo, StageType, TypeHintInfo};

use crate::pipeline::tests::support::{
    owned_test_stage, source_sink_topology_with_source, DiscardSnapshots, ShutdownProbe,
};
use obzenflow_core::event::context::StageType as CoreStageType;
use std::sync::atomic::Ordering;

#[test]
fn expected_contract_keys_preserve_multiple_logical_feeds_for_stage_pair() {
    let upstream = StageId::new();
    let downstream = StageId::new();
    let upstream_topology_id = upstream.to_topology_id();
    let downstream_topology_id = downstream.to_topology_id();
    let topology = Topology::new_unvalidated(
        vec![
            StageInfo::new(upstream_topology_id, "upstream", StageType::Transform),
            StageInfo::new(downstream_topology_id, "downstream", StageType::Join),
        ],
        vec![DirectedEdge::new(
            upstream_topology_id,
            downstream_topology_id,
            EdgeKind::Forward,
        )],
    )
    .expect("topology");

    let first_type = TypeHintInfo::exact("crate::FirstFact");
    let second_type = TypeHintInfo::exact("crate::SecondFact");
    let first_key = FeedKey::new(upstream, downstream, "test.first", FeedRole::Reference);
    let second_key = FeedKey::new(upstream, downstream, "test.second", FeedRole::Stream);
    let feed_plan = FeedPlan::new(
        HashMap::new(),
        vec![
            LogicalFeed {
                key: first_key.clone(),
                selected_payload: PayloadTypeDescriptor::from_type_hint(
                    first_type,
                    FactVisibility::Routable,
                ),
            },
            LogicalFeed {
                key: second_key.clone(),
                selected_payload: PayloadTypeDescriptor::from_type_hint(
                    second_type,
                    FactVisibility::Routable,
                ),
            },
        ],
    );

    let keys = derive_expected_contract_keys(&topology, &feed_plan);

    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&first_key));
    assert!(keys.contains(&second_key));
    assert!(!keys.contains(&FeedKey::legacy_stage_pair(upstream, downstream)));
}

#[test]
fn expected_contract_keys_fallback_to_legacy_stage_pair_without_feed_plan() {
    let upstream = StageId::new();
    let downstream = StageId::new();
    let upstream_topology_id = upstream.to_topology_id();
    let downstream_topology_id = downstream.to_topology_id();
    let topology = Topology::new_unvalidated(
        vec![
            StageInfo::new(upstream_topology_id, "upstream", StageType::Transform),
            StageInfo::new(downstream_topology_id, "downstream", StageType::Sink),
        ],
        vec![DirectedEdge::new(
            upstream_topology_id,
            downstream_topology_id,
            EdgeKind::Forward,
        )],
    )
    .expect("topology");

    let keys = derive_expected_contract_keys(&topology, &FeedPlan::default());

    assert_eq!(keys.len(), 1);
    assert!(keys.contains(&FeedKey::legacy_stage_pair(upstream, downstream)));
}

#[cfg(test)]
fn routed_feed(upstream: StageId, downstream: StageId, event_type: &str) -> LogicalFeed {
    LogicalFeed {
        key: FeedKey::new(upstream, downstream, event_type, FeedRole::Input),
        selected_payload: PayloadTypeDescriptor {
            type_hint: TypeHintInfo::exact(event_type),
            event_type: Some(event_type.to_string()),
            event_kind: Some(obzenflow_core::event::EventKind::Fact),
            schema_version: Some(1),
            visibility: FactVisibility::Routable,
        },
    }
}

#[test]
fn selection_routed_output_returns_descriptor() {
    let [open_case, unopened_alerts, case_register] = [(); 3].map(|_| StageId::new());
    let feed_plan = FeedPlan::new(
        HashMap::new(),
        vec![
            routed_feed(open_case, unopened_alerts, "aml.case_unavailable"),
            routed_feed(open_case, case_register, "aml.case_opened"),
        ],
    );
    for (sink, event_type) in [
        (unopened_alerts, "aml.case_unavailable"),
        (case_register, "aml.case_opened"),
    ] {
        let selected = crate::stages::resources_builder::selected_event_types(&feed_plan, sink);
        let descriptors: Vec<String> = selected[&open_case]
            .iter()
            .map(|descriptor| descriptor.event_type.to_string())
            .collect();
        assert_eq!(selected.len(), 1);
        assert_eq!(descriptors, [event_type]);
    }
}

#[test]
fn selection_untyped_feed_returns_no_entry() {
    let [upstream, sink] = [(); 2].map(|_| StageId::new());
    let feed_plan = FeedPlan::new(
        HashMap::new(),
        vec![LogicalFeed {
            key: FeedKey::new(upstream, sink, "unspecified", FeedRole::Input),
            selected_payload: PayloadTypeDescriptor::from_type_hint(
                TypeHintInfo::Unspecified,
                FactVisibility::Routable,
            ),
        }],
    );
    assert!(crate::stages::resources_builder::selected_event_types(&feed_plan, sink).is_empty());
}

#[test]
fn edges_from_sources_carry_the_contracts_the_runtime_evaluates() {
    let [source, transform, sink, audit] = [(); 4].map(|_| StageId::new());
    let topology = Topology::new_unvalidated(
        vec![
            StageInfo::new(source.to_topology_id(), "source", StageType::FiniteSource),
            StageInfo::new(
                transform.to_topology_id(),
                "transform",
                StageType::Transform,
            ),
            StageInfo::new(sink.to_topology_id(), "sink", StageType::Sink),
            StageInfo::new(audit.to_topology_id(), "audit", StageType::Sink),
        ],
        [(source, transform), (transform, sink), (source, audit)]
            .into_iter()
            .map(|(from, to)| {
                DirectedEdge::new(
                    from.to_topology_id(),
                    to.to_topology_id(),
                    EdgeKind::Forward,
                )
            })
            .collect(),
    )
    .expect("topology");

    let attachments = derive_contract_attachments(&topology, &FeedPlan::default(), HashMap::new());

    let transport = TransportContract::NAME.to_string();
    assert_eq!(
        attachments,
        HashMap::from([
            ((source, transform), vec![transport.clone()]),
            ((transform, sink), vec![transport.clone()]),
            ((source, audit), vec![transport]),
        ])
    );
}

pub async fn metrics_preparation_failure_joins_every_supplied_stage(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let system_id = SystemId::new();
    let mut journals = make_journals();
    let journal = new_system_journal(&mut *journals, system_id);
    let (topology, source, sink) = source_sink_topology_with_source();
    let probes = [ShutdownProbe::default(), ShutdownProbe::default()];
    let result = crate::pipeline::PipelineBuilder::new(topology, journal, FlowId::new())
        .with_sources(vec![Box::new(owned_test_stage(
            source,
            CoreStageType::FiniteSource,
            Some(probes[0].clone()),
        ))])
        .with_stages(vec![Box::new(owned_test_stage(
            sink,
            CoreStageType::Sink,
            Some(probes[1].clone()),
        ))])
        .with_metrics_exporter(Arc::new(DiscardSnapshots))
        .build()
        .await;
    assert!(
        result.is_err(),
        "metrics preparation requires its owned journals"
    );
    for probe in probes {
        assert!(probe.request_abort_count.load(Ordering::Relaxed) >= 1);
        assert!(probe.abort_and_join_count.load(Ordering::Relaxed) >= 1);
    }
}

#[cfg(test)]
#[tokio::test]
async fn flow_handle_mode_follows_execution() {
    use crate::execution::{ReproducedTransition, RuntimeExecution, RuntimeMode};
    use crate::stages::source::finite::fsm::tests::TestJournal;
    use obzenflow_core::journal::journal_owner::JournalOwner;
    for (execution, expected) in [
        (
            RuntimeExecution::resume_for_test(obzenflow_core::ReaderGeneration(1)),
            ReproducedTransition::Skip,
        ),
        (
            RuntimeExecution::new(RuntimeMode::Replay, None),
            ReproducedTransition::Keep,
        ),
    ] {
        let (topology, source, sink) = source_sink_topology_with_source();
        let journal = Arc::new(TestJournal::new(JournalOwner::system(SystemId::new())));
        let flow = crate::pipeline::PipelineBuilder::new(topology, journal, FlowId::new())
            .with_runtime_execution(execution)
            .with_sources(vec![Box::new(owned_test_stage(
                source,
                CoreStageType::FiniteSource,
                None,
            ))])
            .with_stages(vec![Box::new(owned_test_stage(
                sink,
                CoreStageType::Sink,
                None,
            ))])
            .build()
            .await
            .unwrap();
        assert_eq!(flow.reproduced_transition(), expected);
        drop(crate::__private::lifecycle::guard_execution(&flow));
    }
}
