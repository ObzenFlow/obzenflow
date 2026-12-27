// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use obzenflow_core::event::context::StageType;
use obzenflow_core::event::{
    CausalCoordinate, ChainEventFactory, MetricsCoordinationEvent, SystemEvent, SystemPayload,
    WriterId,
};
use obzenflow_core::id::{JournalId, StageId, SystemId};
use obzenflow_core::journal::journal_owner::JournalOwner;
use obzenflow_core::metrics::{
    AppMetricsSnapshot, InfraMetricsSnapshot, MetricsSnapshotExporter, StageMetadata,
};
use obzenflow_fsm::FsmAction;
use obzenflow_infra::journal::MemoryJournal;
use obzenflow_runtime::metrics::fsm::build_metrics_aggregator_fsm;
use obzenflow_runtime::metrics::{
    MetricsAggregatorAction, MetricsAggregatorContext, MetricsAggregatorEvent,
    MetricsAggregatorState, MetricsStore, StageMetrics,
};

/// Simple in-memory exporter that records application and infrastructure snapshots.
#[derive(Default)]
struct RecordingExporter {
    app_snapshots: Mutex<Vec<AppMetricsSnapshot>>,
    infra_snapshots: Mutex<Vec<InfraMetricsSnapshot>>,
}

impl MetricsSnapshotExporter for RecordingExporter {
    fn publish_app_snapshot(&self, snapshot: AppMetricsSnapshot) {
        self.app_snapshots.lock().unwrap().push(snapshot);
    }

    fn publish_infra_snapshot(&self, snapshot: InfraMetricsSnapshot) {
        self.infra_snapshots.lock().unwrap().push(snapshot);
    }
}

fn make_system_journal(system_id: SystemId) -> Arc<MemoryJournal<SystemEvent>> {
    Arc::new(MemoryJournal::with_owner(JournalOwner::system(system_id)))
}

fn single_stage_metadata(stage_id: StageId) -> HashMap<StageId, StageMetadata> {
    let mut map = HashMap::new();
    map.insert(
        stage_id,
        StageMetadata {
            name: "test_stage".to_string(),
            stage_type: StageType::Transform,
            reference_mode: None,
            flow_name: "test_flow".to_string(),
            flow_id: None,
        },
    );
    map
}

fn make_empty_context(
    system_id: SystemId,
    system_journal: Arc<MemoryJournal<SystemEvent>>,
    exporter: Arc<RecordingExporter>,
    stage_id: StageId,
) -> MetricsAggregatorContext {
    obzenflow_runtime::metrics::fsm::MetricsAggregatorResources {
        journals: obzenflow_runtime::metrics::builder::MetricsJournals {
            system_id,
            coordination: Arc::new(obzenflow_infra::journal::MemoryJournal::with_owner(
                obzenflow_core::JournalOwner::system(system_id),
            )),
            export: Arc::new(obzenflow_infra::journal::MemoryJournal::with_owner(
                obzenflow_core::JournalOwner::system(system_id),
            )),
        },
        pipeline_writer: None,
        system_journal,
        // No upstream journals in this test; tail-read will simply see None.
        stage_data_journals: std::collections::HashMap::new(),
        stage_error_journals: std::collections::HashMap::new(),
        backpressure_registry: None,
        include_error_journals: true,
        metrics_exporter: exporter,
        metrics_store: MetricsStore::default(),
        export_interval: std::time::Duration::from_secs(60),
        system_id,
        stage_metadata: single_stage_metadata(stage_id),
        composite_boundaries: Vec::new(),
        execution: None,
    }
    .into()
}

#[tokio::test(flavor = "multi_thread")]
async fn export_snapshot_sanity_from_metrics_store() {
    let stage_id = StageId::new();
    let system_id = SystemId::new();
    let system_journal = make_system_journal(system_id);
    let exporter = Arc::new(RecordingExporter::default());

    let mut ctx = make_empty_context(system_id, system_journal, exporter.clone(), stage_id);

    // Pre-populate the metrics store as if UpdateMetrics had run.
    // Wide-event snapshot counters that ExportMetrics and build_app_metrics_snapshot use.
    let stage_metrics = StageMetrics {
        latest_events_processed_total: Some(10),
        latest_errors_total: Some(2),
        event_loops_total: Some(5),
        event_loops_with_work_total: Some(5),
        ..Default::default()
    };
    ctx.metrics_store
        .stage_metrics
        .insert(stage_id, stage_metrics);

    // Manually execute the ExportMetrics action.
    MetricsAggregatorAction::ExportMetrics
        .execute(&mut ctx)
        .await
        .unwrap();

    let snapshots = exporter.app_snapshots.lock().unwrap();
    assert!(
        !snapshots.is_empty(),
        "expected at least one exported snapshot"
    );
    let last = snapshots.last().unwrap();

    // Basic sanity: counts and processing metadata made it into the snapshot.
    assert_eq!(last.event_counts.get(&stage_id).copied().unwrap_or(0), 10);
    assert_eq!(last.error_counts.get(&stage_id).copied().unwrap_or(0), 2);
    assert!(
        last.stage_metadata.contains_key(&stage_id),
        "expected stage metadata for stage"
    );
}

async fn snapshot_records(ctx: &MetricsAggregatorContext) -> Vec<u64> {
    ctx.journals
        .export
        .read_causally_ordered()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|record| match &record.payload {
            SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Exported {
                watermark,
            }) => watermark.clocks.values().copied().max(),
            _ => None,
        })
        .collect()
}

fn advance_watermark(ctx: &mut MetricsAggregatorContext, stage: &JournalId, sequence: u64) {
    ctx.metrics_store
        .causal_watermark
        .clocks
        .insert(CausalCoordinate::new((*stage).into()), sequence);
}

#[tokio::test(flavor = "multi_thread")]
async fn export_unchanged_watermark_appends_nothing() {
    let (stage_id, system_id) = (StageId::new(), SystemId::new());
    let exporter = Arc::new(RecordingExporter::default());
    let mut ctx = make_empty_context(
        system_id,
        make_system_journal(system_id),
        exporter.clone(),
        stage_id,
    );

    for _ in 0..3 {
        MetricsAggregatorAction::ExportMetrics
            .execute(&mut ctx)
            .await
            .unwrap();
    }

    assert!(snapshot_records(&ctx).await.is_empty());
    assert_eq!(exporter.app_snapshots.lock().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn export_moved_watermark_appends_record() {
    let (stage_id, system_id) = (StageId::new(), SystemId::new());
    let mut ctx = make_empty_context(
        system_id,
        make_system_journal(system_id),
        Arc::new(RecordingExporter::default()),
        stage_id,
    );

    let journal = JournalId::new();
    advance_watermark(&mut ctx, &journal, 1);
    for _ in 0..2 {
        MetricsAggregatorAction::ExportMetrics
            .execute(&mut ctx)
            .await
            .unwrap();
    }
    advance_watermark(&mut ctx, &journal, 2);
    MetricsAggregatorAction::ExportMetrics
        .execute(&mut ctx)
        .await
        .unwrap();

    assert_eq!(snapshot_records(&ctx).await, [1, 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn final_export_unchanged_watermark_appends_record() {
    let (stage_id, system_id) = (StageId::new(), SystemId::new());
    let mut ctx = make_empty_context(
        system_id,
        make_system_journal(system_id),
        Arc::new(RecordingExporter::default()),
        stage_id,
    );

    advance_watermark(&mut ctx, &JournalId::new(), 1);
    MetricsAggregatorAction::ExportMetrics
        .execute(&mut ctx)
        .await
        .unwrap();
    MetricsAggregatorAction::ExportFinalMetrics
        .execute(&mut ctx)
        .await
        .unwrap();

    assert_eq!(snapshot_records(&ctx).await, [1, 1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn publish_drain_complete_does_not_require_historical_coverage() {
    let stage_id = StageId::new();
    let system_id = SystemId::new();
    let system_journal = make_system_journal(system_id);
    let exporter = Arc::new(RecordingExporter::default());

    let mut ctx = make_empty_context(system_id, system_journal.clone(), exporter, stage_id);

    // Completion describes the available buffer; there is no physical-coverage barrier.
    let last_event_id = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        "test.event",
        std::num::NonZeroU32::MIN,
        serde_json::json!({"value": 1}),
    )
    .id;

    MetricsAggregatorAction::PublishDrainComplete {
        last_event_id: Some(last_event_id),
    }
    .execute(&mut ctx)
    .await
    .expect("drain publication does not require historical collection");

    // Verify the completion marker was written to the owned coordination history.
    let events = ctx
        .journals
        .coordination
        .read_causally_ordered()
        .await
        .expect("read system journal");

    let drained = events.iter().any(|envelope| {
        matches!(
            envelope.payload,
            SystemPayload::MetricsCoordination(
                obzenflow_core::event::MetricsCoordinationEvent::Drained
            )
        )
    });

    assert!(
        drained,
        "completion must publish MetricsCoordination::Drained"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn running_state_exports_the_buffer() {
    let stage_id = StageId::new();
    let system_id = SystemId::new();
    let system_journal = make_system_journal(system_id);
    let exporter = Arc::new(RecordingExporter::default());

    let mut ctx = make_empty_context(system_id, system_journal, exporter, stage_id);
    let mut fsm = build_metrics_aggregator_fsm();

    // The transition table acknowledges initialization and startup separately.
    fsm.handle(MetricsAggregatorEvent::Initialize, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(fsm.state(), MetricsAggregatorState::Initializing));
    fsm.handle(MetricsAggregatorEvent::InitializationCompleted, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(fsm.state(), MetricsAggregatorState::Starting));
    fsm.handle(MetricsAggregatorEvent::StartRunning, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(fsm.state(), MetricsAggregatorState::Running));

    let actions = fsm
        .handle(MetricsAggregatorEvent::ExportMetrics, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(fsm.state(), MetricsAggregatorState::Exporting));
    for action in actions {
        action.execute(&mut ctx).await.unwrap();
    }

    fsm.handle(MetricsAggregatorEvent::ExportCompleted, &mut ctx)
        .await
        .unwrap();
    assert!(
        matches!(fsm.state(), MetricsAggregatorState::Running),
        "export completion returns the FSM to Running"
    );
}
