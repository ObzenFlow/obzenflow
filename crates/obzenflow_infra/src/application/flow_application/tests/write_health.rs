// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::journal::MemoryJournal;
use obzenflow_core::event::journal_record::JournalRecord;
use obzenflow_core::event::ChainPayload;
use obzenflow_core::journal::factory::RunSubstrateState;
use obzenflow_core::journal::read::{RunJournal, RunJournalKind};
use obzenflow_core::journal::reader::JournalReader;
use obzenflow_core::journal::{AppendOptions, Journal, JournalError, JournalStorage};
use obzenflow_core::metrics::{AppMetricsSnapshot, InfraMetricsSnapshot, MetricsSnapshotExporter};
use obzenflow_core::{ChainEvent, EventId, FlowId, JournalId, JournalOwner, StageId};
use obzenflow_runtime::pipeline::RunJournals;
use obzenflow_runtime::runtime_config::FlowEffectiveConfig;

struct Unmeasured {
    journal: MemoryJournal<ChainEvent>,
}

#[async_trait]
impl JournalStorage<ChainEvent> for Unmeasured {
    fn storage_id(&self) -> &JournalId {
        self.journal.storage_id()
    }
    fn storage_owner(&self) -> Option<&JournalOwner> {
        self.journal.storage_owner()
    }
    async fn storage_append(
        &self,
        event: ChainEvent,
        options: AppendOptions<ChainEvent>,
    ) -> Result<JournalRecord<ChainPayload>, JournalError> {
        self.journal.storage_append(event, options).await
    }
    async fn storage_read_all_unordered(
        &self,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        self.journal.storage_read_all_unordered().await
    }
    async fn storage_read_event(
        &self,
        event_id: &EventId,
    ) -> Result<Option<JournalRecord<ChainPayload>>, JournalError> {
        self.journal.storage_read_event(event_id).await
    }
    async fn storage_reader_from(
        &self,
        position: u64,
    ) -> Result<Box<dyn JournalReader<ChainEvent>>, JournalError> {
        self.journal.storage_reader_from(position).await
    }
    async fn storage_read_last_n(
        &self,
        count: usize,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        self.journal.storage_read_last_n(count).await
    }
}

#[derive(Default)]
struct PublishedInfra {
    snapshots: Mutex<Vec<InfraMetricsSnapshot>>,
}

impl MetricsSnapshotExporter for PublishedInfra {
    fn publish_app_snapshot(&self, _: AppMetricsSnapshot) {}
    fn publish_infra_snapshot(&self, snapshot: InfraMetricsSnapshot) {
        self.snapshots.lock().unwrap().push(snapshot);
    }
}

fn role(journal: &dyn Journal<ChainEvent>, kind: RunJournalKind) -> RunJournal {
    RunJournal {
        id: *journal.id(),
        kind,
        stage: None,
    }
}

fn synced_context(sync: &str) -> obzenflow_runtime::run_context::FlowBuildContext {
    use obzenflow_core::config::{ConfigScope, ConfigSource};
    use obzenflow_runtime::runtime_config::{
        CandidateSet, ConfigValue, ResolvedRuntimeConfig, ScopedCandidate, JOURNAL_SYNC_KEY,
    };
    let mut candidates = CandidateSet::default();
    candidates
        .admit(ScopedCandidate::unqualified(
            JOURNAL_SYNC_KEY,
            ConfigScope::Global,
            ConfigSource::File,
            ConfigValue::Text(sync.to_owned()),
        ))
        .unwrap();
    obzenflow_runtime::run_context::FlowBuildContext::new(Arc::new(ResolvedRuntimeConfig::new(
        candidates,
    )))
}

#[test]
fn infra_snapshot_without_health_skips_journal() {
    let stage = StageId::new();
    let measured = MemoryJournal::<ChainEvent>::with_owner(JournalOwner::stage(stage));
    let unmeasured = Unmeasured {
        journal: MemoryJournal::with_owner(JournalOwner::stage(stage)),
    };
    let journals = RunJournals {
        flow_id: FlowId::new(),
        stage_journals: vec![
            (
                role(&measured, RunJournalKind::Data),
                Arc::new(measured.clone()) as Arc<dyn Journal<ChainEvent>>,
            ),
            (
                role(&unmeasured, RunJournalKind::Error),
                Arc::new(unmeasured),
            ),
        ],
        system_journals: Vec::new(),
    };
    let flow_id = journals.flow_id;
    let snapshot = FlowApplication::build_infra_snapshot(
        None,
        &JournalHealthSampler::new(journals, None),
        &obzenflow_runtime::pipeline::RunClock::default(),
    )
    .journal_metrics;
    assert_eq!(snapshot.flow_id, Some(flow_id));
    assert_eq!(snapshot.journals.len(), 1);
    assert!(snapshot.journals.contains_key(measured.id()));
    assert_eq!(snapshot.run_journals.len(), 1);
    assert_eq!(snapshot.run_journals[0].id, *measured.id());
    assert_eq!(snapshot.sync, None);
}

#[test]
fn journal_sync_ephemeral_run_returns_none() {
    assert_eq!(
        journal_health::journal_sync(
            &RunSubstrateState::Ephemeral,
            Some(&FlowEffectiveConfig::default())
        ),
        None
    );
}

#[tokio::test]
async fn journal_sync_durable_run_returns_configured() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().to_path_buf();
    let handle = FlowDefinition::materialize(move |_| {
        let input = one_shot();
        let output = noop_sink();
        Ok(flow! {
            name: "durable_sync",
            journals: disk_journals(base),
            stages: { src = source!(IdlePayload => input); sink = sink!(IdlePayload => output); },
            topology: { src |> sink; }
        })
    })
    .build(synced_context("off"))
    .await
    .unwrap();
    assert!(matches!(
        handle.run_substrate(),
        RunSubstrateState::Durable(_)
    ));
    let effective = handle
        .flow_effective_config()
        .map(|effective| effective.as_ref());
    assert_eq!(
        journal_health::journal_sync(handle.run_substrate(), effective),
        Some("off")
    );
    tokio::time::timeout(Duration::from_secs(30), handle.run())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn infra_collector_fast_export_interval_republishes() {
    let stage = StageId::new();
    let journal = MemoryJournal::<ChainEvent>::with_owner(JournalOwner::stage(stage));
    let journals = RunJournals {
        flow_id: FlowId::new(),
        stage_journals: vec![(
            role(&journal, RunJournalKind::Data),
            Arc::new(journal.clone()) as Arc<dyn Journal<ChainEvent>>,
        )],
        system_journals: Vec::new(),
    };
    let exporter = Arc::new(PublishedInfra::default());
    let interval = journal_health::export_interval(None);
    assert_eq!(interval, Duration::from_millis(250));
    let collector = FlowApplication::spawn_infra_metrics_collector(
        exporter.clone(),
        None,
        JournalHealthSampler::new(journals, None),
        obzenflow_runtime::pipeline::RunClock::default(),
        interval,
    );
    tokio::task::yield_now().await;
    for published in 1..=4 {
        assert_eq!(exporter.snapshots.lock().unwrap().len(), published);
        tokio::time::advance(interval).await;
        tokio::task::yield_now().await;
    }
    collector.abort();
    let snapshots = exporter.snapshots.lock().unwrap();
    assert!(snapshots
        .iter()
        .all(|snapshot| snapshot.journal_metrics.journals.contains_key(journal.id())));
}
