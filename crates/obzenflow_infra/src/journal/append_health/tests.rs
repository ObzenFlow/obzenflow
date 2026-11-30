// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::journal::observability::tests::event;
use crate::journal::{DiskJournal, MemoryJournal};
use obzenflow_core::event::ChainEventFactory;
use obzenflow_core::journal::{AppendFrontiers, AppendOptions, JournalCapture};
use obzenflow_core::metrics::JournalWriteHealth;
use obzenflow_core::{ChainEvent, Journal, JournalOwner, StageId};
use obzenflow_runtime::runtime_config::JournalSync;
use std::path::Path;

fn memory(stage: StageId) -> MemoryJournal<ChainEvent> {
    MemoryJournal::with_owner(JournalOwner::stage(stage))
}

fn disk(stage: StageId, directory: &Path) -> DiskJournal<ChainEvent> {
    DiskJournal::with_owner(
        directory.join("health.log"),
        JournalOwner::stage(stage),
        JournalSync::Off,
    )
    .unwrap()
}

fn settled(health: &JournalWriteHealth) -> u64 {
    health.committed_appends + health.failed_appends + health.indeterminate_appends
}

async fn group_plus_eof(journal: &impl Journal<ChainEvent>, stage: StageId) -> JournalWriteHealth {
    let members = (1..=4).map(|seq| event(stage, seq)).collect();
    journal
        .append_group("authorize", members, Default::default())
        .await
        .unwrap();
    journal
        .append(
            ChainEventFactory::eof_event(stage.into(), true),
            Default::default(),
        )
        .await
        .unwrap();
    journal.write_health().unwrap()
}

#[tokio::test]
async fn group_plus_eof_records_two_operations() {
    let directory = tempfile::tempdir().unwrap();
    let stage = StageId::new();
    let disk = disk(stage, directory.path());
    let memory = memory(stage);
    let disk_health = group_plus_eof(&disk, stage).await;
    let disk_bytes = std::fs::metadata(directory.path().join("health.log"))
        .unwrap()
        .len();
    let memory_health = group_plus_eof(&memory, stage).await;
    let journals: [(&dyn Journal<ChainEvent>, JournalWriteHealth, Option<u64>); 2] = [
        (&disk, disk_health, Some(disk_bytes)),
        (&memory, memory_health, None),
    ];
    for (journal, health, frame_bytes) in journals {
        assert_eq!(health.committed_records, 5);
        assert_eq!(health.appended_records, 5);
        assert_eq!(health.committed_appends, 2);
        assert_eq!(health.failed_appends, 0);
        assert_eq!(health.indeterminate_appends, 0);
        assert_eq!(health.append_duration_buckets.iter().sum::<u64>(), 2);
        assert!(health.append_duration_sum > obzenflow_core::time::MetricsDuration::ZERO);
        assert_eq!(health.committed_frame_bytes, frame_bytes);
        assert_eq!(health.appended_frame_bytes, frame_bytes);
        assert_eq!(
            journal.read_all_unordered().await.unwrap().len() as u64,
            health.committed_records
        );
    }
}

#[tokio::test]
async fn empty_group_append_records_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let stage = StageId::new();
    let disk = disk(stage, directory.path());
    let memory = memory(stage);
    let journals: [&dyn Journal<ChainEvent>; 2] = [&disk, &memory];
    for journal in journals {
        let opened = journal.write_health().unwrap();
        let records = journal
            .append_group("empty", Vec::new(), Default::default())
            .await
            .unwrap();
        assert!(records.is_empty());
        assert_eq!(journal.write_health().unwrap(), opened);
        assert_eq!(settled(&opened), 0);
    }
}

#[tokio::test]
async fn frontier_count_refusal_records_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let stage = StageId::new();
    let disk = disk(stage, directory.path());
    let memory = memory(stage);
    let journals: [&dyn Journal<ChainEvent>; 2] = [&disk, &memory];
    for journal in journals {
        let opened = journal.write_health().unwrap();
        let refused = journal
            .append(
                event(stage, 1),
                AppendOptions {
                    frontier: AppendFrontiers::Members(Vec::new()),
                    capture: JournalCapture::default(),
                },
            )
            .await;
        assert!(refused.is_err());
        assert_eq!(journal.write_health().unwrap(), opened);
    }
}

#[tokio::test]
async fn cloned_handles_record_one_entry() {
    let directory = tempfile::tempdir().unwrap();
    let stage = StageId::new();
    let disk = disk(stage, directory.path());
    let disk_clone = disk.clone();
    let memory = memory(stage);
    let memory_clone = memory.clone();
    let pairs: [(&dyn Journal<ChainEvent>, &dyn Journal<ChainEvent>); 2] =
        [(&disk, &disk_clone), (&memory, &memory_clone)];
    for (journal, clone) in pairs {
        journal
            .append(event(stage, 1), Default::default())
            .await
            .unwrap();
        clone
            .append(event(stage, 2), Default::default())
            .await
            .unwrap();
        let health = journal.write_health().unwrap();
        assert_eq!(clone.write_health().unwrap(), health);
        assert_eq!(health.committed_appends, 2);
        assert_eq!(health.committed_records, 2);
    }
}
