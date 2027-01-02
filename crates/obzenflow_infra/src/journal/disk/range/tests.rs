// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::journal::disk::identity::read_identity;
use crate::journal::disk::DiskJournal;
use obzenflow_core::event::{ChainEvent, ChainEventFactory, ChainPayload};
use obzenflow_core::{EventId, Journal, JournalOwner, StageId, WriterId};
use obzenflow_runtime::runtime_config::JournalSync;
use std::error::Error;
use std::path::PathBuf;

const SEQUENCE_OFFSET: usize = frame::HEADER_LEN + 35;

struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    stage: StageId,
    journal: DiskJournal<ChainEvent>,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.log");
        let stage = StageId::new();
        let journal =
            DiskJournal::with_owner(path.clone(), JournalOwner::stage(stage), JournalSync::Off)
                .unwrap();
        Self {
            _dir: dir,
            path,
            stage,
            journal,
        }
    }

    async fn with_records(count: usize) -> Self {
        let fixture = Self::new();
        fixture.append(count).await;
        fixture
    }

    fn event(&self) -> ChainEvent {
        ChainEventFactory::data_event(
            WriterId::from(self.stage),
            "range.test",
            std::num::NonZeroU32::MIN,
            serde_json::json!({ "amount": 5 }),
        )
    }

    async fn append(&self, count: usize) {
        for _ in 0..count {
            self.journal
                .append(self.event(), Default::default())
                .await
                .unwrap();
        }
    }

    async fn append_group(&self, name: &str, count: usize) {
        let events = (0..count).map(|_| self.event()).collect();
        self.journal
            .append_group(name, events, Default::default())
            .await
            .unwrap();
    }

    fn frame_offset(&self, index: usize) -> usize {
        let bytes = std::fs::read(&self.path).unwrap();
        (0..index).fold(0, |offset, _| {
            offset + frame::frame_length(&bytes[offset..]).unwrap()
        })
    }

    fn change_byte(&self, offset: usize, change: impl FnOnce(u8) -> u8) {
        let mut bytes = std::fs::read(&self.path).unwrap();
        bytes[offset] = change(bytes[offset]);
        std::fs::write(&self.path, bytes).unwrap();
    }

    fn damage_header(&self, index: usize) {
        self.change_byte(self.frame_offset(index), |byte| byte ^ 1);
    }

    fn damage_record(&self, index: usize) {
        let checksum = self.frame_offset(index + 1) - frame::TRAILER_LEN;
        self.change_byte(checksum, |byte| byte ^ 1);
    }

    fn change_position(&self, index: usize, position: usize) {
        self.change_byte(self.frame_offset(index) + SEQUENCE_OFFSET, |sequence| {
            assert_eq!(usize::from(sequence), index + 1);
            position as u8 + 1
        });
    }

    async fn positions(&self, position: u64, count: usize) -> Vec<u64> {
        positions(&self.journal.read_range(position, count).await.unwrap())
    }

    async fn failure(&self, position: u64, count: usize) -> String {
        let error = self.journal.read_range(position, count).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "Implementation error: The journal cannot give the records from position \
                 {position} to position {} of {}",
                position + count as u64 - 1,
                self.path.display()
            )
        );
        error.source().unwrap().to_string()
    }
}

fn positions(records: &[JournalRecord<ChainPayload>]) -> Vec<u64> {
    records
        .iter()
        .map(|record| record.local_sequence() - 1)
        .collect()
}

fn ids(records: &[JournalRecord<ChainPayload>]) -> Vec<EventId> {
    records.iter().map(|record| *record.id()).collect()
}

#[tokio::test]
async fn range_near_end_skips_damaged_prefix() {
    let fixture = Fixture::with_records(12).await;
    fixture.damage_header(1);

    assert_eq!(fixture.positions(8, 3).await, [8, 9, 10]);
}

#[tokio::test]
async fn range_near_start_skips_damaged_prefix() {
    let fixture = Fixture::with_records(12).await;
    fixture.damage_header(1);

    assert_eq!(fixture.positions(2, 3).await, [2, 3, 4]);
}

#[tokio::test]
async fn range_inside_group_returns_consecutive_positions() {
    let fixture = Fixture::with_records(2).await;
    fixture.append_group(&"g".repeat(600), 5).await;
    fixture.append_group("short", 3).await;
    fixture.append(2).await;

    for (position, count) in [(1, 3), (3, 2), (4, 4), (6, 5), (8, 1), (9, 3)] {
        let expected: Vec<u64> = (position..position + count).collect();
        assert_eq!(fixture.positions(position, count as usize).await, expected);
    }
}

#[tokio::test]
async fn range_after_append_returns_requested_position() {
    let fixture = Fixture::with_records(5).await;
    let before = fixture.journal.read_range(1, 3).await.unwrap();
    fixture.append(20).await;

    let after = fixture.journal.read_range(1, 3).await.unwrap();
    assert_eq!(positions(&after), [1, 2, 3]);
    assert_eq!(ids(&after), ids(&before));
}

#[tokio::test]
async fn range_damaged_record_fails() {
    let fixture = Fixture::with_records(12).await;
    fixture.damage_record(3);

    let offset = fixture.frame_offset(3);
    let expected = format!("the frame at offset {offset} is damaged: frame checksum mismatch");
    assert_eq!(fixture.failure(2, 3).await, expected);
    assert_eq!(fixture.failure(3, 9).await, expected);
}

#[tokio::test]
async fn range_damaged_position_fails() {
    let fixture = Fixture::with_records(12).await;
    fixture.change_position(3, 9);

    let offset = fixture.frame_offset(3);
    let expected = format!("the frame at offset {offset} is damaged: frame checksum mismatch");
    assert_eq!(fixture.failure(2, 3).await, expected);
    assert_eq!(fixture.failure(3, 9).await, expected);
}

#[tokio::test]
async fn range_damaged_position_outside_skipped() {
    let fixture = Fixture::with_records(12).await;
    fixture.change_position(3, 5);

    assert_eq!(fixture.positions(4, 3).await, [4, 5, 6]);
    assert_eq!(fixture.positions(0, 3).await, [0, 1, 2]);
}

#[tokio::test]
async fn range_damaged_definition_frame_fails() {
    let fixture = Fixture::with_records(12).await;
    fixture.damage_record(0);
    let committed = CommittedPrefix {
        bytes: std::fs::metadata(&fixture.path).unwrap().len(),
        records: 12,
    };

    let error = read_range::<ChainEvent>(
        &fixture.path,
        read_identity(&fixture.path).unwrap(),
        committed,
        8,
        2,
        &mut Decoder::cold(&fixture.path),
    )
    .unwrap_err();
    let cause = error.source().unwrap().to_string();
    assert!(
        cause.contains("the frame at offset 0 of events.log, which is damaged"),
        "{cause}"
    );
}
