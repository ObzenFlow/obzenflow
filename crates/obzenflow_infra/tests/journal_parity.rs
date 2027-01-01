// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Simple parity test to ensure DiskJournal and MemoryJournal behave identically

use obzenflow_core::event::chain_event::{ChainEvent, ChainEventFactory};
use obzenflow_core::event::system_event::SystemEventFactory;
use obzenflow_core::event::types::EventId;
use obzenflow_core::event::vector_clock::CausalOrderingService;
use obzenflow_core::event::{CommandDiscardDisposition, SystemEvent};
use obzenflow_core::journal::journal_owner::JournalOwner;
use obzenflow_core::journal::AppendOptions;
use obzenflow_core::Journal;
use obzenflow_core::{StageId, SystemId, WriterId};
use obzenflow_infra::journal::{DiskJournal, MemoryJournal};
use obzenflow_runtime::runtime_config::JournalSync;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

#[tokio::test]
async fn test_journal_parity() {
    // Create both journals
    let temp_dir = TempDir::new().unwrap();
    let owner = JournalOwner::stage(StageId::new());
    let log_path = temp_dir.path().join("parity_test.log");
    let disk_journal =
        Arc::new(DiskJournal::with_owner(log_path, owner.clone(), JournalSync::Off).unwrap())
            as Arc<dyn Journal<ChainEvent> + Send + Sync>;

    let memory_journal =
        Arc::new(MemoryJournal::with_owner(owner)) as Arc<dyn Journal<ChainEvent> + Send + Sync>;

    // Test data
    let writer1 = WriterId::from(StageId::new());
    let writer2 = WriterId::from(StageId::new());

    let event1 = ChainEventFactory::data_event(
        writer1,
        "test.first",
        std::num::NonZeroU32::new(37).unwrap(),
        json!({ "value": 42 }),
    );
    let event2 = ChainEventFactory::data_event(
        writer1,
        "test.second",
        std::num::NonZeroU32::MIN,
        json!({ "value": 84 }),
    );
    let event3 = ChainEventFactory::data_event(
        writer2,
        "test.parallel",
        std::num::NonZeroU32::MIN,
        json!({ "value": 100 }),
    );
    let event4 = ChainEventFactory::data_event(
        writer1,
        "test.third",
        std::num::NonZeroU32::MIN,
        json!({ "value": 168 }),
    );

    // Test both journals with identical operations
    for journal in [&disk_journal, &memory_journal] {
        // Event 1: No parent
        let envelope1 = journal
            .append(event1.clone(), Default::default())
            .await
            .unwrap();

        // Event 2: Child of event 1
        let envelope2 = journal
            .append(
                event2.clone(),
                AppendOptions::from_record(Some(&envelope1)).unwrap(),
            )
            .await
            .unwrap();

        // Event 3: From different writer, no parent
        journal
            .append(event3.clone(), Default::default())
            .await
            .unwrap();

        // Event 4: Child of event 2
        journal
            .append(
                event4.clone(),
                AppendOptions::from_record(Some(&envelope2)).unwrap(),
            )
            .await
            .unwrap();
    }

    // Compare results
    let disk_events = disk_journal.read_causally_ordered().await.unwrap();
    let memory_events = memory_journal.read_causally_ordered().await.unwrap();

    // Should have same number of events
    assert_eq!(disk_events.len(), 4, "DiskJournal should have 4 events");
    assert_eq!(memory_events.len(), 4, "MemoryJournal should have 4 events");

    // Compare each event
    for (i, (disk_event, memory_event)) in disk_events.iter().zip(memory_events.iter()).enumerate()
    {
        assert_eq!(
            disk_event.envelope.provenance.event.id, memory_event.envelope.provenance.event.id,
            "EventId mismatch at index {i}"
        );
        assert_eq!(
            disk_event.event_type(),
            memory_event.event_type(),
            "Event type mismatch at index {i}"
        );

        assert_eq!(
            disk_event.envelope.provenance.event.payload_schema_version,
            memory_event
                .envelope
                .provenance
                .event
                .payload_schema_version
        );
        let jsonl = serde_json::to_string(disk_event).unwrap();
        let decoded: obzenflow_core::JournalRecord<obzenflow_core::event::ChainPayload> =
            serde_json::from_str(&jsonl).unwrap();
        assert_eq!(
            decoded
                .envelope
                .provenance
                .event
                .payload_schema_version
                .get(),
            if i == 0 { 37 } else { 1 }
        );

        assert_eq!(
            disk_event.payload(),
            memory_event.payload(),
            "Payload mismatch at index {i}"
        );

        assert_eq!(
            disk_event.envelope.provenance.event.writer_id,
            memory_event.envelope.provenance.event.writer_id,
            "Writer ID mismatch at index {i}"
        );
    }

    // Test read_event
    let first_disk_id = &disk_events[0].envelope.provenance.event.id;
    let first_memory_id = &memory_events[0].envelope.provenance.event.id;

    let disk_lookup = disk_journal.read_event(first_disk_id).await.unwrap();
    let memory_lookup = memory_journal.read_event(first_memory_id).await.unwrap();

    assert!(disk_lookup.is_some(), "DiskJournal should find event by ID");
    assert!(
        memory_lookup.is_some(),
        "MemoryJournal should find event by ID"
    );

    // Test read_causally_after
    let disk_after = disk_journal
        .read_causally_after(first_disk_id)
        .await
        .unwrap();
    let memory_after = memory_journal
        .read_causally_after(first_memory_id)
        .await
        .unwrap();

    assert_eq!(
        disk_after.len(),
        3,
        "DiskJournal should have 3 events after first"
    );
    assert_eq!(
        memory_after.len(),
        3,
        "MemoryJournal should have 3 events after first"
    );
}

#[tokio::test]
async fn test_journal_physical_order_precedes_event_id_across_authors() {
    let temp_dir = TempDir::new().unwrap();
    let owner = JournalOwner::stage(StageId::new());
    let log_path = temp_dir.path().join("tiebreak_test.log");

    let disk_journal =
        Arc::new(DiskJournal::with_owner(log_path, owner.clone(), JournalSync::Off).unwrap())
            as Arc<dyn Journal<ChainEvent> + Send + Sync>;
    let memory_journal =
        Arc::new(MemoryJournal::with_owner(owner)) as Arc<dyn Journal<ChainEvent> + Send + Sync>;

    let writer_a = WriterId::from(StageId::new());
    let writer_b = WriterId::from(StageId::new());

    let mut a = ChainEventFactory::data_event(
        writer_a,
        "test.concurrent",
        std::num::NonZeroU32::MIN,
        json!({ "i": 1 }),
    );
    a.id = EventId::new();

    let mut b = ChainEventFactory::data_event(
        writer_b,
        "test.concurrent",
        std::num::NonZeroU32::MIN,
        json!({ "i": 0 }),
    );
    b.id = EventId::new();

    let (low, high) = if a.id < b.id { (a, b) } else { (b, a) };

    for journal in [&disk_journal, &memory_journal] {
        journal
            .append(high.clone(), Default::default())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        journal
            .append(low.clone(), Default::default())
            .await
            .unwrap();

        let ordered = journal.read_causally_ordered().await.unwrap();
        assert!(CausalOrderingService::happened_before(
            &ordered[0].envelope.provenance.journal.vector_clock,
            &ordered[1].envelope.provenance.journal.vector_clock,
        ));
        let ordered_ids: Vec<_> = ordered
            .iter()
            .map(|e| e.envelope.provenance.event.id)
            .collect();
        assert_eq!(
            ordered_ids,
            vec![high.id, low.id],
            "one physical journal preserves commit order across authors"
        );
    }

    // Parity: disk and memory should agree on the deterministic order.
    let disk_ids: Vec<_> = disk_journal
        .read_causally_ordered()
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.envelope.provenance.event.id)
        .collect();
    let memory_ids: Vec<_> = memory_journal
        .read_causally_ordered()
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.envelope.provenance.event.id)
        .collect();
    assert_eq!(disk_ids, memory_ids);
}

#[tokio::test]
async fn test_read_causally_after_matches_slice_across_event_authors() {
    let temp_dir = TempDir::new().unwrap();
    let owner = JournalOwner::stage(StageId::new());
    let log_path = temp_dir.path().join("after_slice_test.log");

    let disk_journal =
        Arc::new(DiskJournal::with_owner(log_path, owner.clone(), JournalSync::Off).unwrap())
            as Arc<dyn Journal<ChainEvent> + Send + Sync>;
    let memory_journal =
        Arc::new(MemoryJournal::with_owner(owner)) as Arc<dyn Journal<ChainEvent> + Send + Sync>;

    let writer_a = WriterId::from(StageId::new());
    let writer_b = WriterId::from(StageId::new());

    let event_a = ChainEventFactory::data_event(
        writer_a,
        "test.a",
        std::num::NonZeroU32::MIN,
        json!({ "seq": "a" }),
    );
    let event_b = ChainEventFactory::data_event(
        writer_b,
        "test.b",
        std::num::NonZeroU32::MIN,
        json!({ "seq": "b" }),
    );
    let event_c = ChainEventFactory::data_event(
        writer_a,
        "test.c",
        std::num::NonZeroU32::MIN,
        json!({ "seq": "c" }),
    );

    for journal in [&disk_journal, &memory_journal] {
        let env_a = journal
            .append(event_a.clone(), Default::default())
            .await
            .unwrap();
        journal
            .append(event_b.clone(), Default::default())
            .await
            .unwrap();
        journal
            .append(
                event_c.clone(),
                AppendOptions::from_record(Some(&env_a)).unwrap(),
            )
            .await
            .unwrap();

        let ordered = journal.read_causally_ordered().await.unwrap();
        assert_eq!(ordered.len(), 3);

        let reference_id = ordered[0].envelope.provenance.event.id;
        let expected_ids: Vec<_> = ordered
            .iter()
            .skip(1)
            .map(|e| e.envelope.provenance.event.id)
            .collect();

        let after = journal.read_causally_after(&reference_id).await.unwrap();
        let after_ids: Vec<_> = after
            .into_iter()
            .map(|e| e.envelope.provenance.event.id)
            .collect();

        assert_eq!(after_ids, expected_ids);
    }
}

// Concurrency is between physical journals, not event authors in one journal.
fn independent_journal_sets<const N: usize>(
    directory: &std::path::Path,
) -> [[Arc<dyn Journal<ChainEvent>>; N]; 2] {
    let owners: [_; N] = std::array::from_fn(|_| JournalOwner::stage(StageId::new()));
    let disk = std::array::from_fn(|index| {
        Arc::new(
            DiskJournal::with_owner(
                directory.join(format!("branch_{index}.log")),
                owners[index].clone(),
                JournalSync::Off,
            )
            .unwrap(),
        ) as Arc<dyn Journal<ChainEvent>>
    });
    let memory = std::array::from_fn(|index| {
        Arc::new(MemoryJournal::with_owner(owners[index].clone())) as Arc<dyn Journal<ChainEvent>>
    });
    [disk, memory]
}

#[tokio::test]
async fn test_diamond_like_dag_respects_causality_and_event_id() {
    let temp_dir = TempDir::new().unwrap();
    let writer_root = WriterId::from(StageId::new());
    let writer_left = WriterId::from(StageId::new());
    let writer_right = WriterId::from(StageId::new());
    let writer_join = WriterId::from(StageId::new());

    let mut root = ChainEventFactory::data_event(
        writer_root,
        "test.root",
        std::num::NonZeroU32::MIN,
        json!({ "n": 0 }),
    );
    root.id = EventId::from_string("11111111111111111111111111").unwrap();

    let mut left = ChainEventFactory::data_event(
        writer_left,
        "test.left",
        std::num::NonZeroU32::MIN,
        json!({ "n": 1 }),
    );
    left.id = EventId::from_string("00000000000000000000000000").unwrap();

    let mut right = ChainEventFactory::data_event(
        writer_right,
        "test.right",
        std::num::NonZeroU32::MIN,
        json!({ "n": 2 }),
    );
    right.id = EventId::from_string("ZZZZZZZZZZZZZZZZZZZZZZZZZZ").unwrap();

    let mut merge_left = ChainEventFactory::data_event(
        writer_join,
        "test.merge_left",
        std::num::NonZeroU32::MIN,
        json!({ "n": 3 }),
    );
    merge_left.id = EventId::from_string("22222222222222222222222222").unwrap();

    let mut join = ChainEventFactory::data_event(
        writer_join,
        "test.join",
        std::num::NonZeroU32::MIN,
        json!({ "n": 4 }),
    );
    join.id = EventId::from_string("33333333333333333333333333").unwrap();

    for [root_journal, left_journal, right_journal, join_journal] in
        independent_journal_sets::<4>(temp_dir.path())
    {
        let env_root = root_journal
            .append(root.clone(), Default::default())
            .await
            .unwrap();

        let env_right = right_journal
            .append(
                right.clone(),
                AppendOptions::from_record(Some(&env_root)).unwrap(),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        let env_left = left_journal
            .append(
                left.clone(),
                AppendOptions::from_record(Some(&env_root)).unwrap(),
            )
            .await
            .unwrap();

        let env_merge_left = join_journal
            .append(
                merge_left.clone(),
                AppendOptions::from_record(Some(&env_left)).unwrap(),
            )
            .await
            .unwrap();
        let env_join = join_journal
            .append(
                join.clone(),
                AppendOptions::from_record(Some(&env_right)).unwrap(),
            )
            .await
            .unwrap();

        assert!(
            obzenflow_core::event::vector_clock::CausalOrderingService::happened_before(
                &env_root.envelope.provenance.journal.vector_clock,
                &env_left.envelope.provenance.journal.vector_clock
            )
        );
        assert!(
            obzenflow_core::event::vector_clock::CausalOrderingService::happened_before(
                &env_root.envelope.provenance.journal.vector_clock,
                &env_right.envelope.provenance.journal.vector_clock
            )
        );
        assert!(
            obzenflow_core::event::vector_clock::CausalOrderingService::are_concurrent(
                &env_left.envelope.provenance.journal.vector_clock,
                &env_right.envelope.provenance.journal.vector_clock
            )
        );

        assert!(
            obzenflow_core::event::vector_clock::CausalOrderingService::happened_before(
                &env_left.envelope.provenance.journal.vector_clock,
                &env_join.envelope.provenance.journal.vector_clock
            )
        );
        assert!(
            obzenflow_core::event::vector_clock::CausalOrderingService::happened_before(
                &env_right.envelope.provenance.journal.vector_clock,
                &env_join.envelope.provenance.journal.vector_clock
            )
        );
        assert!(
            obzenflow_core::event::vector_clock::CausalOrderingService::happened_before(
                &env_merge_left.envelope.provenance.journal.vector_clock,
                &env_join.envelope.provenance.journal.vector_clock
            )
        );

        let mut records = Vec::new();
        for journal in [&root_journal, &left_journal, &right_journal, &join_journal] {
            records.extend(journal.read_causally_ordered().await.unwrap());
        }
        let ordered = CausalOrderingService::order_envelopes_by_event_id(records).unwrap();
        let ordered_ids: Vec<_> = ordered
            .iter()
            .map(|e| e.envelope.provenance.event.id)
            .collect();
        assert_eq!(
            ordered_ids,
            vec![root.id, left.id, right.id, merge_left.id, join.id],
        );
    }
}

#[tokio::test]
async fn test_diamond_like_dag_is_timestamp_independent_for_concurrent_siblings() {
    let temp_dir = TempDir::new().unwrap();
    let writer_root = WriterId::from(StageId::new());
    let writer_left = WriterId::from(StageId::new());
    let writer_right = WriterId::from(StageId::new());
    let writer_join = WriterId::from(StageId::new());

    let mut root = ChainEventFactory::data_event(
        writer_root,
        "test.root",
        std::num::NonZeroU32::MIN,
        json!({ "n": 0 }),
    );
    root.id = EventId::from_string("11111111111111111111111111").unwrap();

    let mut left = ChainEventFactory::data_event(
        writer_left,
        "test.left",
        std::num::NonZeroU32::MIN,
        json!({ "n": 1 }),
    );
    left.id = EventId::from_string("00000000000000000000000000").unwrap();

    let mut right = ChainEventFactory::data_event(
        writer_right,
        "test.right",
        std::num::NonZeroU32::MIN,
        json!({ "n": 2 }),
    );
    right.id = EventId::from_string("ZZZZZZZZZZZZZZZZZZZZZZZZZZ").unwrap();

    let mut merge_left = ChainEventFactory::data_event(
        writer_join,
        "test.merge_left",
        std::num::NonZeroU32::MIN,
        json!({ "n": 3 }),
    );
    merge_left.id = EventId::from_string("22222222222222222222222222").unwrap();

    let mut join = ChainEventFactory::data_event(
        writer_join,
        "test.join",
        std::num::NonZeroU32::MIN,
        json!({ "n": 4 }),
    );
    join.id = EventId::from_string("33333333333333333333333333").unwrap();

    for [root_journal, left_journal, right_journal, join_journal] in
        independent_journal_sets::<4>(temp_dir.path())
    {
        let env_root = root_journal
            .append(root.clone(), Default::default())
            .await
            .unwrap();

        // Append the higher EventId sibling first, then the lower EventId sibling.
        // If wall-clock timestamps were used as a concurrent tie-break, this would tend to order
        // right then left.
        let env_right = right_journal
            .append(
                right.clone(),
                AppendOptions::from_record(Some(&env_root)).unwrap(),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        let env_left = left_journal
            .append(
                left.clone(),
                AppendOptions::from_record(Some(&env_root)).unwrap(),
            )
            .await
            .unwrap();

        join_journal
            .append(
                merge_left.clone(),
                AppendOptions::from_record(Some(&env_left)).unwrap(),
            )
            .await
            .unwrap();
        join_journal
            .append(
                join.clone(),
                AppendOptions::from_record(Some(&env_right)).unwrap(),
            )
            .await
            .unwrap();

        let mut records = Vec::new();
        for journal in [&root_journal, &left_journal, &right_journal, &join_journal] {
            records.extend(journal.read_causally_ordered().await.unwrap());
        }
        let ordered = CausalOrderingService::order_envelopes_by_event_id(records).unwrap();
        let ordered_ids: Vec<_> = ordered
            .iter()
            .map(|e| e.envelope.provenance.event.id)
            .collect();
        assert_eq!(
            ordered_ids[0..3],
            [root.id, left.id, right.id],
            "concurrent siblings should be ordered by EventId, not by append-time timestamp"
        );
    }
}

#[tokio::test]
async fn test_reader_surface_parity() {
    // FLOWIP-120t: the reader/position surfaces are backend-specific, so parity
    // is asserted directly. A reader created at position N matches a reader
    // advanced past N records, on both backends.
    let temp_dir = TempDir::new().unwrap();
    let owner = JournalOwner::stage(StageId::new());
    let log_path = temp_dir.path().join("reader_surface.log");
    let disk = Arc::new(DiskJournal::with_owner(log_path, owner.clone(), JournalSync::Off).unwrap())
        as Arc<dyn Journal<ChainEvent> + Send + Sync>;
    let memory =
        Arc::new(MemoryJournal::with_owner(owner)) as Arc<dyn Journal<ChainEvent> + Send + Sync>;

    let writer = WriterId::from(StageId::new());
    const N: usize = 6;
    // The same chained sequence goes to both, so event ids match across backends
    // and a single writer makes append order the unambiguous read order.
    let events: Vec<ChainEvent> = (0..N)
        .map(|i| {
            ChainEventFactory::data_event(
                writer,
                "reader.surface",
                std::num::NonZeroU32::MIN,
                json!({ "i": i }),
            )
        })
        .collect();
    let ids: Vec<_> = events.iter().map(|e| e.id).collect();

    for journal in [&disk, &memory] {
        let mut parent = None;
        for event in &events {
            let env = journal
                .append(
                    event.clone(),
                    AppendOptions::from_record(parent.as_ref()).unwrap(),
                )
                .await
                .unwrap();
            parent = Some(env);
        }
    }

    // reader(): yields every event in append order, position climbs, ends at_end.
    for journal in [&disk, &memory] {
        let mut reader = journal.reader().await.unwrap();
        for (i, id) in ids.iter().enumerate() {
            let env = reader.next().await.unwrap().expect("event");
            assert_eq!(
                env.envelope.provenance.event.id, *id,
                "reader order mismatch at {i}"
            );
            assert_eq!(reader.position(), i as u64 + 1);
        }
        assert!(reader.next().await.unwrap().is_none());
        assert!(reader.is_at_end());
    }

    // reader_from(k): starts at position k and yields event k next, identically
    // on disk and memory (the round-trip with an advanced reader).
    for k in [0usize, 2, N] {
        for journal in [&disk, &memory] {
            let mut reader = journal.reader_from(k as u64).await.unwrap();
            assert_eq!(reader.position(), k as u64, "reader_from({k}) position");
            if k < N {
                let env = reader.next().await.unwrap().expect("event");
                assert_eq!(
                    env.envelope.provenance.event.id, ids[k],
                    "reader_from({k}) first event"
                );
            } else {
                assert!(reader.next().await.unwrap().is_none());
            }
        }
    }

    // read_event by id: both backends find every event and miss an unknown id.
    for id in &ids {
        assert!(disk.read_event(id).await.unwrap().is_some());
        assert!(memory.read_event(id).await.unwrap().is_some());
    }
    assert!(disk.read_event(&EventId::new()).await.unwrap().is_none());
    assert!(memory.read_event(&EventId::new()).await.unwrap().is_none());

    // read_last_n: most recent first, identical across backends.
    let disk_last: Vec<_> = disk
        .read_last_n(3)
        .await
        .unwrap()
        .iter()
        .map(|e| e.envelope.provenance.event.id)
        .collect();
    let memory_last: Vec<_> = memory
        .read_last_n(3)
        .await
        .unwrap()
        .iter()
        .map(|e| e.envelope.provenance.event.id)
        .collect();
    assert_eq!(
        disk_last,
        vec![ids[5], ids[4], ids[3]],
        "read_last_n must be most-recent-first"
    );
    assert_eq!(disk_last, memory_last, "read_last_n parity");
}

#[tokio::test]
async fn test_system_event_parity() {
    // FLOWIP-120t: parity must hold for SystemEvent journals too, not only
    // ChainEvent.
    let temp_dir = TempDir::new().unwrap();
    let owner = JournalOwner::system(SystemId::new());
    let log_path = temp_dir.path().join("system_parity.log");
    let disk = Arc::new(
        DiskJournal::<SystemEvent>::with_owner(log_path, owner.clone(), JournalSync::Off).unwrap(),
    ) as Arc<dyn Journal<SystemEvent> + Send + Sync>;
    let memory = Arc::new(MemoryJournal::<SystemEvent>::with_owner(owner))
        as Arc<dyn Journal<SystemEvent> + Send + Sync>;

    let factory = SystemEventFactory::new(SystemId::new());
    let events = vec![
        factory.pipeline_running(),
        factory.pipeline_draining(),
        factory.pipeline_drained(),
    ];

    for journal in [&disk, &memory] {
        let mut parent = None;
        for event in &events {
            let env = journal
                .append(
                    event.clone(),
                    AppendOptions::from_record(parent.as_ref()).unwrap(),
                )
                .await
                .unwrap();
            parent = Some(env);
        }
    }

    let disk_ordered: Vec<_> = disk
        .read_causally_ordered()
        .await
        .unwrap()
        .iter()
        .map(|e| *e.id())
        .collect();
    let memory_ordered: Vec<_> = memory
        .read_causally_ordered()
        .await
        .unwrap()
        .iter()
        .map(|e| *e.id())
        .collect();
    assert_eq!(disk_ordered.len(), 3);
    assert_eq!(
        disk_ordered, memory_ordered,
        "SystemEvent causal-order parity"
    );

    // reader() parity: both yield all three.
    for journal in [&disk, &memory] {
        let mut reader = journal.reader().await.unwrap();
        let mut count = 0;
        while reader.next().await.unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 3);
    }

    // read_last_n most-recent-first parity.
    let disk_last: Vec<_> = disk
        .read_last_n(2)
        .await
        .unwrap()
        .iter()
        .map(|e| *e.id())
        .collect();
    let memory_last: Vec<_> = memory
        .read_last_n(2)
        .await
        .unwrap()
        .iter()
        .map(|e| *e.id())
        .collect();
    assert_eq!(disk_last.len(), 2);
    assert_eq!(disk_last, memory_last, "SystemEvent read_last_n parity");
}

#[tokio::test]
async fn discarded_command_facts_survive_disk_reopen_and_json_round_trip() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("discarded_commands.log");
    let stage_id = StageId::new();
    let owner = JournalOwner::stage(stage_id);
    let disk = DiskJournal::<ChainEvent>::with_owner(path.clone(), owner.clone(), JournalSync::Off)
        .unwrap();
    let memory = MemoryJournal::<ChainEvent>::with_owner(owner.clone());
    for (command, disposition, error) in [
        ("Ready", CommandDiscardDisposition::ObsoleteControl, None),
        (
            "Error",
            CommandDiscardDisposition::UnexpectedError,
            Some("late failure"),
        ),
        (
            "Error",
            CommandDiscardDisposition::ObsoleteControl,
            Some("user_stop"),
        ),
    ] {
        let event = obzenflow_core::event::ChainEventFactory::execution_event(
            WriterId::from(stage_id),
            obzenflow_core::event::payloads::execution_payload::ExecutionPayload::SupervisorCommandDiscarded {
                supervisor: "transform_orders".into(),
                terminal_state: "Drained".into(),
                command: command.into(),
                disposition,
                error: error.map(str::to_owned),
            },
        );
        disk.append(event.clone(), Default::default())
            .await
            .unwrap();
        memory.append(event, Default::default()).await.unwrap();
    }
    drop(disk);
    let reopened = DiskJournal::<ChainEvent>::with_owner(path, owner, JournalSync::Off).unwrap();
    let actual = reopened.read_all_unordered().await.unwrap();
    let expected = memory.read_all_unordered().await.unwrap();
    assert_eq!(actual.len(), 3);
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.id(), expected.id());
        assert_eq!(*actual.writer_id(), WriterId::from(stage_id));
        assert_eq!(
            actual.envelope.provenance.event.event_type,
            "execution.supervisor.command_discarded"
        );
        assert_eq!(
            serde_json::to_value(&actual.payload).unwrap(),
            serde_json::to_value(&expected.payload).unwrap()
        );
        let json = serde_json::to_value(actual).unwrap();
        let decoded: obzenflow_core::event::journal_record::ChainJournalRecord =
            serde_json::from_value(json.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), json);
    }
}

#[tokio::test]
async fn range_disk_memory_returns_same_records() {
    let temp_dir = TempDir::new().unwrap();
    let owner = JournalOwner::stage(StageId::new());
    let log_path = temp_dir.path().join("range_parity.log");
    let disk: Arc<dyn Journal<ChainEvent>> =
        Arc::new(DiskJournal::with_owner(log_path, owner.clone(), JournalSync::Off).unwrap());
    let memory: Arc<dyn Journal<ChainEvent>> = Arc::new(MemoryJournal::with_owner(owner));
    let writer = WriterId::from(StageId::new());
    let events: Vec<_> = (0..20)
        .map(|index| {
            ChainEventFactory::data_event(
                writer,
                "test.range",
                std::num::NonZeroU32::MIN,
                json!({ "index": index }),
            )
        })
        .collect();
    for journal in [&disk, &memory] {
        for event in &events[..7] {
            journal
                .append(event.clone(), Default::default())
                .await
                .unwrap();
        }
        journal
            .append_group("batch", events[7..12].to_vec(), Default::default())
            .await
            .unwrap();
        for event in &events[12..] {
            journal
                .append(event.clone(), Default::default())
                .await
                .unwrap();
        }
    }

    let ranges = [
        (0, 64),
        (0, 1),
        (3, 6),
        (8, 2),
        (11, 4),
        (19, 1),
        (18, 9),
        (20, 5),
        (u64::MAX, 5),
        (4, 0),
    ];
    for (position, count) in ranges {
        let mut found = Vec::new();
        for journal in [&disk, &memory] {
            let records = journal.read_range(position, count).await.unwrap();
            found.push(
                records
                    .iter()
                    .map(|record| (record.local_sequence() - 1, *record.id()))
                    .collect::<Vec<_>>(),
            );
        }
        let expected: Vec<_> = events
            .iter()
            .enumerate()
            .map(|(index, event)| (index as u64, event.id))
            .skip(usize::try_from(position).unwrap())
            .take(count)
            .collect();
        assert_eq!(found, [expected.clone(), expected], "{position} {count}");
    }
}
