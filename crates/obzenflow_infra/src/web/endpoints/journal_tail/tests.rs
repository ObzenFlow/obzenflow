// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::journal::MemoryJournal;
use obzenflow_core::event::ChainEventFactory;
use obzenflow_core::journal::read::{RunJournal, RunJournalKind};
use obzenflow_core::{FlowId, JournalOwner, StageId, WriterId};
use serde_json::{json, Value};

async fn tail(journal_id: &str, journals: RunJournals) -> (u16, Value) {
    let mut request = Request::new(
        HttpMethod::Get,
        format!("/api/flow/journals/{journal_id}/tail"),
    );
    request
        .path_params
        .insert("journal_id".into(), journal_id.into());
    let ManagedResponse::Unary(response) = JournalTailEndpoint::new(journals)
        .handle(request)
        .await
        .unwrap()
    else {
        panic!("the journal tail is a unary response");
    };
    (
        response.status,
        serde_json::from_slice(&response.body).unwrap(),
    )
}

async fn published() -> (String, RunJournals) {
    let stage = StageId::new();
    let journal = MemoryJournal::<ChainEvent>::with_owner(JournalOwner::stage(stage));
    let writer = WriterId::Stage(stage);
    journal
        .append(
            ChainEventFactory::stage_running(writer, stage),
            Default::default(),
        )
        .await
        .unwrap();
    for n in 1..=10 {
        journal
            .append(
                ChainEventFactory::data_event(
                    writer,
                    "order.validated",
                    std::num::NonZeroU32::MIN,
                    json!({ "n": n }),
                ),
                Default::default(),
            )
            .await
            .unwrap();
    }
    journal
        .append(
            ChainEventFactory::eof_event(writer, true),
            Default::default(),
        )
        .await
        .unwrap();
    let role = RunJournal {
        id: *journal.id(),
        kind: RunJournalKind::Data,
        stage: None,
    };
    (
        role.id.to_string(),
        RunJournals {
            flow_id: FlowId::new(),
            stage_journals: vec![(role, Arc::new(journal) as Arc<dyn Journal<ChainEvent>>)],
            system_journals: Vec::new(),
        },
    )
}

#[tokio::test]
async fn journal_tail_known_journal_returns_newest_records() {
    let (journal_id, journals) = published().await;
    let (status, body) = tail(&journal_id, journals).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["journal_id"], json!(journal_id));
    let records = body["records"].as_array().unwrap();
    let payloads: Vec<&str> = records
        .iter()
        .map(|record| record["payload"].as_str().unwrap())
        .collect();
    let expected: Vec<String> = (3..=10).map(|n| format!("{{\"n\":{n}}}")).collect();
    assert_eq!(payloads, expected, "{body}");
    assert!(
        records
            .iter()
            .all(|record| record["event_type"] == json!("order.validated")),
        "{body}"
    );
}

#[tokio::test]
async fn journal_tail_unknown_journal_returns_not_found() {
    let (_, journals) = published().await;
    let (status, body) = tail("journal_unknown", journals).await;
    assert_eq!(status, 404, "{body}");
}

#[test]
fn payload_cut_long_text_ends_ellipsis() {
    let long = "x".repeat(PAYLOAD_CHARS + 5);
    let cut = cut(long);
    assert_eq!(cut.chars().count(), PAYLOAD_CHARS + 1);
    assert!(cut.ends_with('…'));
}
