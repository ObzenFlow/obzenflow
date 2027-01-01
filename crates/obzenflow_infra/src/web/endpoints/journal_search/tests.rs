// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::journal::MemoryJournal;
use crate::web::endpoints::journal_records::tests::{error, lines, Served};
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::status::processing_status::ErrorKind;
use obzenflow_core::event::ChainEventFactory;
use obzenflow_core::journal::read::{RunJournal, RunJournalKind, RunRecord, RunStage};
use obzenflow_core::journal::AppendOptions;
use obzenflow_core::web::Response;
use obzenflow_core::{FlowId, JournalId, JournalOwner, StageId, SystemId};
use obzenflow_runtime::pipeline::RunJournals;

struct Stage {
    role: RunJournal,
    journal: Arc<MemoryJournal<ChainEvent>>,
}

impl Stage {
    fn new() -> Self {
        let id = StageId::new();
        let journal = Arc::new(MemoryJournal::with_owner(JournalOwner::stage(id)));
        let role = RunJournal {
            id: *journal.id(),
            kind: RunJournalKind::Data,
            stage: Some(RunStage {
                key: "authorize_payment".into(),
                id,
                stage_type: StageType::Transform,
                is_effectful: false,
            }),
        };
        Self { role, journal }
    }

    fn event(&self, order: &str) -> ChainEvent {
        let stage = self.role.stage.as_ref().unwrap().id;
        ChainEventFactory::data_event(
            stage.into(),
            "payment.authorized",
            std::num::NonZeroU32::MIN,
            serde_json::json!({ "order_id": order }),
        )
    }
}

fn serve(stages: Vec<Stage>) -> Arc<ServedJournals> {
    let journals = RunJournals {
        flow_id: FlowId::new(),
        stage_journals: stages
            .into_iter()
            .map(|stage| (stage.role, stage.journal as Arc<dyn Journal<ChainEvent>>))
            .collect(),
        system_journals: Vec::new(),
    };
    Arc::new(ServedJournals::new(journals, SystemId::new().into()))
}

async fn ask(served: &Arc<ServedJournals>, body: &str) -> Response {
    let mut request = Request::new(HttpMethod::Post, JOURNAL_SEARCH_PATH.into());
    request.body = body.into();
    let endpoint = JournalSearchEndpoint::new(served.clone());
    let ManagedResponse::Unary(response) = endpoint.handle(request).await.unwrap() else {
        panic!("the matches are a unary response");
    };
    response
}

async fn search(served: &Arc<ServedJournals>, text: &str) -> Vec<(JournalId, u64)> {
    let answer = ask(served, &serde_json::json!({ "text": text }).to_string()).await;
    assert_eq!(answer.status, 200, "{text}");
    lines(&answer)
        .iter()
        .map(|line| serde_json::from_str::<RunRecord>(line).unwrap())
        .map(|record| (record.journal.id, record.position.0))
        .collect()
}

async fn positions(served: &Served, text: &str) -> Vec<u64> {
    let matches = search(&served.journals, text).await;
    matches.into_iter().map(|(_, position)| position).collect()
}

#[tokio::test]
async fn search_payload_text_returns_records() {
    let served = Served::with_records(12).await;
    assert_eq!(positions(&served, r#""index":1"#).await, [11, 10, 1]);
}

#[tokio::test]
async fn search_event_id_returns_record() {
    let served = Served::with_records(3).await;
    let record = served.journal.read_range(1, 1).await.unwrap().remove(0);
    assert_eq!(positions(&served, &record.id().to_string()).await, [1]);
}

#[tokio::test]
async fn search_upper_case_returns_records() {
    let served = Served::with_records(2).await;
    assert_eq!(positions(&served, "READER.FACT").await, [1, 0]);
}

#[tokio::test]
async fn search_processing_error_returns_record() {
    let stage = Stage::new();
    let accepted = stage.event("store-4474");
    let rejected = stage
        .event("store-4475")
        .mark_as_error("The gateway gave no answer", ErrorKind::Timeout);
    for event in [accepted, rejected] {
        stage
            .journal
            .append(event, Default::default())
            .await
            .unwrap();
    }
    let id = stage.role.id;
    let served = serve(vec![stage]);
    assert_eq!(search(&served, "gateway gave no").await, [(id, 1)]);
}

#[tokio::test]
async fn search_envelope_text_returns_nothing() {
    let served = Served::with_records(1).await;
    let record = served.journal.read_range(0, 1).await.unwrap().remove(0);
    let run = record.envelope.provenance.journal.run_id.to_string();
    for text in [run.as_str(), "source_fact", "vector_clock"] {
        assert!(positions(&served, text).await.is_empty(), "{text}");
    }
}

#[tokio::test]
async fn search_many_matches_returns_newest() {
    let served = Served::with_records(70).await;
    let newest: Vec<u64> = (6..70).rev().collect();
    assert_eq!(positions(&served, "reader.fact").await, newest);
}

#[tokio::test]
async fn search_long_journal_returns_oldest() {
    let stage = Stage::new();
    for index in 0..RANGE_RECORDS + 2 {
        let order = if index < 2 {
            "store-4475"
        } else {
            "store-4476"
        };
        let event = stage.event(order);
        stage
            .journal
            .append(event, Default::default())
            .await
            .unwrap();
    }
    let id = stage.role.id;
    let served = serve(vec![stage]);
    assert_eq!(search(&served, "store-4475").await, [(id, 1), (id, 0)]);
}

#[tokio::test]
async fn search_matches_follow_causal_order() {
    let mut stages = [Stage::new(), Stage::new()];
    stages.sort_by_key(|stage| stage.role.id);
    let [later, earlier] = stages;
    let order = earlier.event("store-4475");
    let cause = earlier
        .journal
        .append(order, Default::default())
        .await
        .unwrap();
    let options = AppendOptions::from_record(Some(&cause)).unwrap();
    let payment = later.event("store-4475");
    later.journal.append(payment, options).await.unwrap();
    let expected = [(earlier.role.id, 0), (later.role.id, 0)];
    let served = serve(vec![later, earlier]);
    assert_eq!(search(&served, "store-4475").await, expected);
}

#[tokio::test]
async fn search_empty_text_refused() {
    let served = serve(Vec::new());
    for body in [r#"{"text":""}"#, r#"{"text":"  "}"#] {
        let answer = ask(&served, body).await;
        assert_eq!(answer.status, 400, "{body}");
        assert_eq!(error(&answer), "A search needs a text.");
    }
}

#[tokio::test]
async fn search_malformed_request_refused() {
    let served = serve(Vec::new());
    for body in [
        "",
        "store-4475",
        "{}",
        r#"["store-4475"]"#,
        r#"{"text":4475}"#,
        r#"{"text":"store-4475","count":8}"#,
    ] {
        let answer = ask(&served, body).await;
        assert_eq!(answer.status, 400, "{body}");
        assert_eq!(
            error(&answer),
            "A search takes a JSON object with only a text."
        );
    }
}
