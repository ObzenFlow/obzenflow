// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::journal::read::open_disk_run;
use crate::journal::read::tests::Run;
use crate::journal::DiskJournal;
use obzenflow_core::event::ChainEventFactory;
use obzenflow_core::journal::read::{RunJournalKind, RunRecord, TailRead};

pub(crate) struct Served {
    pub(crate) journals: Arc<ServedJournals>,
    pub(crate) id: JournalId,
    system_id: JournalId,
    pub(crate) dir: tempfile::TempDir,
    pub(crate) journal: Arc<DiskJournal<ChainEvent>>,
}

impl Served {
    pub(crate) async fn with_records(count: u64) -> Self {
        let run = Run::new();
        for index in 0..count {
            run.data(index).await;
        }
        Self::serve(run).await
    }

    async fn serve(run: Run) -> Self {
        let snapshot = open_disk_run(run.dir.path()).await.unwrap();
        let journal = Arc::new(run.data);
        let role = snapshot
            .journals()
            .find(|role| role.kind == RunJournalKind::Data)
            .unwrap()
            .clone();
        let journals = RunJournals {
            flow_id: snapshot.identity().flow_id,
            stage_journals: vec![(role, journal.clone())],
            system_journals: Vec::new(),
        };
        Self {
            journals: Arc::new(ServedJournals::new(
                journals,
                snapshot.identity().pipeline_writer_id,
            )),
            id: *journal.id(),
            system_id: *run.system.id(),
            dir: run.dir,
            journal,
        }
    }

    async fn ask(&self, id: &str, query: &[(&str, &str)]) -> Response {
        let mut request = Request::new(HttpMethod::Get, format!("/api/flow/journals/{id}/records"));
        request.path_params.insert("journal_id".into(), id.into());
        for (name, value) in query {
            request.query_params.insert((*name).into(), (*value).into());
        }
        let endpoint = JournalRecordsEndpoint::new(self.journals.clone());
        let ManagedResponse::Unary(response) = endpoint.handle(request).await.unwrap() else {
            panic!("the records are a unary response");
        };
        response
    }

    async fn read(&self, query: &[(&str, &str)]) -> Vec<String> {
        let answer = self.ask(&self.id.to_string(), query).await;
        assert_eq!(answer.status, 200, "{query:?}");
        lines(&answer)
    }

    async fn positions(&self, query: &[(&str, &str)]) -> Vec<u64> {
        self.read(query)
            .await
            .iter()
            .map(|line| serde_json::from_str::<RunRecord>(line).unwrap())
            .map(|record| record.position.0)
            .collect()
    }

    async fn refusal(&self, query: &[(&str, &str)]) -> String {
        let answer = self.ask(&self.id.to_string(), query).await;
        assert_eq!(answer.status, 400, "{query:?}");
        error(&answer)
    }
}

pub(crate) fn lines(answer: &Response) -> Vec<String> {
    let body = std::str::from_utf8(&answer.body).unwrap();
    assert!(body.is_empty() || body.ends_with('\n'), "{body}");
    body.lines().map(str::to_owned).collect()
}

pub(crate) fn error(answer: &Response) -> String {
    let body: serde_json::Value = serde_json::from_slice(&answer.body).unwrap();
    body["error"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn records_without_position_returns_newest() {
    let served = Served::with_records(5).await;
    let mut tail = open_disk_run(served.dir.path()).await.unwrap().into_tail();
    let mut printed = Vec::new();
    while let TailRead::Record(record) = tail.read_next().await.unwrap() {
        printed.push(serde_json::to_string(&record).unwrap());
    }
    assert_eq!(printed.len(), 5);
    assert_eq!(served.read(&[("count", "3")]).await, printed[2..]);
}

#[tokio::test]
async fn records_newest_returns_consecutive_positions() {
    let run = Run::new();
    let writer = WriterId::from(run.stage);
    run.data
        .append(
            ChainEventFactory::stage_running(writer, run.stage),
            Default::default(),
        )
        .await
        .unwrap();
    for index in 0..3 {
        run.data(index).await;
    }
    run.data
        .append(
            ChainEventFactory::eof_event(writer, true),
            Default::default(),
        )
        .await
        .unwrap();
    let served = Served::serve(run).await;
    assert_eq!(served.positions(&[("count", "4")]).await, [1, 2, 3, 4]);
    assert_eq!(served.positions(&[]).await, [0, 1, 2, 3, 4]);
}

#[tokio::test]
async fn records_next_position_returns_following_record() {
    let served = Served::with_records(5).await;
    let read = served.positions(&[("position", "0"), ("count", "2")]).await;
    let next = (read.last().unwrap() + 1).to_string();
    assert_eq!(
        served
            .positions(&[("position", &next), ("count", "1")])
            .await,
        [2]
    );
}

#[tokio::test]
async fn records_position_past_end_returns_empty() {
    let served = Served::with_records(2).await;
    for position in [2, 3, u64::MAX] {
        let position = position.to_string();
        assert!(
            served.read(&[("position", &position)]).await.is_empty(),
            "{position}"
        );
    }
}

#[tokio::test]
async fn records_unprefixed_id_returns_records() {
    let served = Served::with_records(2).await;
    let prefixed = served.id.to_string();
    let unprefixed = prefixed.strip_prefix("journal_").unwrap();
    let answer = served.ask(unprefixed, &[]).await;
    assert_eq!(answer.status, 200);
    assert_eq!(lines(&answer).len(), 2);
    assert_eq!(answer.body, served.ask(&prefixed, &[]).await.body);
}

#[tokio::test]
async fn records_count_absent_returns_newest() {
    let served = Served::with_records(70).await;
    let newest: Vec<u64> = (6..70).collect();
    assert_eq!(served.positions(&[]).await, newest);
}

#[tokio::test]
async fn records_count_outside_range_refused() {
    let served = Served::with_records(1).await;
    for count in ["0", "65", "-1", "8.5", "eight", ""] {
        assert_eq!(
            served.refusal(&[("count", count)]).await,
            format!("A count is a whole number from 1 to 64. This read gives '{count}'.")
        );
    }
}

#[tokio::test]
async fn records_position_unreadable_refused() {
    let served = Served::with_records(1).await;
    for (position, printed) in [
        ("12O", "12O"),
        ("-1", "-1"),
        ("", ""),
        ("\u{1b}[2J", "\\u{1b}[2J"),
        ("\u{202e}21", "\\u{202e}21"),
    ] {
        assert_eq!(
            served.refusal(&[("position", position)]).await,
            format!(
                "The server cannot read the position '{printed}'. \
                 A position is a whole number from 0."
            )
        );
    }
}

#[tokio::test]
async fn records_parameter_unknown_refused() {
    let served = Served::with_records(1).await;
    for query in [&[("limit", "8")][..], &[("count", "8"), ("limit", "8")]] {
        assert_eq!(
            served.refusal(query).await,
            "A read takes only position and count."
        );
    }
}

#[tokio::test]
async fn records_unknown_journal_returns_404() {
    let served = Served::with_records(1).await;
    let system = served.system_id.to_string();
    for id in ["journal_00000000000000000000000000", "authorize", &system] {
        let answer = served.ask(id, &[]).await;
        assert_eq!(answer.status, 404, "{id}");
        assert_eq!(
            error(&answer),
            format!("No stage journal has the ID '{id}'.")
        );
    }
}

#[tokio::test]
async fn records_answer_returns_text_type() {
    let served = Served::with_records(1).await;
    let answer = served.ask(&served.id.to_string(), &[]).await;
    assert_eq!(answer.headers["Content-Type"], "text/plain; charset=utf-8");
}

#[tokio::test]
async fn records_answers_set_no_store() {
    let served = Served::with_records(1).await;
    let id = served.id.to_string();
    for (id, query, status) in [
        (id.as_str(), &[][..], 200),
        (id.as_str(), &[("count", "65")][..], 400),
        ("authorize", &[][..], 404),
    ] {
        let answer = served.ask(id, query).await;
        assert_eq!(answer.status, status);
        assert_eq!(answer.headers["Cache-Control"], "no-store", "{status}");
    }
}

#[tokio::test]
async fn reader_position_after_reads_matches_route() {
    let served = Served::with_records(5).await;
    let mut reader = served.journal.reader().await.unwrap();
    for _ in 0..3 {
        reader.next().await.unwrap().unwrap();
    }
    let position = reader.position().to_string();
    let not_taken = reader.next().await.unwrap().unwrap();
    let line = served
        .read(&[("position", &position), ("count", "1")])
        .await;
    let answer: RunRecord = serde_json::from_str(&line[0]).unwrap();
    assert_eq!(
        serde_json::to_value(answer.record).unwrap(),
        serde_json::to_value(not_taken).unwrap()
    );
}
