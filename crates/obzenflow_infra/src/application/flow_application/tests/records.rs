// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::journal::read::open_disk_run;
use obzenflow_core::journal::read::{RunJournalKind, TailRead};
use obzenflow_core::JournalId;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

const SERVER: &str = r#"
[server]
enabled = true
host = "127.0.0.1"
port = 8080
startup_mode = "manual"
on_terminal = "park"
[server.cors]
mode = "allow-list"
allow_origins = ["http://127.0.0.1:1"]
[journal]
sync = "off"
"#;

const STUDIO: &str = r#"
[studio]
enabled = true
phonebook_url = "http://127.0.0.1:1"
job_id = "records"
advertise_url = "http://127.0.0.1:8080"
"#;

struct CompletedRun {
    dir: tempfile::TempDir,
    address: SocketAddr,
    flow: Arc<FlowHandle>,
    stop: oneshot::Sender<ShutdownSignal>,
    application: JoinHandle<Result<(), ApplicationError>>,
}

impl CompletedRun {
    async fn hosted(settings: String) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("obzenflow.toml");
        std::fs::write(&config, settings).unwrap();
        let journals = dir.path().join("journals");
        std::fs::create_dir_all(&journals).unwrap();
        let (bound_tx, bound_rx) = oneshot::channel();
        let (flow_tx, flow_rx) = oneshot::channel();
        let flow_tx = Mutex::new(Some(flow_tx));
        let (stop, stop_rx) = oneshot::channel();
        let application = tokio::spawn(FlowApplication::launch(
            FlowDefinition::materialize(move |_| {
                let source = one_shot();
                let sink = noop_sink();
                Ok(flow! {
                    name: "hosted_records", journals: disk_journals(journals),
                    stages: { src = source!(IdlePayload => source); sink = sink!(IdlePayload => sink); },
                    topology: { src |> sink; }
                })
            }),
            LaunchParams {
                test_bound_address: Some(bound_tx),
                cli_args: Some(vec![
                    "hosted-records".into(),
                    "--server-port".into(),
                    "0".into(),
                    "--config".into(),
                    config.into_os_string(),
                ]),
                test_shutdown_signal: Some(stop_rx),
                flow_handle_hooks: vec![Box::new(move |flow| {
                    if let Some(sender) = flow_tx.lock().unwrap().take() {
                        assert!(
                            sender.send(flow.clone()).is_ok(),
                            "the test awaits the flow"
                        );
                    }
                    Ok(tokio::spawn(async {}))
                })],
                ..LaunchParams::default()
            },
        ));
        let address = bound_rx.await.unwrap();
        let flow: Arc<FlowHandle> = flow_rx.await.unwrap();
        flow.wait_for_ready().await.unwrap();
        flow.start().await.unwrap();
        flow.wait_for_completion().await.unwrap();
        Self {
            dir,
            address,
            flow,
            stop,
            application,
        }
    }

    fn source_journal(&self) -> JournalId {
        self.flow
            .run_journals()
            .stage_journals
            .iter()
            .map(|(role, _)| role)
            .find(|role| {
                role.kind == RunJournalKind::Data
                    && role.stage.as_ref().is_some_and(|stage| stage.key == "src")
            })
            .unwrap()
            .id
    }

    async fn printed(&self, journal: JournalId) -> String {
        let run = std::fs::read_dir(self.dir.path().join("journals/flows"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_dir())
            .unwrap();
        let mut tail = open_disk_run(&run).await.unwrap().into_tail();
        let mut lines = String::new();
        while let TailRead::Record(record) = tail.read_next().await.unwrap() {
            if record.journal.id == journal {
                lines.push_str(&serde_json::to_string(&record).unwrap());
                lines.push('\n');
            }
        }
        lines
    }

    async fn ask(&self, journal: JournalId, host: &str) -> (String, String) {
        self.send(&format!(
            "GET /api/flow/journals/{journal}/records HTTP/1.1\r\nHost: {host}\r\n\
             Connection: close\r\n\r\n"
        ))
        .await
    }

    async fn search(&self, text: &str) -> (String, String) {
        let body = serde_json::json!({ "text": text }).to_string();
        self.send(&format!(
            "POST /api/flow/journals/search HTTP/1.1\r\nHost: localhost\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ))
        .await
    }

    async fn send(&self, request: &str) -> (String, String) {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        let (head, body) = answer.split_once("\r\n\r\n").unwrap();
        (head.split(' ').nth(1).unwrap().into(), body.into())
    }

    async fn stop(self) {
        assert!(self.stop.send(ShutdownSignal::Sigint).is_ok());
        tokio::time::timeout(Duration::from_secs(10), self.application)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_loopback_request_returns_records() {
    let run = CompletedRun::hosted(format!("{SERVER}{STUDIO}")).await;
    let journal = run.source_journal();
    let printed = run.printed(journal).await;
    assert!(
        printed.contains("\"kind\":\"source_fact\""),
        "the source journals its fact: {printed}"
    );
    for host in ["127.0.0.1:8080", "LocalHost", "[::1]:8080"] {
        assert_eq!(
            run.ask(journal, host).await,
            ("200".to_owned(), printed.clone()),
            "{host}"
        );
    }
    run.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_loopback_request_returns_records() {
    let run = CompletedRun::hosted(format!("{SERVER}{STUDIO}")).await;
    let printed = run.printed(run.source_journal()).await;
    let fact = printed
        .lines()
        .find(|line| line.contains("\"kind\":\"source_fact\""))
        .unwrap();
    let record: serde_json::Value = serde_json::from_str(fact).unwrap();
    let id = record["record"]["envelope"]["provenance"]["event"]["id"]
        .as_str()
        .unwrap();
    let (status, body) = run.search(id).await;
    assert_eq!(status, "200", "{body}");
    assert!(body.lines().any(|line| line == fact), "{body}");
    run.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_without_studio_returns_405() {
    let run = CompletedRun::hosted(SERVER.to_owned()).await;
    let (status, body) = run.search("source_fact").await;
    assert_eq!(status, "405", "{body}");
    assert_eq!(body, "HTTP method not allowed");
    run.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_without_studio_returns_405() {
    let run = CompletedRun::hosted(SERVER.to_owned()).await;
    let (status, body) = run.ask(run.source_journal(), "localhost").await;
    assert_eq!(status, "405", "{body}");
    assert_eq!(body, "HTTP method not allowed");
    run.stop().await;
}
