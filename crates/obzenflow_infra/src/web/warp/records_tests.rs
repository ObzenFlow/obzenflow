// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::web::endpoints::journal_records::tests::Served;
use crate::web::endpoints::journal_records::JournalRecordsEndpoint;
use crate::web::endpoints::journal_search::JournalSearchEndpoint;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const REFUSAL: &str = "The server gives records only at a loopback host, such as localhost.";
const DAMAGED_FROM_END: usize = 40;

async fn ask(served: Served, target: &str, host_lines: &str) -> String {
    let path = format!("{target}/api/flow/journals/{}/records", served.id);
    let request = format!("GET {path} HTTP/1.1\r\n{host_lines}Connection: close\r\n\r\n");
    send(served, &request).await
}

async fn search(served: Served, host: &str) -> String {
    let body = r#"{"text":"reader.fact"}"#;
    let request = format!(
        "POST {JOURNAL_SEARCH_PATH} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    send(served, &request).await
}

async fn send(served: Served, request: &str) -> String {
    let mut server = WarpWebHost::new();
    server
        .register_endpoint(Box::new(JournalRecordsEndpoint::new(
            served.journals.clone(),
        )))
        .unwrap();
    server
        .register_endpoint(Box::new(JournalSearchEndpoint::new(
            served.journals.clone(),
        )))
        .unwrap();
    let host = server
        .bind(
            HostConfig::localhost(0),
            tokio::sync::watch::channel(false).0,
        )
        .await
        .unwrap();
    let mut socket = TcpStream::connect(host.address()).await.unwrap();
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).await.unwrap();
    host.close().await.unwrap();
    answer
}

fn assert_refused(answer: &str, named: &str) {
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 403"), "{answer}");
    assert!(head.contains("cache-control: no-store"), "{answer}");
    let expected = serde_json::json!({ "error": format!("{REFUSAL} This request {named}.") });
    assert_eq!(body, expected.to_string());
}

fn damage_last_record(served: &Served) {
    let path = served.dir.path().join("data.log");
    let mut bytes = std::fs::read(&path).unwrap();
    let damaged = bytes.len() - DAMAGED_FROM_END;
    bytes[damaged] ^= 1;
    std::fs::write(&path, bytes).unwrap();
}

fn assert_failed(answer: &str) {
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 500"), "{answer}");
    assert_eq!(body, "Internal Server Error");
}

#[tokio::test]
async fn records_foreign_host_refused() {
    for (target, host) in [
        ("", "attacker.example"),
        ("", "localhost.attacker.example"),
        ("", "10.20.0.15"),
        ("http://attacker.example", "attacker.example"),
    ] {
        let host_lines = format!("Host: {host}\r\n");
        let answer = ask(Served::with_records(1).await, target, &host_lines).await;
        assert_refused(&answer, &format!("names the host '{host}'"));
    }
}

#[tokio::test]
async fn records_missing_host_refused() {
    for (target, host_lines) in [
        ("", ""),
        ("", "Host: \r\n"),
        ("", "Host: a b\r\n"),
        ("", "Host: localhost\r\nHost: attacker.example\r\n"),
        ("http://localhost", "Host: attacker.example\r\n"),
    ] {
        let answer = ask(Served::with_records(1).await, target, host_lines).await;
        assert_refused(&answer, "names no valid host");
    }
}

#[tokio::test]
async fn records_damaged_range_returns_500() {
    let served = Served::with_records(3).await;
    damage_last_record(&served);
    assert_failed(&ask(served, "", "Host: localhost\r\n").await);
}

#[tokio::test]
async fn search_damaged_record_returns_500() {
    let served = Served::with_records(3).await;
    damage_last_record(&served);
    assert_failed(&search(served, "localhost").await);
}

#[tokio::test]
async fn search_foreign_host_refused() {
    let answer = search(Served::with_records(1).await, "attacker.example").await;
    assert_refused(&answer, "names the host 'attacker.example'");
}
