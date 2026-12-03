// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use async_trait::async_trait;
use obzenflow_core::event::{ChainEvent, ChainPayload};
use obzenflow_core::journal::Journal;
use obzenflow_core::web::{
    EndpointError, HttpEndpoint, HttpMethod, ManagedResponse, Request, Response,
};
use obzenflow_runtime::pipeline::RunJournals;
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) const JOURNAL_TAIL_PATH: &str = "/api/flow/journals/:journal_id/tail";
const TAIL_RECORDS: usize = 8;
const TAIL_WINDOW: usize = 64;
const PAYLOAD_CHARS: usize = 160;

pub(crate) struct JournalTailEndpoint {
    journals: BTreeMap<String, Arc<dyn Journal<ChainEvent>>>,
}

#[derive(Debug, Serialize)]
struct JournalTail {
    journal_id: String,
    records: Vec<TailRecord>,
}

#[derive(Debug, Serialize)]
struct TailRecord {
    event_type: String,
    payload: String,
}

impl JournalTailEndpoint {
    pub(crate) fn new(journals: RunJournals) -> Self {
        Self {
            journals: journals
                .stage_journals
                .into_iter()
                .map(|(role, journal)| (role.id.to_string(), journal))
                .collect(),
        }
    }
}

fn cut(text: String) -> String {
    match text.char_indices().nth(PAYLOAD_CHARS) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text,
    }
}

fn json_body(response: Response, body: &impl Serialize) -> Result<ManagedResponse, EndpointError> {
    response
        .with_header("Cache-Control".into(), "no-store".into())
        .with_json(body)
        .map(Into::into)
        .map_err(|error| {
            EndpointError::with_source("The endpoint cannot write the journal tail as JSON", error)
        })
}

#[async_trait]
impl HttpEndpoint for JournalTailEndpoint {
    fn path(&self) -> &str {
        JOURNAL_TAIL_PATH
    }

    fn methods(&self) -> &[HttpMethod] {
        &[HttpMethod::Get]
    }

    async fn handle(&self, request: Request) -> Result<ManagedResponse, EndpointError> {
        let journal_id = request
            .path_params
            .get("journal_id")
            .cloned()
            .unwrap_or_default();
        let Some(journal) = self.journals.get(&journal_id) else {
            return json_body(
                Response::not_found(),
                &serde_json::json!({ "error": format!("No journal has the ID '{journal_id}'.") }),
            );
        };
        let window = journal.read_last_n(TAIL_WINDOW).await.map_err(|error| {
            EndpointError::with_source("The endpoint cannot read the journal tail", error)
        })?;
        let mut records: Vec<TailRecord> = window
            .iter()
            .filter_map(|record| {
                let payload = match &record.payload {
                    ChainPayload::Fact(value) => serde_json::to_string(value).ok()?,
                    ChainPayload::CompositeData(data) => serde_json::to_string(data).ok()?,
                    ChainPayload::FlowControl(_) | ChainPayload::Execution(_) => return None,
                };
                Some(TailRecord {
                    event_type: record.event_type(),
                    payload: cut(payload),
                })
            })
            .take(TAIL_RECORDS)
            .collect();
        records.reverse();
        json_body(
            Response::ok(),
            &JournalTail {
                journal_id,
                records,
            },
        )
    }
}

#[cfg(test)]
mod tests;
