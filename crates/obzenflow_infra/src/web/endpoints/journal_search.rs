// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::journal_records::{ServedJournals, MAX_RECORDS};
use super::{refusal, JOURNAL_SEARCH_PATH};
use async_trait::async_trait;
use obzenflow_core::event::journal_record::ChainJournalRecord;
use obzenflow_core::event::status::processing_status::ProcessingStatus;
use obzenflow_core::event::vector_clock::CausalOrderingService;
use obzenflow_core::event::ChainEvent;
use obzenflow_core::journal::{Journal, JournalError};
use obzenflow_core::web::{EndpointError, HttpEndpoint, HttpMethod, ManagedResponse, Request};
use serde_json::{Map, Value};
use std::sync::Arc;

const RANGE_RECORDS: u64 = 1_024;

pub(crate) struct JournalSearchEndpoint {
    served: Arc<ServedJournals>,
}

struct SearchText(String);

impl JournalSearchEndpoint {
    pub(crate) fn new(served: Arc<ServedJournals>) -> Self {
        Self { served }
    }
}

impl SearchText {
    fn parse(body: &[u8]) -> Result<Self, &'static str> {
        let fields: Map<String, Value> = serde_json::from_slice(body).unwrap_or_default();
        match (fields.len(), fields.get("text").and_then(Value::as_str)) {
            (1, Some(text)) if text.trim().is_empty() => Err("A search needs a text."),
            (1, Some(text)) => Ok(Self(text.to_lowercase())),
            _ => Err("A search takes a JSON object with only a text."),
        }
    }

    fn is_in(&self, part: &str) -> bool {
        part.to_lowercase().contains(&self.0)
    }

    fn matches(&self, record: &ChainJournalRecord) -> Result<bool, serde_json::Error> {
        let status = &record.envelope.provenance.event.processing.status;
        Ok(self.is_in(record.event_type_name())
            || self.is_in(&record.id().to_string())
            || matches!(status, ProcessingStatus::Error { message, .. } if self.is_in(message))
            || self.is_in(&serde_json::to_string(&record.payload)?))
    }

    async fn newest_matches(
        &self,
        journal: &dyn Journal<ChainEvent>,
    ) -> Result<Vec<ChainJournalRecord>, JournalError> {
        let mut unread = journal.committed_position().await?;
        let mut matches = Vec::new();
        while unread > 0 && matches.len() < MAX_RECORDS {
            let count = unread.min(RANGE_RECORDS);
            unread -= count;
            let records = journal.read_range(unread, count as usize).await?;
            for record in records.into_iter().rev() {
                let matched =
                    self.matches(&record)
                        .map_err(|error| JournalError::Implementation {
                            message: "The search cannot write a payload as JSON".into(),
                            source: Box::new(error),
                        })?;
                if matched {
                    matches.push(record);
                }
                tokio::task::consume_budget().await;
            }
        }
        matches.truncate(MAX_RECORDS);
        Ok(matches)
    }
}

#[async_trait]
impl HttpEndpoint for JournalSearchEndpoint {
    fn path(&self) -> &str {
        JOURNAL_SEARCH_PATH
    }

    fn methods(&self) -> &[HttpMethod] {
        &[HttpMethod::Post]
    }

    async fn handle(&self, request: Request) -> Result<ManagedResponse, EndpointError> {
        let text = match SearchText::parse(&request.body) {
            Ok(text) => text,
            Err(message) => return Ok(refusal(400, message).into()),
        };
        let mut found = Vec::new();
        for stage in self.served.stage_journals() {
            let matches = text
                .newest_matches(stage.journal.as_ref())
                .await
                .map_err(|error| {
                    EndpointError::with_source("The endpoint cannot search a journal", error)
                })?;
            if let Some(oldest) = matches.last() {
                let clock = &oldest.envelope.provenance.journal.vector_clock;
                let place = (CausalOrderingService::causal_rank(clock), *oldest.id());
                found.push((place, &stage.role, matches));
            }
        }
        found.sort_by_key(|(place, ..)| *place);
        self.served.answer(
            found.into_iter().flat_map(|(_, role, matches)| {
                matches.into_iter().map(move |record| (role, record))
            }),
        )
    }
}

#[cfg(test)]
mod tests;
