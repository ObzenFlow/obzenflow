// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::{refusal, JOURNAL_RECORDS_PATH};
use crate::journal::read::run_record;
use async_trait::async_trait;
use obzenflow_core::event::journal_record::ChainJournalRecord;
use obzenflow_core::event::ChainEvent;
use obzenflow_core::journal::read::{JournalPosition, RunIdentity, RunJournal};
use obzenflow_core::journal::{Journal, JournalError};
use obzenflow_core::web::{
    EndpointError, HttpEndpoint, HttpMethod, ManagedResponse, Request, Response,
};
use obzenflow_core::{JournalId, WriterId};
use obzenflow_runtime::pipeline::RunJournals;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

pub(super) const MAX_RECORDS: usize = 64;

pub(super) struct StageJournal {
    pub(super) role: RunJournal,
    pub(super) journal: Arc<dyn Journal<ChainEvent>>,
}

pub(crate) struct ServedJournals {
    run: RunIdentity,
    journals: BTreeMap<JournalId, StageJournal>,
}

pub(crate) struct JournalRecordsEndpoint {
    served: Arc<ServedJournals>,
}

struct RecordsQuery {
    position: Option<u64>,
    count: usize,
}

impl ServedJournals {
    pub(crate) fn new(journals: RunJournals, pipeline_writer_id: WriterId) -> Self {
        Self {
            run: RunIdentity {
                flow_id: journals.flow_id,
                pipeline_writer_id,
            },
            journals: journals
                .stage_journals
                .into_iter()
                .map(|(role, journal)| (role.id, StageJournal { role, journal }))
                .collect(),
        }
    }

    pub(super) fn stage_journals(&self) -> impl Iterator<Item = &StageJournal> {
        self.journals.values()
    }

    pub(super) fn answer<'a>(
        &self,
        records: impl IntoIterator<Item = (&'a RunJournal, ChainJournalRecord)>,
    ) -> Result<ManagedResponse, EndpointError> {
        let mut body = Vec::new();
        for (role, record) in records {
            let position = JournalPosition(record.local_sequence() - 1);
            let record = run_record(&self.run, role.clone(), position, record.into());
            serde_json::to_writer(&mut body, &record).map_err(|error| {
                EndpointError::with_source("The endpoint cannot write a record as JSON", error)
            })?;
            body.push(b'\n');
        }
        Ok(Response::ok()
            .with_header("Cache-Control".into(), "no-store".into())
            .with_header("Content-Type".into(), "text/plain; charset=utf-8".into())
            .with_body(body)
            .into())
    }
}

impl JournalRecordsEndpoint {
    pub(crate) fn new(served: Arc<ServedJournals>) -> Self {
        Self { served }
    }
}

impl RecordsQuery {
    fn parse(params: &HashMap<String, String>) -> Result<Self, String> {
        if params
            .keys()
            .any(|name| !matches!(name.as_str(), "position" | "count"))
        {
            return Err("A read takes only position and count.".into());
        }
        let count = match params.get("count") {
            None => MAX_RECORDS,
            Some(text) => text
                .parse()
                .ok()
                .filter(|count| (1..=MAX_RECORDS).contains(count))
                .ok_or_else(|| {
                    format!(
                        "A count is a whole number from 1 to {MAX_RECORDS}. This read gives '{}'.",
                        text.escape_debug()
                    )
                })?,
        };
        let position = match params.get("position") {
            None => None,
            Some(text) => Some(text.parse().map_err(|_| {
                format!(
                    "The server cannot read the position '{}'. A position is a whole number from 0.",
                    text.escape_debug()
                )
            })?),
        };
        Ok(Self { position, count })
    }

    async fn read(
        &self,
        journal: &dyn Journal<ChainEvent>,
    ) -> Result<Vec<ChainJournalRecord>, JournalError> {
        let position = match self.position {
            Some(position) => position,
            None => journal
                .committed_position()
                .await?
                .saturating_sub(self.count as u64),
        };
        journal.read_range(position, self.count).await
    }
}

#[async_trait]
impl HttpEndpoint for JournalRecordsEndpoint {
    fn path(&self) -> &str {
        JOURNAL_RECORDS_PATH
    }

    fn methods(&self) -> &[HttpMethod] {
        &[HttpMethod::Get]
    }

    async fn handle(&self, request: Request) -> Result<ManagedResponse, EndpointError> {
        let query = match RecordsQuery::parse(&request.query_params) {
            Ok(query) => query,
            Err(message) => return Ok(refusal(400, &message).into()),
        };
        let id = request
            .path_params
            .get("journal_id")
            .map_or("", String::as_str);
        let stage = id
            .parse::<JournalId>()
            .ok()
            .and_then(|id| self.served.journals.get(&id));
        let Some(stage) = stage else {
            let message = format!("No stage journal has the ID '{}'.", id.escape_debug());
            return Ok(refusal(404, &message).into());
        };
        let records = query.read(stage.journal.as_ref()).await.map_err(|error| {
            EndpointError::with_source("The endpoint cannot read the records", error)
        })?;
        self.served
            .answer(records.into_iter().map(|record| (&stage.role, record)))
    }
}

#[cfg(test)]
pub(crate) mod tests;
