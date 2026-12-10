// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::admission::join_path;
use super::http::{invalid_body, precheck, process, Precheck};
use super::IngestionState;
use async_trait::async_trait;
use obzenflow_core::ingress::EventSubmission;
use obzenflow_core::web::{EndpointError, HttpEndpoint, HttpMethod, ManagedResponse, Request};
use tokio::time::Instant;

pub struct SingleEventEndpoint {
    state: IngestionState,
    path: String,
}

impl SingleEventEndpoint {
    pub fn new(state: IngestionState) -> Self {
        let path = join_path(&state.config.base_path, "events");
        Self { state, path }
    }
}

#[async_trait]
impl HttpEndpoint for SingleEventEndpoint {
    fn path(&self) -> &str {
        &self.path
    }

    fn methods(&self) -> &[HttpMethod] {
        &[HttpMethod::Post]
    }

    async fn handle(&self, request: Request) -> Result<ManagedResponse, EndpointError> {
        // The acknowledgement deadline counts from arrival, as the host's
        // request timeout does (FLOWIP-084l B1).
        let arrived = Instant::now();
        let attempt_seq = self.state.next_attempt_seq();
        let request_id = match precheck(&self.state, &request, attempt_seq, false).await? {
            Precheck::Proceed(request_id) => request_id,
            Precheck::Answered(response) => return Ok(response),
        };
        let submission: EventSubmission = match serde_json::from_slice(&request.body) {
            Ok(submission) => submission,
            Err(error) => return invalid_body(&error),
        };
        process(
            &self.state,
            arrived,
            attempt_seq,
            request_id,
            vec![submission],
            false,
        )
        .await
    }
}
