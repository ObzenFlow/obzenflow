// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! HTTP endpoint implementations

pub mod config;
pub mod event_ingestion;
pub mod flow_control;
#[cfg(any(test, feature = "studio-registration"))]
pub(crate) mod journal_records;
#[cfg(any(test, feature = "studio-registration"))]
pub(crate) mod journal_search;
#[cfg(feature = "prometheus")]
pub mod metrics;
#[cfg(feature = "warp-server")]
pub(crate) mod run_discovery;
#[cfg(any(test, feature = "warp-server"))]
pub(crate) mod studio;
pub mod topology;

pub use config::{ConfigHttpEndpoint, ConfigReadModel, ConfigRoute};
pub use flow_control::FlowControlEndpoint;
#[cfg(feature = "prometheus")]
pub use metrics::PrometheusMetricsEndpoint;
pub use topology::TopologyHttpEndpoint;

#[cfg(any(test, feature = "warp-server"))]
pub(crate) const JOURNAL_RECORDS_PATH: &str = "/api/flow/journals/:journal_id/records";

#[cfg(any(test, feature = "warp-server"))]
pub(crate) const JOURNAL_SEARCH_PATH: &str = "/api/flow/journals/search";

#[cfg(any(test, feature = "warp-server"))]
pub(crate) fn refusal(status: u16, message: &str) -> obzenflow_core::web::Response {
    let body = serde_json::json!({ "error": message }).to_string();
    obzenflow_core::web::Response::new(status)
        .with_header("Cache-Control".into(), "no-store".into())
        .with_header("Content-Type".into(), "application/json".into())
        .with_body(body.into_bytes())
}
