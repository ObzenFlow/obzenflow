// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Deterministic Prometheus projection of application and infrastructure observations.

use crate::monitoring::read_model::MetricsReadView;
use obzenflow_core::event::observability::{StageActivity, StageActivityKind};
use obzenflow_core::event::payloads::execution_payload::{CircuitState, RateLimiterMode};
use obzenflow_core::event::provenance::RetryCallOutcome;
use obzenflow_core::event::status::processing_status::ErrorKind;
use obzenflow_core::journal::read::{RunJournal, RunJournalKind};
use obzenflow_core::metrics::{
    AppMetricsSnapshot, BoundaryDirection, CompositeContract, ContractMetricEdgeKey, ControlUnit,
    ControlUnitOwner, DurationBuckets, HistogramSnapshot, InfraMetricsSnapshot,
    JournalMetricsSnapshot, JournalWriteHealth, StageMetadata, UnitActivity, WorkStatus,
};
use obzenflow_core::{FlowId, StageId, StageKey};
use std::collections::HashMap;
use std::error::Error;
use std::fmt::Write;

fn edge_liveness_state_gauge_value(state: &obzenflow_core::event::EdgeLivenessState) -> f64 {
    match state {
        obzenflow_core::event::EdgeLivenessState::Healthy => 1.0,
        obzenflow_core::event::EdgeLivenessState::Idle => 0.5,
        obzenflow_core::event::EdgeLivenessState::Suspect => 0.25,
        obzenflow_core::event::EdgeLivenessState::Stalled => 0.0,
    }
}

fn stage_liveness_state_gauge_value(state: obzenflow_core::event::StageLivenessState) -> f64 {
    match state {
        obzenflow_core::event::StageLivenessState::Healthy => 1.0,
        obzenflow_core::event::StageLivenessState::Suspect => 0.25,
        obzenflow_core::event::StageLivenessState::Stalled => 0.0,
    }
}

fn stage_activity_gauge_value(activity: &StageActivity) -> u8 {
    activity.kind().code()
}

/// Deterministic Prometheus exposition over an owned read view.
#[derive(Default)]
pub struct PrometheusProjection;

impl PrometheusProjection {
    pub fn new() -> Self {
        Self
    }

    /// Render all metrics in Prometheus exposition format
    pub fn render(&self, view: &MetricsReadView) -> Result<String, Box<dyn Error + Send + Sync>> {
        let mut output = String::with_capacity(4096);

        // Header
        writeln!(&mut output, "# ObzenFlow Metrics")?;
        writeln!(
            &mut output,
            "# HELP obzenflow_build_info ObzenFlow build information"
        )?;
        writeln!(&mut output, "# TYPE obzenflow_build_info gauge")?;
        writeln!(
            &mut output,
            "obzenflow_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        )?;
        writeln!(&mut output)?;

        if let Some(snapshot) = &view.app {
            self.render_app_metrics(&mut output, snapshot)?;
        }
        if let Some(snapshot) = &view.infra {
            let stage_metadata = view.app.as_deref().map(|app| &app.stage_metadata);
            self.render_infra_metrics(&mut output, snapshot, stage_metadata)?;
            if let Some(app) = view.app.as_deref() {
                render_unit_activity(&mut output, snapshot, app)?;
            }
        }

        Ok(output)
    }
}

impl PrometheusProjection {
    /// Render application metrics from snapshot
    fn render_app_metrics(
        &self,
        output: &mut String,
        snapshot: &AppMetricsSnapshot,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        tracing::debug!(
            "render_app_metrics: event_counts={}, error_counts={}, processing_times={}",
            snapshot.event_counts.len(),
            snapshot.error_counts.len(),
            snapshot.processing_times.len()
        );

        // These retained rates are sampled once by Runtime. Rendering never
        // differentiates counters, captures measurements or advances time.
        if !snapshot.throughput.stages.is_empty()
            || snapshot.throughput.flow_input.is_some()
            || snapshot.throughput.flow_output.is_some()
        {
            writeln!(output, "# HELP obzenflow_throughput_events_per_second Latest observed processing throughput")?;
            writeln!(
                output,
                "# TYPE obzenflow_throughput_events_per_second gauge"
            )?;
            for (stage, measurement) in &snapshot.throughput.stages {
                if let Some(metadata) = snapshot.stage_metadata.get(stage) {
                    writeln!(
                        output,
                        "obzenflow_throughput_events_per_second{{{},scope=\"stage\"}} {}",
                        format_stage_labels(stage, metadata),
                        measurement.events_per_second
                    )?;
                }
            }
            let flow_name = snapshot
                .stage_metadata
                .values()
                .next()
                .map(|metadata| metadata.flow_name.as_str())
                .unwrap_or("unknown");
            for (scope, measurement) in [
                ("flow_input", snapshot.throughput.flow_input.as_ref()),
                ("flow_output", snapshot.throughput.flow_output.as_ref()),
            ] {
                if let Some(measurement) = measurement {
                    writeln!(output, "obzenflow_throughput_events_per_second{{flow=\"{}\",flow_id=\"{}\",scope=\"{}\"}} {}", escape_label(flow_name), measurement.capture.capture_scope.flow_id, scope, measurement.events_per_second)?;
                }
            }
            writeln!(output)?;
        }
        if let Some((interval, metadata, flow_id)) =
            snapshot.observation_export_interval.and_then(|interval| {
                snapshot.stage_metadata.values().find_map(|metadata| {
                    metadata
                        .flow_id
                        .map(|flow_id| (interval, metadata, flow_id))
                })
            })
        {
            writeln!(output, "# HELP obzenflow_observation_export_interval_seconds Configured observation export interval")?;
            writeln!(
                output,
                "# TYPE obzenflow_observation_export_interval_seconds gauge"
            )?;
            writeln!(
                output,
                "obzenflow_observation_export_interval_seconds{{flow=\"{}\",flow_id=\"{}\"}} {}",
                escape_label(&metadata.flow_name),
                flow_id,
                interval.as_secs_f64()
            )?;
            writeln!(output)?;
        }

        // Event counts
        if !snapshot.event_counts.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_events_total Total number of events processed"
            )?;
            writeln!(output, "# TYPE obzenflow_events_total counter")?;

            for (stage_id, count) in &snapshot.event_counts {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_events_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Accumulated event counts (stateful/join stages)
        if !snapshot.events_accumulated_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_events_accumulated_total Total number of events accumulated into internal state"
            )?;
            writeln!(output, "# TYPE obzenflow_events_accumulated_total counter")?;

            for (stage_id, count) in &snapshot.events_accumulated_total {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_events_accumulated_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Emitted event counts (data/delivery outputs)
        if !snapshot.events_emitted_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_events_emitted_total Total number of output events emitted by stage"
            )?;
            writeln!(output, "# TYPE obzenflow_events_emitted_total counter")?;

            for (stage_id, count) in &snapshot.events_emitted_total {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_events_emitted_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        for (direction, family, label, help) in [
            (
                BoundaryDirection::Inbound,
                "obzenflow_composite_input_events_total",
                "input",
                "Logical Data facts entering a composite through a named input",
            ),
            (
                BoundaryDirection::Outbound,
                "obzenflow_composite_output_events_total",
                "output",
                "Logical Data facts leaving a composite through a named output",
            ),
        ] {
            let mut traffic = snapshot
                .composite_boundary_traffic
                .iter()
                .filter(|traffic| traffic.direction == direction)
                .peekable();
            if traffic.peek().is_none() {
                continue;
            }
            writeln!(output, "# HELP {family} {help}")?;
            writeln!(output, "# TYPE {family} counter")?;
            for traffic in traffic {
                writeln!(
                    output,
                    "{family}{{composite=\"{}\",{label}=\"{}\"}} {}",
                    escape_label(traffic.composite.as_ref()),
                    escape_label(&traffic.name),
                    traffic.events_total
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.composite_member_health.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_composite_member_errors_total Errors observed across a composite's member stages"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_composite_member_errors_total counter"
            )?;
            for health in &snapshot.composite_member_health {
                writeln!(
                    output,
                    "obzenflow_composite_member_errors_total{{composite=\"{}\"}} {}",
                    escape_label(health.composite.as_ref()),
                    health.member_errors_total
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.composite_boundary_durations.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_composite_boundary_duration_seconds Exact paired duration from an admitted composite input fact to a committed output fact"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_composite_boundary_duration_seconds histogram"
            )?;
            for histogram in &snapshot.composite_boundary_durations {
                let composite = escape_label(histogram.composite.as_ref());
                let input = escape_label(&histogram.input);
                let boundary_output = escape_label(&histogram.output);
                for bucket in &histogram.buckets {
                    writeln!(
                        output,
                        "obzenflow_composite_boundary_duration_seconds_bucket{{composite=\"{composite}\",input=\"{input}\",output=\"{boundary_output}\",le=\"{}\"}} {}",
                        bucket.upper_bound_seconds,
                        bucket.cumulative_count
                    )?;
                }
                writeln!(
                    output,
                    "obzenflow_composite_boundary_duration_seconds_bucket{{composite=\"{composite}\",input=\"{input}\",output=\"{boundary_output}\",le=\"+Inf\"}} {}",
                    histogram.count
                )?;
                writeln!(
                    output,
                    "obzenflow_composite_boundary_duration_seconds_count{{composite=\"{composite}\",input=\"{input}\",output=\"{boundary_output}\"}} {}",
                    histogram.count
                )?;
                writeln!(
                    output,
                    "obzenflow_composite_boundary_duration_seconds_sum{{composite=\"{composite}\",input=\"{input}\",output=\"{boundary_output}\"}} {}",
                    histogram.sum_seconds
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.composite_boundary_duration_invalid.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_composite_boundary_duration_invalid_total Rejected composite boundary duration evidence"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_composite_boundary_duration_invalid_total counter"
            )?;
            for invalid in &snapshot.composite_boundary_duration_invalid {
                if !matches!(
                    invalid.reason.as_str(),
                    "unknown_input" | "exit_precedes_entry"
                ) {
                    continue;
                }
                writeln!(
                    output,
                    "obzenflow_composite_boundary_duration_invalid_total{{composite=\"{}\",input=\"{}\",output=\"{}\",reason=\"{}\"}} {}",
                    escape_label(invalid.composite.as_ref()),
                    escape_label(&invalid.input),
                    escape_label(&invalid.output),
                    escape_label(&invalid.reason),
                    invalid.total
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.composite_contracts.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_composite_contract_results_total Contract results at a composite's boundary edges, per contract and status"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_composite_contract_results_total counter"
            )?;
            for cc in &snapshot.composite_contracts {
                let selected_event_type = cc
                    .selected_event_type
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default();
                let feed_role = cc.feed_role.map(|role| role.as_str()).unwrap_or("");
                let (input, boundary_output) = contract_boundary_labels(cc);
                for (contract, status, count) in &cc.results {
                    writeln!(
                        output,
                        "obzenflow_composite_contract_results_total{{composite=\"{}\",input=\"{}\",output=\"{}\",peer=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\",contract=\"{}\",status=\"{}\"}} {}",
                        escape_label(cc.composite.as_ref()),
                        escape_label(input),
                        escape_label(boundary_output),
                        escape_label(&cc.peer.to_string()),
                        escape_label(&selected_event_type),
                        escape_label(feed_role),
                        escape_label(contract.as_str()),
                        escape_label(status.as_str()),
                        count
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_composite_contract_violations_total Contract violations at a composite's boundary edges, per contract and cause"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_composite_contract_violations_total counter"
            )?;
            for cc in &snapshot.composite_contracts {
                let selected_event_type = cc
                    .selected_event_type
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default();
                let feed_role = cc.feed_role.map(|role| role.as_str()).unwrap_or("");
                let (input, boundary_output) = contract_boundary_labels(cc);
                for (contract, cause, count) in &cc.violations {
                    writeln!(
                        output,
                        "obzenflow_composite_contract_violations_total{{composite=\"{}\",input=\"{}\",output=\"{}\",peer=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\",contract=\"{}\",cause=\"{}\"}} {}",
                        escape_label(cc.composite.as_ref()),
                        escape_label(input),
                        escape_label(boundary_output),
                        escape_label(&cc.peer.to_string()),
                        escape_label(&selected_event_type),
                        escape_label(feed_role),
                        escape_label(contract.as_str()),
                        escape_label(cause.as_str()),
                        count
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_composite_contract_reader_seq Reader sequence at a composite's boundary edges"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_composite_contract_reader_seq gauge"
            )?;
            for cc in &snapshot.composite_contracts {
                if let Some(seq) = cc.reader_seq {
                    let selected_event_type = cc
                        .selected_event_type
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default();
                    let feed_role = cc.feed_role.map(|role| role.as_str()).unwrap_or("");
                    let (input, boundary_output) = contract_boundary_labels(cc);
                    writeln!(
                        output,
                        "obzenflow_composite_contract_reader_seq{{composite=\"{}\",input=\"{}\",output=\"{}\",peer=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\"}} {}",
                        escape_label(cc.composite.as_ref()),
                        escape_label(input),
                        escape_label(boundary_output),
                        escape_label(&cc.peer.to_string()),
                        escape_label(&selected_event_type),
                        escape_label(feed_role),
                        seq
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_composite_contract_advertised_writer_seq Advertised writer sequence at a composite's boundary edges"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_composite_contract_advertised_writer_seq gauge"
            )?;
            for cc in &snapshot.composite_contracts {
                if let Some(seq) = cc.advertised_writer_seq {
                    let selected_event_type = cc
                        .selected_event_type
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default();
                    let feed_role = cc.feed_role.map(|role| role.as_str()).unwrap_or("");
                    let (input, boundary_output) = contract_boundary_labels(cc);
                    writeln!(
                        output,
                        "obzenflow_composite_contract_advertised_writer_seq{{composite=\"{}\",input=\"{}\",output=\"{}\",peer=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\"}} {}",
                        escape_label(cc.composite.as_ref()),
                        escape_label(input),
                        escape_label(boundary_output),
                        escape_label(&cc.peer.to_string()),
                        escape_label(&selected_event_type),
                        escape_label(feed_role),
                        seq
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Live join gauge: how many reference events have been processed since the last stream event.
        if !snapshot.join_reference_since_last_stream.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_join_reference_since_last_stream Join live reference backlog gauge"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_join_reference_since_last_stream gauge"
            )?;

            for (stage_id, value) in &snapshot.join_reference_since_last_stream {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_join_reference_since_last_stream{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        value
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Error counts by ErrorKind (if available).
        if !snapshot.error_counts_by_kind.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_errors_total Total number of errors by stage and kind"
            )?;
            writeln!(output, "# TYPE obzenflow_errors_total counter")?;

            for (stage_id, by_kind) in &snapshot.error_counts_by_kind {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    for (kind, count) in by_kind {
                        let kind_label = match kind {
                            ErrorKind::Timeout => "timeout",
                            ErrorKind::Remote => "remote",
                            ErrorKind::RateLimited => "rate_limited",
                            ErrorKind::PermanentFailure => "permanent_failure",
                            ErrorKind::Deserialization => "deserialization",
                            ErrorKind::Validation => "validation",
                            ErrorKind::Domain => "domain",
                            ErrorKind::Unknown => "unknown",
                        };
                        writeln!(
                            output,
                            "obzenflow_errors_total{{{},error_kind=\"{}\"}} {}",
                            format_stage_labels(stage_id, metadata),
                            kind_label,
                            count
                        )?;
                    }
                }
            }
            writeln!(output)?;
        } else if !snapshot.error_counts.is_empty() {
            // Backward-compatible fallback when per-kind counts are not present.
            writeln!(
                output,
                "# HELP obzenflow_errors_total Total number of errors by stage"
            )?;
            writeln!(output, "# TYPE obzenflow_errors_total counter")?;

            for (stage_id, count) in &snapshot.error_counts {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_errors_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        if !snapshot.processing_times.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_processing_time_seconds Time of each unit of work of the stage, with each wait in that time"
            )?;
            writeln!(output, "# TYPE obzenflow_processing_time_seconds histogram")?;
            self.render_status_histograms(
                output,
                snapshot,
                "obzenflow_processing_time_seconds",
                &snapshot.processing_times,
            )?;
            writeln!(output)?;
        }

        // In-flight events
        if !snapshot.in_flight.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_in_flight_events Number of events currently being processed"
            )?;
            writeln!(output, "# TYPE obzenflow_in_flight_events gauge")?;

            for (stage_id, value) in &snapshot.in_flight {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_in_flight_events{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        value
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Memory usage
        if !snapshot.memory_bytes.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_memory_bytes Memory usage in bytes"
            )?;
            writeln!(output, "# TYPE obzenflow_memory_bytes gauge")?;

            for (stage_id, value) in &snapshot.memory_bytes {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_memory_bytes{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        value
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Anomalies
        if !snapshot.anomalies_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_anomalies_total Total number of anomalies detected"
            )?;
            writeln!(output, "# TYPE obzenflow_anomalies_total counter")?;

            for (stage_id, count) in &snapshot.anomalies_total {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_anomalies_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Amendments
        if !snapshot.amendments_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_amendments_total Total number of amendments (lifecycle changes)"
            )?;
            writeln!(output, "# TYPE obzenflow_amendments_total counter")?;

            for (stage_id, count) in &snapshot.amendments_total {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_amendments_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Failures
        if !snapshot.failures_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_failures_total Total number of critical failures"
            )?;
            writeln!(output, "# TYPE obzenflow_failures_total counter")?;

            for (stage_id, count) in &snapshot.failures_total {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_failures_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Event loops total
        if !snapshot.event_loops_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_event_loops_total Total number of event loop iterations"
            )?;
            writeln!(output, "# TYPE obzenflow_event_loops_total counter")?;

            for (stage_id, count) in &snapshot.event_loops_total {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_event_loops_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Event loops with work
        if !snapshot.event_loops_with_work_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_event_loops_with_work_total Event loop iterations that had work"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_event_loops_with_work_total counter"
            )?;

            for (stage_id, count) in &snapshot.event_loops_with_work_total {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_event_loops_with_work_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        if !snapshot.flow_latency_seconds.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_flow_latency_seconds End-to-end flow latency in seconds"
            )?;
            writeln!(output, "# TYPE obzenflow_flow_latency_seconds histogram")?;
            self.render_status_histograms(
                output,
                snapshot,
                "obzenflow_flow_latency_seconds",
                &snapshot.flow_latency_seconds,
            )?;
            writeln!(output)?;
        }

        // Dropped events
        if !snapshot.dropped_events.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_dropped_events Number of dropped events per flow"
            )?;
            writeln!(output, "# TYPE obzenflow_dropped_events gauge")?;

            for (stage_id, value) in &snapshot.dropped_events {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_dropped_events{{flow=\"{}\",stage_id=\"{}\"}} {}",
                        escape_label(&metadata.flow_name),
                        escape_label(&stage_id.to_string()),
                        value
                    )?;
                }
            }
            writeln!(output)?;
        }

        render_control_metrics(output, snapshot)?;

        render_call_metrics(output, snapshot)?;

        render_retry_metrics(output, snapshot)?;

        // Backpressure metrics (FLOWIP-086k)
        let has_backpressure_metrics = !snapshot.backpressure_window.is_empty()
            || !snapshot.backpressure_in_flight.is_empty()
            || !snapshot.backpressure_credits.is_empty()
            || !snapshot.backpressure_hold_renewals_total.is_empty()
            || !snapshot.backpressure_blocked.is_empty()
            || !snapshot.backpressure_min_reader_seq.is_empty()
            || !snapshot.backpressure_writer_seq.is_empty()
            || !snapshot.backpressure_wait_seconds_total.is_empty()
            || snapshot.backpressure_bypass_enabled;

        // Flow-level bypass flag (debug-only)
        if has_backpressure_metrics {
            let flow_name = snapshot
                .stage_metadata
                .values()
                .next()
                .map(|m| m.flow_name.as_str())
                .unwrap_or("unknown");
            let flow_id = snapshot.stage_metadata.values().find_map(|m| m.flow_id);
            let enabled = if snapshot.backpressure_bypass_enabled {
                1
            } else {
                0
            };

            writeln!(
                output,
                "# HELP obzenflow_backpressure_bypass_enabled Whether OBZENFLOW_BACKPRESSURE_DISABLED is active (debug-only)"
            )?;
            writeln!(output, "# TYPE obzenflow_backpressure_bypass_enabled gauge")?;
            if let Some(flow_id) = flow_id {
                writeln!(
                    output,
                    "obzenflow_backpressure_bypass_enabled{{flow=\"{}\",flow_id=\"{}\"}} {}",
                    escape_label(flow_name),
                    escape_label(&flow_id.to_string()),
                    enabled
                )?;
            } else {
                writeln!(
                    output,
                    "obzenflow_backpressure_bypass_enabled{{flow=\"{}\"}} {}",
                    escape_label(flow_name),
                    enabled
                )?;
            }
            writeln!(output)?;
        }

        // Edge-scoped window
        if !snapshot.backpressure_window.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_backpressure_window Backpressure window size per edge (upstream->downstream)"
            )?;
            writeln!(output, "# TYPE obzenflow_backpressure_window gauge")?;

            for ((upstream, downstream), window) in &snapshot.backpressure_window {
                let upstream_id = upstream.to_string();
                let downstream_id = downstream.to_string();

                let upstream_meta = snapshot.stage_metadata.get(upstream);
                let downstream_meta = snapshot.stage_metadata.get(downstream);

                let flow_name = upstream_meta
                    .map(|m| m.flow_name.as_str())
                    .or_else(|| downstream_meta.map(|m| m.flow_name.as_str()))
                    .unwrap_or("unknown");
                let flow_id = upstream_meta
                    .and_then(|m| m.flow_id)
                    .or_else(|| downstream_meta.and_then(|m| m.flow_id));

                let upstream_name = upstream_meta.map(|m| m.name.as_str()).unwrap_or("unknown");
                let downstream_name = downstream_meta
                    .map(|m| m.name.as_str())
                    .unwrap_or("unknown");

                if let Some(flow_id) = flow_id {
                    writeln!(
                        output,
                        "obzenflow_backpressure_window{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\"}} {}",
                        escape_label(flow_name),
                        escape_label(&flow_id.to_string()),
                        escape_label(&upstream_id),
                        escape_label(&downstream_id),
                        escape_label(upstream_name),
                        escape_label(downstream_name),
                        window
                    )?;
                } else {
                    writeln!(
                        output,
                        "obzenflow_backpressure_window{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\"}} {}",
                        escape_label(flow_name),
                        escape_label(&upstream_id),
                        escape_label(&downstream_id),
                        escape_label(upstream_name),
                        escape_label(downstream_name),
                        window
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Edge-scoped in-flight
        if !snapshot.backpressure_in_flight.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_backpressure_in_flight In-flight events per edge (upstream effective writer - downstream reader)"
            )?;
            writeln!(output, "# TYPE obzenflow_backpressure_in_flight gauge")?;

            for ((upstream, downstream), in_flight) in &snapshot.backpressure_in_flight {
                let upstream_id = upstream.to_string();
                let downstream_id = downstream.to_string();

                let upstream_meta = snapshot.stage_metadata.get(upstream);
                let downstream_meta = snapshot.stage_metadata.get(downstream);

                let flow_name = upstream_meta
                    .map(|m| m.flow_name.as_str())
                    .or_else(|| downstream_meta.map(|m| m.flow_name.as_str()))
                    .unwrap_or("unknown");
                let flow_id = upstream_meta
                    .and_then(|m| m.flow_id)
                    .or_else(|| downstream_meta.and_then(|m| m.flow_id));

                let upstream_name = upstream_meta.map(|m| m.name.as_str()).unwrap_or("unknown");
                let downstream_name = downstream_meta
                    .map(|m| m.name.as_str())
                    .unwrap_or("unknown");

                if let Some(flow_id) = flow_id {
                    writeln!(
                        output,
                        "obzenflow_backpressure_in_flight{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\"}} {}",
                        escape_label(flow_name),
                        escape_label(&flow_id.to_string()),
                        escape_label(&upstream_id),
                        escape_label(&downstream_id),
                        escape_label(upstream_name),
                        escape_label(downstream_name),
                        in_flight
                    )?;
                } else {
                    writeln!(
                        output,
                        "obzenflow_backpressure_in_flight{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\"}} {}",
                        escape_label(flow_name),
                        escape_label(&upstream_id),
                        escape_label(&downstream_id),
                        escape_label(upstream_name),
                        escape_label(downstream_name),
                        in_flight
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Edge-scoped credits
        if !snapshot.backpressure_credits.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_backpressure_credits Remaining credits per edge (window - in_flight)"
            )?;
            writeln!(output, "# TYPE obzenflow_backpressure_credits gauge")?;

            for ((upstream, downstream), credits) in &snapshot.backpressure_credits {
                let upstream_id = upstream.to_string();
                let downstream_id = downstream.to_string();

                let upstream_meta = snapshot.stage_metadata.get(upstream);
                let downstream_meta = snapshot.stage_metadata.get(downstream);

                let flow_name = upstream_meta
                    .map(|m| m.flow_name.as_str())
                    .or_else(|| downstream_meta.map(|m| m.flow_name.as_str()))
                    .unwrap_or("unknown");
                let flow_id = upstream_meta
                    .and_then(|m| m.flow_id)
                    .or_else(|| downstream_meta.and_then(|m| m.flow_id));

                let upstream_name = upstream_meta.map(|m| m.name.as_str()).unwrap_or("unknown");
                let downstream_name = downstream_meta
                    .map(|m| m.name.as_str())
                    .unwrap_or("unknown");

                if let Some(flow_id) = flow_id {
                    writeln!(
                        output,
                        "obzenflow_backpressure_credits{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\"}} {}",
                        escape_label(flow_name),
                        escape_label(&flow_id.to_string()),
                        escape_label(&upstream_id),
                        escape_label(&downstream_id),
                        escape_label(upstream_name),
                        escape_label(downstream_name),
                        credits
                    )?;
                } else {
                    writeln!(
                        output,
                        "obzenflow_backpressure_credits{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\"}} {}",
                        escape_label(flow_name),
                        escape_label(&upstream_id),
                        escape_label(&downstream_id),
                        escape_label(upstream_name),
                        escape_label(downstream_name),
                        credits
                    )?;
                }
            }
            writeln!(output)?;
        }

        if !snapshot.backpressure_hold_renewals_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_backpressure_hold_renewals_total Renewals the edge's reader published while holding the edge by rule"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_backpressure_hold_renewals_total counter"
            )?;

            for ((upstream, downstream), renewals) in &snapshot.backpressure_hold_renewals_total {
                let upstream_id = upstream.to_string();
                let downstream_id = downstream.to_string();

                let upstream_meta = snapshot.stage_metadata.get(upstream);
                let downstream_meta = snapshot.stage_metadata.get(downstream);

                let flow_name = upstream_meta
                    .map(|m| m.flow_name.as_str())
                    .or_else(|| downstream_meta.map(|m| m.flow_name.as_str()))
                    .unwrap_or("unknown");
                let flow_id = upstream_meta
                    .and_then(|m| m.flow_id)
                    .or_else(|| downstream_meta.and_then(|m| m.flow_id));

                let upstream_name = upstream_meta.map(|m| m.name.as_str()).unwrap_or("unknown");
                let downstream_name = downstream_meta
                    .map(|m| m.name.as_str())
                    .unwrap_or("unknown");

                if let Some(flow_id) = flow_id {
                    writeln!(
                        output,
                        "obzenflow_backpressure_hold_renewals_total{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\"}} {}",
                        escape_label(flow_name),
                        escape_label(&flow_id.to_string()),
                        escape_label(&upstream_id),
                        escape_label(&downstream_id),
                        escape_label(upstream_name),
                        escape_label(downstream_name),
                        renewals
                    )?;
                } else {
                    writeln!(
                        output,
                        "obzenflow_backpressure_hold_renewals_total{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\"}} {}",
                        escape_label(flow_name),
                        escape_label(&upstream_id),
                        escape_label(&downstream_id),
                        escape_label(upstream_name),
                        escape_label(downstream_name),
                        renewals
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Stage-scoped blocked flag
        if !snapshot.backpressure_blocked.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_backpressure_blocked Whether the stage is blocked on downstream credits (0/1)"
            )?;
            writeln!(output, "# TYPE obzenflow_backpressure_blocked gauge")?;

            for (stage_id, blocked) in &snapshot.backpressure_blocked {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_backpressure_blocked{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        blocked
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Stage-scoped min reader sequence
        if !snapshot.backpressure_min_reader_seq.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_backpressure_min_reader_seq Minimum downstream reader sequence observed by the stage"
            )?;
            writeln!(output, "# TYPE obzenflow_backpressure_min_reader_seq gauge")?;

            for (stage_id, seq) in &snapshot.backpressure_min_reader_seq {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_backpressure_min_reader_seq{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        seq
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Stage-scoped writer sequence
        if !snapshot.backpressure_writer_seq.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_backpressure_writer_seq Writer sequence observed by the stage"
            )?;
            writeln!(output, "# TYPE obzenflow_backpressure_writer_seq gauge")?;

            for (stage_id, seq) in &snapshot.backpressure_writer_seq {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_backpressure_writer_seq{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        seq
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Stage-scoped wait seconds total (monotonic)
        if !snapshot.backpressure_wait_seconds_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_backpressure_wait_seconds_total Total time spent blocked waiting for downstream credits"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_backpressure_wait_seconds_total counter"
            )?;

            for (stage_id, seconds) in &snapshot.backpressure_wait_seconds_total {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_backpressure_wait_seconds_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        seconds
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Flow metrics (if available)
        if let Some(ref flow_metrics) = snapshot.flow_metrics {
            // Get flow name from stage metadata (all stages belong to same flow)
            let flow_name = snapshot
                .stage_metadata
                .values()
                .next()
                .map(|m| m.flow_name.as_str())
                .unwrap_or("unknown");
            // Prefer an explicit flow_id observed in stage metadata; fall back to the legacy
            // heuristic of using an arbitrary stage_id when flow_id is not yet available.
            let flow_id_label = snapshot
                .stage_metadata
                .values()
                .find_map(|m| m.flow_id)
                .map(|id| id.to_string())
                .or_else(|| {
                    snapshot
                        .stage_metadata
                        .keys()
                        .next()
                        .map(|id| id.to_string())
                })
                .unwrap_or_else(|| "unknown".to_string());

            // Event counts
            writeln!(
                output,
                "# HELP obzenflow_flow_events_in_total Events entering from sources"
            )?;
            writeln!(output, "# TYPE obzenflow_flow_events_in_total counter")?;
            writeln!(
                output,
                "obzenflow_flow_events_in_total{{flow=\"{}\",flow_id=\"{}\"}} {}",
                flow_name,
                escape_label(&flow_id_label),
                flow_metrics.events_in
            )?;
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_flow_events_out_total Events exiting through sinks"
            )?;
            writeln!(output, "# TYPE obzenflow_flow_events_out_total counter")?;
            writeln!(
                output,
                "obzenflow_flow_events_out_total{{flow=\"{}\",flow_id=\"{}\"}} {}",
                flow_name,
                escape_label(&flow_id_label),
                flow_metrics.events_out
            )?;
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_flow_errors_total Total errors across all stages"
            )?;
            writeln!(output, "# TYPE obzenflow_flow_errors_total counter")?;
            writeln!(
                output,
                "obzenflow_flow_errors_total{{flow=\"{}\",flow_id=\"{}\"}} {}",
                flow_name,
                escape_label(&flow_id_label),
                flow_metrics.errors_total
            )?;
            writeln!(output)?;

            for (name, value) in [
                (
                    "obzenflow_flow_event_loops_total",
                    flow_metrics.event_loops_total,
                ),
                (
                    "obzenflow_flow_event_loops_with_work_total",
                    flow_metrics.event_loops_with_work_total,
                ),
            ] {
                if let Some(value) = value {
                    writeln!(output, "# TYPE {name} counter")?;
                    writeln!(
                        output,
                        "{name}{{flow=\"{}\",flow_id=\"{}\"}} {value}",
                        flow_name,
                        escape_label(&flow_id_label)
                    )?;
                }
            }
        }

        // Contract metrics (FLOWIP-059a)
        if !snapshot.contract_metrics.results_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_contract_results_total Contract verification results per edge"
            )?;
            writeln!(output, "# TYPE obzenflow_contract_results_total counter")?;

            for (key, count) in &snapshot.contract_metrics.results_total {
                let labels = ContractMetricLabels::from_edge(&key.edge, &snapshot.stage_metadata);
                let status = key.status.as_str();

                if let Some(flow_id) = labels.flow_id {
                    writeln!(
                        output,
                        "obzenflow_contract_results_total{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\",status=\"{}\"}} {}",
                        escape_label(labels.flow_name),
                        escape_label(&flow_id.to_string()),
                        escape_label(&labels.upstream_id),
                        escape_label(&labels.downstream_id),
                        escape_label(labels.upstream_name),
                        escape_label(labels.downstream_name),
                        escape_label(labels.contract),
                        escape_label(&labels.selected_event_type),
                        escape_label(labels.feed_role),
                        escape_label(status),
                        count
                    )?;
                } else {
                    writeln!(
                        output,
                        "obzenflow_contract_results_total{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\",status=\"{}\"}} {}",
                        escape_label(labels.flow_name),
                        escape_label(&labels.upstream_id),
                        escape_label(&labels.downstream_id),
                        escape_label(labels.upstream_name),
                        escape_label(labels.downstream_name),
                        escape_label(labels.contract),
                        escape_label(&labels.selected_event_type),
                        escape_label(labels.feed_role),
                        escape_label(status),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        if !snapshot.contract_metrics.violations_total.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_contract_violations_total Contract violations per edge"
            )?;
            writeln!(output, "# TYPE obzenflow_contract_violations_total counter")?;

            for (key, count) in &snapshot.contract_metrics.violations_total {
                let labels = ContractMetricLabels::from_edge(&key.edge, &snapshot.stage_metadata);
                let cause = key.cause.as_str();

                if let Some(flow_id) = labels.flow_id {
                    writeln!(
                        output,
                        "obzenflow_contract_violations_total{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\",cause=\"{}\"}} {}",
                        escape_label(labels.flow_name),
                        escape_label(&flow_id.to_string()),
                        escape_label(&labels.upstream_id),
                        escape_label(&labels.downstream_id),
                        escape_label(labels.upstream_name),
                        escape_label(labels.downstream_name),
                        escape_label(labels.contract),
                        escape_label(&labels.selected_event_type),
                        escape_label(labels.feed_role),
                        escape_label(cause),
                        count
                    )?;
                } else {
                    writeln!(
                        output,
                        "obzenflow_contract_violations_total{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"{}\",downstream=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\",cause=\"{}\"}} {}",
                        escape_label(labels.flow_name),
                        escape_label(&labels.upstream_id),
                        escape_label(&labels.downstream_id),
                        escape_label(labels.upstream_name),
                        escape_label(labels.downstream_name),
                        escape_label(labels.contract),
                        escape_label(&labels.selected_event_type),
                        escape_label(labels.feed_role),
                        escape_label(cause),
                        count
                    )?;
                }
            }
            writeln!(output)?;
        }

        if !snapshot.contract_metrics.reader_seq.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_contract_reader_seq Latest reader sequence per contract edge"
            )?;
            writeln!(output, "# TYPE obzenflow_contract_reader_seq gauge")?;

            for (key, seq) in &snapshot.contract_metrics.reader_seq {
                let labels = ContractMetricLabels::from_edge(key, &snapshot.stage_metadata);

                if let Some(flow_id) = labels.flow_id {
                    writeln!(
                        output,
                        "obzenflow_contract_reader_seq{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\"}} {}",
                        escape_label(labels.flow_name),
                        escape_label(&flow_id.to_string()),
                        escape_label(&labels.upstream_id),
                        escape_label(&labels.downstream_id),
                        escape_label(labels.contract),
                        escape_label(&labels.selected_event_type),
                        escape_label(labels.feed_role),
                        seq
                    )?;
                } else {
                    writeln!(
                        output,
                        "obzenflow_contract_reader_seq{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\"}} {}",
                        escape_label(labels.flow_name),
                        escape_label(&labels.upstream_id),
                        escape_label(&labels.downstream_id),
                        escape_label(labels.contract),
                        escape_label(&labels.selected_event_type),
                        escape_label(labels.feed_role),
                        seq
                    )?;
                }
            }
            writeln!(output)?;
        }

        if !snapshot.contract_metrics.advertised_writer_seq.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_contract_advertised_writer_seq Latest advertised writer sequence per contract edge"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_contract_advertised_writer_seq gauge"
            )?;

            for (key, seq) in &snapshot.contract_metrics.advertised_writer_seq {
                let labels = ContractMetricLabels::from_edge(key, &snapshot.stage_metadata);

                if let Some(flow_id) = labels.flow_id {
                    writeln!(
                        output,
                        "obzenflow_contract_advertised_writer_seq{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\"}} {}",
                        escape_label(labels.flow_name),
                        escape_label(&flow_id.to_string()),
                        escape_label(&labels.upstream_id),
                        escape_label(&labels.downstream_id),
                        escape_label(labels.contract),
                        escape_label(&labels.selected_event_type),
                        escape_label(labels.feed_role),
                        seq
                    )?;
                } else {
                    writeln!(
                        output,
                        "obzenflow_contract_advertised_writer_seq{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\"}} {}",
                        escape_label(labels.flow_name),
                        escape_label(&labels.upstream_id),
                        escape_label(&labels.downstream_id),
                        escape_label(labels.contract),
                        escape_label(&labels.selected_event_type),
                        escape_label(labels.feed_role),
                        seq
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Lag in events per contract edge (best-effort; only when advertised is present).
        if !snapshot.contract_metrics.reader_seq.is_empty()
            && !snapshot.contract_metrics.advertised_writer_seq.is_empty()
        {
            writeln!(
                output,
                "# HELP obzenflow_contract_lag_events Latest observed lag in events per contract edge"
            )?;
            writeln!(output, "# TYPE obzenflow_contract_lag_events gauge")?;

            for (key, reader_seq) in &snapshot.contract_metrics.reader_seq {
                if let Some(advertised) = snapshot.contract_metrics.advertised_writer_seq.get(key) {
                    let lag = advertised.saturating_sub(*reader_seq);
                    let labels = ContractMetricLabels::from_edge(key, &snapshot.stage_metadata);

                    if let Some(flow_id) = labels.flow_id {
                        writeln!(
                            output,
                            "obzenflow_contract_lag_events{{flow=\"{}\",flow_id=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\"}} {}",
                            escape_label(labels.flow_name),
                            escape_label(&flow_id.to_string()),
                            escape_label(&labels.upstream_id),
                            escape_label(&labels.downstream_id),
                            escape_label(labels.contract),
                            escape_label(&labels.selected_event_type),
                            escape_label(labels.feed_role),
                            lag
                        )?;
                    } else {
                        writeln!(
                            output,
                            "obzenflow_contract_lag_events{{flow=\"{}\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",contract=\"{}\",selected_event_type=\"{}\",feed_role=\"{}\"}} {}",
                            escape_label(labels.flow_name),
                            escape_label(&labels.upstream_id),
                            escape_label(&labels.downstream_id),
                            escape_label(labels.contract),
                            escape_label(&labels.selected_event_type),
                            escape_label(labels.feed_role),
                            lag
                        )?;
                    }
                }
            }
            writeln!(output)?;
        }

        // Stage lifecycle state metrics (FLOWIP-059b - essential events only)
        // Shows ALL states each stage has been in
        if !snapshot.stage_lifecycle_states.is_empty() {
            writeln!(output, "# HELP obzenflow_stage_lifecycle_state Stage lifecycle state (1 = stage has been in this state)")?;
            writeln!(output, "# TYPE obzenflow_stage_lifecycle_state gauge")?;

            for ((stage_id, state), &seen) in &snapshot.stage_lifecycle_states {
                if seen {
                    if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                        writeln!(
                            output,
                            "obzenflow_stage_lifecycle_state{{{},state=\"{}\"}} 1",
                            format_stage_labels(stage_id, metadata),
                            escape_label(state)
                        )?;
                    }
                }
            }
            writeln!(output)?;
        }

        if !snapshot.stage_heartbeat_policy.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_stage_heartbeat_policy The heartbeat policy of the stage (1 = the current policy of the stage)"
            )?;
            writeln!(output, "# TYPE obzenflow_stage_heartbeat_policy gauge")?;
            let mut stages: Vec<_> = snapshot
                .stage_heartbeat_policy
                .iter()
                .filter_map(|(stage_id, policy)| {
                    let metadata = snapshot.stage_metadata.get(stage_id)?;
                    Some((format_stage_labels(stage_id, metadata), policy.label()))
                })
                .collect();
            stages.sort();
            for (labels, policy) in stages {
                writeln!(
                    output,
                    "obzenflow_stage_heartbeat_policy{{{labels},policy=\"{policy}\"}} 1"
                )?;
            }
            writeln!(output)?;
        }

        // Pipeline state metric (FLOWIP-059b)
        if !snapshot.pipeline_state.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_pipeline_state Pipeline lifecycle state"
            )?;
            writeln!(output, "# TYPE obzenflow_pipeline_state gauge")?;
            writeln!(
                output,
                "obzenflow_pipeline_state{{state=\"{}\"}} 1",
                escape_label(&snapshot.pipeline_state)
            )?;
            writeln!(output)?;
        }

        // Stage vector clock watermarks (FLOWIP-059c)
        if !snapshot.stage_vector_clocks.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_stage_vector_clock Highest stage-writer sequence folded from this stage's data journal"
            )?;
            writeln!(output, "# TYPE obzenflow_stage_vector_clock gauge")?;

            for (stage_id, seq) in &snapshot.stage_vector_clocks {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_stage_vector_clock{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        seq
                    )?;
                }
            }
            writeln!(output)?;
        }

        // Hosted web surface metrics (FLOWIP-093a).
        if !snapshot.http_surface_metrics.is_empty() {
            writeln!(
                output,
                "# HELP http_surface_requests_total Total hosted-surface HTTP requests"
            )?;
            writeln!(output, "# TYPE http_surface_requests_total counter")?;
            for metrics in &snapshot.http_surface_metrics {
                writeln!(
                    output,
                    "http_surface_requests_total{{surface_name=\"{}\",method=\"{}\",path=\"{}\",status_class=\"{}\"}} {}",
                    escape_label(&metrics.surface_name),
                    escape_label(metrics.method.as_str()),
                    escape_label(&metrics.path),
                    escape_label(&metrics.status_class),
                    metrics.requests_total
                )?;
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP http_surface_request_duration_seconds_sum Sum of hosted-surface request durations in seconds"
            )?;
            writeln!(
                output,
                "# TYPE http_surface_request_duration_seconds_sum counter"
            )?;
            for metrics in &snapshot.http_surface_metrics {
                let seconds = (metrics.request_duration_ms_total as f64) / 1000.0;
                writeln!(
                    output,
                    "http_surface_request_duration_seconds_sum{{surface_name=\"{}\",method=\"{}\",path=\"{}\",status_class=\"{}\"}} {}",
                    escape_label(&metrics.surface_name),
                    escape_label(metrics.method.as_str()),
                    escape_label(&metrics.path),
                    escape_label(&metrics.status_class),
                    seconds
                )?;
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP http_surface_request_bytes_total Total request bytes for hosted surfaces"
            )?;
            writeln!(output, "# TYPE http_surface_request_bytes_total counter")?;
            for metrics in &snapshot.http_surface_metrics {
                writeln!(
                    output,
                    "http_surface_request_bytes_total{{surface_name=\"{}\",method=\"{}\",path=\"{}\",status_class=\"{}\"}} {}",
                    escape_label(&metrics.surface_name),
                    escape_label(metrics.method.as_str()),
                    escape_label(&metrics.path),
                    escape_label(&metrics.status_class),
                    metrics.request_bytes_total
                )?;
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP http_surface_response_bytes_total Total response bytes for hosted surfaces"
            )?;
            writeln!(output, "# TYPE http_surface_response_bytes_total counter")?;
            for metrics in &snapshot.http_surface_metrics {
                writeln!(
                    output,
                    "http_surface_response_bytes_total{{surface_name=\"{}\",method=\"{}\",path=\"{}\",status_class=\"{}\"}} {}",
                    escape_label(&metrics.surface_name),
                    escape_label(metrics.method.as_str()),
                    escape_label(&metrics.path),
                    escape_label(&metrics.status_class),
                    metrics.response_bytes_total
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.source_remaining.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_source_remaining_records Records that the source did not read yet. The source gives this number after each read."
            )?;
            writeln!(output, "# TYPE obzenflow_source_remaining_records gauge")?;
            for (stage_id, records) in &snapshot.source_remaining {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_source_remaining_records{{{}}} {records}",
                        format_stage_labels(stage_id, metadata)
                    )?;
                }
            }
            writeln!(output)?;
        }

        if !snapshot.http_pull_metrics.is_empty() {
            writeln!(
                output,
                "# HELP http_pull_requests_total Total HTTP requests sent by the stage's HTTP system"
            )?;
            writeln!(output, "# TYPE http_pull_requests_total counter")?;
            for (stage_id, metrics) in &snapshot.http_pull_metrics {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "http_pull_requests_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        metrics.requests_total
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP http_pull_responses_total Total HTTP responses by status class"
            )?;
            writeln!(output, "# TYPE http_pull_responses_total counter")?;
            for (stage_id, metrics) in &snapshot.http_pull_metrics {
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    let stage_labels = format_stage_labels(stage_id, metadata);
                    writeln!(
                        output,
                        "http_pull_responses_total{{{},status_class=\"2xx\"}} {}",
                        stage_labels, metrics.responses_2xx
                    )?;
                    writeln!(
                        output,
                        "http_pull_responses_total{{{},status_class=\"4xx\"}} {}",
                        stage_labels, metrics.responses_4xx
                    )?;
                    writeln!(
                        output,
                        "http_pull_responses_total{{{},status_class=\"5xx\"}} {}",
                        stage_labels, metrics.responses_5xx
                    )?;
                }
            }
            writeln!(output)?;
        }

        // AI chunking metrics (FLOWIP-086z).
        if !snapshot.ai_chunking_metrics.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_ai_chunking_jobs_total Total AI chunk planning jobs by stage"
            )?;
            writeln!(output, "# TYPE obzenflow_ai_chunking_jobs_total counter")?;
            for (stage_id, metrics) in &snapshot.ai_chunking_metrics {
                let Some(jobs_total) = metrics.jobs_total else {
                    continue;
                };
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_ai_chunking_jobs_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        jobs_total
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_ai_chunking_input_items_total Total input items seen by chunk planner"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_ai_chunking_input_items_total counter"
            )?;
            for (stage_id, metrics) in &snapshot.ai_chunking_metrics {
                let Some(input_items_total) = metrics.input_items_total else {
                    continue;
                };
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_ai_chunking_input_items_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        input_items_total
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_ai_chunking_planned_items_total Total planned items emitted into chunks"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_ai_chunking_planned_items_total counter"
            )?;
            for (stage_id, metrics) in &snapshot.ai_chunking_metrics {
                let Some(planned_items_total) = metrics.planned_items_total else {
                    continue;
                };
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_ai_chunking_planned_items_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        planned_items_total
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_ai_chunking_excluded_items_total Total excluded items (degraded success)"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_ai_chunking_excluded_items_total counter"
            )?;
            for (stage_id, metrics) in &snapshot.ai_chunking_metrics {
                let Some(excluded_items_total) = metrics.excluded_items_total else {
                    continue;
                };
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_ai_chunking_excluded_items_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        excluded_items_total
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_ai_chunking_chunks_emitted_total Total chunks emitted by chunk planner"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_ai_chunking_chunks_emitted_total counter"
            )?;
            for (stage_id, metrics) in &snapshot.ai_chunking_metrics {
                let Some(chunks_emitted_total) = metrics.chunks_emitted_total else {
                    continue;
                };
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_ai_chunking_chunks_emitted_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        chunks_emitted_total
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_ai_chunking_rerender_attempts_total Total oversize rerender attempts by stage"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_ai_chunking_rerender_attempts_total counter"
            )?;
            for (stage_id, metrics) in &snapshot.ai_chunking_metrics {
                let Some(rerender_attempts_total) = metrics.rerender_attempts_total else {
                    continue;
                };
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_ai_chunking_rerender_attempts_total{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        rerender_attempts_total
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_ai_chunking_max_depth_reached Maximum decomposition depth reached by stage"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_ai_chunking_max_depth_reached gauge"
            )?;
            for (stage_id, metrics) in &snapshot.ai_chunking_metrics {
                let Some(max_depth_reached) = metrics.max_depth_reached else {
                    continue;
                };
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_ai_chunking_max_depth_reached{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        max_depth_reached
                    )?;
                }
            }
            writeln!(output)?;

            writeln!(
                output,
                "# HELP obzenflow_ai_chunking_budget_overhead_tokens Estimated chat budget overhead tokens (latest job)"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_ai_chunking_budget_overhead_tokens gauge"
            )?;
            for (stage_id, metrics) in &snapshot.ai_chunking_metrics {
                let Some(budget_overhead_tokens) = metrics.budget_overhead_tokens else {
                    continue;
                };
                if let Some(metadata) = snapshot.stage_metadata.get(stage_id) {
                    writeln!(
                        output,
                        "obzenflow_ai_chunking_budget_overhead_tokens{{{}}} {}",
                        format_stage_labels(stage_id, metadata),
                        budget_overhead_tokens
                    )?;
                }
            }
            writeln!(output)?;
        }

        Ok(())
    }

    /// Render infrastructure metrics from snapshot
    fn render_infra_metrics(
        &self,
        output: &mut String,
        snapshot: &InfraMetricsSnapshot,
        stage_metadata: Option<&HashMap<StageId, StageMetadata>>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        self.render_journal_metrics(output, &snapshot.journal_metrics)?;
        self.render_reader_positions(output, &snapshot.journal_metrics)?;
        if let (Some(flow_id), Some(elapsed)) = (
            snapshot.journal_metrics.flow_id,
            snapshot.flow_elapsed_seconds,
        ) {
            writeln!(
                output,
                "# HELP obzenflow_flow_elapsed_seconds Time since the run started, from the clock of the pipeline"
            )?;
            writeln!(output, "# TYPE obzenflow_flow_elapsed_seconds gauge")?;
            writeln!(
                output,
                "obzenflow_flow_elapsed_seconds{{flow_id=\"{}\"}} {elapsed:.3}",
                escape_label(&flow_id.to_string())
            )?;
            writeln!(output)?;
        }

        // Stage infrastructure metrics
        if !snapshot.stage_metrics.is_empty() {
            writeln!(output, "# HELP obzenflow_stage_in_flight Current number of events being processed per stage")?;
            writeln!(output, "# TYPE obzenflow_stage_in_flight gauge")?;

            for (stage_id, metrics) in &snapshot.stage_metrics {
                writeln!(
                    output,
                    "obzenflow_stage_in_flight{{stage=\"{}\"}} {}",
                    escape_label(&stage_id.to_string()),
                    metrics.in_flight
                )?;
            }
            writeln!(output)?;
        }

        // Continuous liveness metrics (FLOWIP-063e)
        if !snapshot
            .liveness_metrics
            .stage_handler_blocked_seconds
            .is_empty()
        {
            writeln!(
                output,
                "# HELP obzenflow_stage_handler_blocked_seconds Wall-clock time the handler has been blocked (seconds)"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_stage_handler_blocked_seconds gauge"
            )?;
            for (stage_id, seconds) in &snapshot.liveness_metrics.stage_handler_blocked_seconds {
                writeln!(
                    output,
                    "obzenflow_stage_handler_blocked_seconds{{stage=\"{}\"}} {}",
                    escape_label(&stage_id.to_string()),
                    seconds
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.liveness_metrics.stage_activity.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_stage_activity_state The code of the activity state of the stage (0=polling,1=processing,2=draining,3=completed,4=waiting_on_quiet_input,5=waiting_to_retry,6=waiting_for_limiter,7=backpressured,8=calling)"
            )?;
            writeln!(output, "# TYPE obzenflow_stage_activity_state gauge")?;
            for (stage_id, activity) in &snapshot.liveness_metrics.stage_activity {
                let state = stage_activity_gauge_value(activity);
                writeln!(
                    output,
                    "obzenflow_stage_activity_state{{stage=\"{}\"}} {}",
                    escape_label(&stage_id.to_string()),
                    state
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.liveness_metrics.stage_activity_seconds.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_stage_activity_seconds_total Seconds that the stage spent in each state since it started"
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_stage_activity_seconds_total counter"
            )?;
            let mut stages: Vec<_> = snapshot
                .liveness_metrics
                .stage_activity_seconds
                .iter()
                .collect();
            stages.sort_by_key(|(stage_id, _)| stage_id.to_string());
            for (stage_id, seconds) in stages {
                let stage = escape_label(&stage_id.to_string());
                for (kind, value) in seconds.iter() {
                    if kind == StageActivityKind::Completed {
                        continue;
                    }
                    writeln!(
                        output,
                        "obzenflow_stage_activity_seconds_total{{stage=\"{stage}\",state=\"{}\"}} {value}",
                        kind.label()
                    )?;
                }
            }
            writeln!(output)?;
        }

        let edge_labels = |(upstream, downstream): &(StageId, StageId)| {
            let stages = [upstream, downstream]
                .map(|id| stage_metadata.and_then(|metadata| metadata.get(id)));
            let [upstream_name, downstream_name] =
                stages.map(|stage| escape_label(stage.map_or("unknown", |s| s.name.as_str())));
            let mut known = stages.into_iter().flatten();
            let flow_id = known
                .clone()
                .find_map(|stage| stage.flow_id)
                .map(|id| format!("flow_id=\"{}\",", escape_label(&id.to_string())))
                .unwrap_or_default();
            let flow = escape_label(known.next().map_or("unknown", |s| s.flow_name.as_str()));
            format!(
                "flow=\"{flow}\",{flow_id}upstream_stage_id=\"{upstream}\",downstream_stage_id=\"{downstream}\",upstream=\"{upstream_name}\",downstream=\"{downstream_name}\""
            )
        };

        if !snapshot.liveness_metrics.edge_liveness_state.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_edge_liveness_state Edge liveness state per edge (upstream->downstream)"
            )?;
            writeln!(output, "# TYPE obzenflow_edge_liveness_state gauge")?;

            for (edge, state) in &snapshot.liveness_metrics.edge_liveness_state {
                writeln!(
                    output,
                    "obzenflow_edge_liveness_state{{{}}} {}",
                    edge_labels(edge),
                    edge_liveness_state_gauge_value(state)
                )?;
            }
            writeln!(output)?;
        }

        let edges = &snapshot.liveness_metrics.edge_liveness_state;
        let inputs = |reader: &StageId| edges.keys().filter(|(_, other)| other == reader).count();
        let mut fan_ins: Vec<_> = edges
            .keys()
            .filter(|(_, reader)| inputs(reader) > 1)
            .collect();
        if !fan_ins.is_empty() {
            fan_ins.sort_by_key(|(upstream, reader)| (reader.to_string(), upstream.to_string()));
            writeln!(
                output,
                "# HELP obzenflow_fan_in_waiting 1 when the last heartbeat of the downstream stage found a record of another input that waits for a record of the upstream stage, and 0 otherwise. When the record waits for more than one input, only the first of them reads 1"
            )?;
            writeln!(output, "# TYPE obzenflow_fan_in_waiting gauge")?;
            for edge in fan_ins {
                let (upstream, reader) = edge;
                let waits = matches!(
                    snapshot.liveness_metrics.stage_activity.get(reader),
                    Some(StageActivity::WaitingOnQuietInput { upstream: Some(quiet) }) if quiet == upstream
                );
                writeln!(
                    output,
                    "obzenflow_fan_in_waiting{{{}}} {}",
                    edge_labels(edge),
                    u8::from(waits)
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.liveness_metrics.edge_idle_seconds.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_edge_idle_seconds Time since last observed progress on an edge (seconds)"
            )?;
            writeln!(output, "# TYPE obzenflow_edge_idle_seconds gauge")?;
            for ((upstream, downstream), seconds) in &snapshot.liveness_metrics.edge_idle_seconds {
                writeln!(
                    output,
                    "obzenflow_edge_idle_seconds{{upstream_stage_id=\"{}\",downstream_stage_id=\"{}\"}} {}",
                    escape_label(&upstream.to_string()),
                    escape_label(&downstream.to_string()),
                    seconds
                )?;
            }
            writeln!(output)?;
        }

        let labelled = |stage_id: &StageId| {
            stage_metadata
                .and_then(|metadata| metadata.get(stage_id))
                .map(|metadata| format_stage_labels(stage_id, metadata))
        };

        if !snapshot.liveness_metrics.stage_liveness_state.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_stage_liveness_state The liveness verdict of the heartbeat of the stage (1=healthy,0.25=suspect,0=stalled)"
            )?;
            writeln!(output, "# TYPE obzenflow_stage_liveness_state gauge")?;
            let mut stages: Vec<_> = snapshot
                .liveness_metrics
                .stage_liveness_state
                .iter()
                .filter_map(|(stage_id, state)| Some((labelled(stage_id)?, *state)))
                .collect();
            stages.sort_by(|(left, _), (right, _)| left.cmp(right));
            for (labels, state) in stages {
                writeln!(
                    output,
                    "obzenflow_stage_liveness_state{{{labels}}} {}",
                    stage_liveness_state_gauge_value(state)
                )?;
            }
            writeln!(output)?;
        }

        if !snapshot.liveness_metrics.stage_heartbeats.is_empty() {
            writeln!(
                output,
                "# HELP obzenflow_stage_heartbeats_total The number of ticks of the liveness heartbeat of the stage"
            )?;
            writeln!(output, "# TYPE obzenflow_stage_heartbeats_total counter")?;
            let mut stages: Vec<_> = snapshot
                .liveness_metrics
                .stage_heartbeats
                .iter()
                .filter_map(|(stage_id, count)| Some((labelled(stage_id)?, *count)))
                .collect();
            stages.sort_by(|(left, _), (right, _)| left.cmp(right));
            for (labels, count) in stages {
                writeln!(
                    output,
                    "obzenflow_stage_heartbeats_total{{{labels}}} {count}"
                )?;
            }
            writeln!(output)?;
        }

        Ok(())
    }

    fn render_journal_metrics(
        &self,
        output: &mut String,
        snapshot: &JournalMetricsSnapshot,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let Some(flow_id) = snapshot.flow_id else {
            return Ok(());
        };
        let mut journals: Vec<(&RunJournal, &JournalWriteHealth)> = snapshot
            .run_journals
            .iter()
            .filter_map(|journal| Some((journal, snapshot.journals.get(&journal.id)?)))
            .collect();
        if journals.is_empty() {
            return Ok(());
        }
        journals.sort_by_key(|(journal, _)| journal.id);
        let flow_id = escape_label(&flow_id.to_string());
        let labels = |journal: &RunJournal| {
            format!(
                "flow_id=\"{flow_id}\",journal_id=\"{}\"",
                escape_label(&journal.id.to_string())
            )
        };

        writeln!(
            output,
            "# HELP obzenflow_journal_info The identity and the role of a journal. The value is always 1."
        )?;
        writeln!(output, "# TYPE obzenflow_journal_info gauge")?;
        for (journal, _) in &journals {
            let mut info = format!(
                "{},kind=\"{}\"",
                labels(journal),
                journal_kind_label(journal.kind)
            );
            if let Some(stage) = &journal.stage {
                write!(
                    info,
                    ",stage_id=\"{}\"",
                    escape_label(&stage.id.to_string())
                )?;
            }
            if let Some(sync) = &snapshot.sync {
                write!(info, ",sync=\"{}\"", escape_label(sync))?;
            }
            writeln!(output, "obzenflow_journal_info{{{info}}} 1")?;
        }
        writeln!(output)?;

        writeln!(
            output,
            "# HELP obzenflow_journal_committed_records The number of committed records in a journal. This number includes the records that recovery found."
        )?;
        writeln!(output, "# TYPE obzenflow_journal_committed_records gauge")?;
        for (journal, health) in &journals {
            writeln!(
                output,
                "obzenflow_journal_committed_records{{{}}} {}",
                labels(journal),
                health.committed_records
            )?;
        }
        writeln!(output)?;

        if journals
            .iter()
            .any(|(_, health)| health.committed_frame_bytes.is_some())
        {
            writeln!(
                output,
                "# HELP obzenflow_journal_committed_frame_bytes The length in bytes of the committed frames of a disk journal."
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_journal_committed_frame_bytes gauge"
            )?;
            for (journal, health) in &journals {
                if let Some(bytes) = health.committed_frame_bytes {
                    writeln!(
                        output,
                        "obzenflow_journal_committed_frame_bytes{{{}}} {bytes}",
                        labels(journal)
                    )?;
                }
            }
            writeln!(output)?;
        }

        writeln!(
            output,
            "# HELP obzenflow_journal_appends_total The number of settled appends after the writer opened, for each outcome."
        )?;
        writeln!(output, "# TYPE obzenflow_journal_appends_total counter")?;
        for (journal, health) in &journals {
            for (outcome, total) in [
                ("committed", health.committed_appends),
                ("failed", health.failed_appends),
                ("indeterminate", health.indeterminate_appends),
            ] {
                writeln!(
                    output,
                    "obzenflow_journal_appends_total{{{},outcome=\"{outcome}\"}} {total}",
                    labels(journal)
                )?;
            }
        }
        writeln!(output)?;

        writeln!(
            output,
            "# HELP obzenflow_journal_appended_records_total The number of records that committed appends added after the writer opened."
        )?;
        writeln!(
            output,
            "# TYPE obzenflow_journal_appended_records_total counter"
        )?;
        for (journal, health) in &journals {
            writeln!(
                output,
                "obzenflow_journal_appended_records_total{{{}}} {}",
                labels(journal),
                health.appended_records
            )?;
        }
        writeln!(output)?;

        if journals
            .iter()
            .any(|(_, health)| health.appended_frame_bytes.is_some())
        {
            writeln!(
                output,
                "# HELP obzenflow_journal_appended_frame_bytes_total The number of frame bytes that committed appends added to a disk journal after the writer opened."
            )?;
            writeln!(
                output,
                "# TYPE obzenflow_journal_appended_frame_bytes_total counter"
            )?;
            for (journal, health) in &journals {
                if let Some(bytes) = health.appended_frame_bytes {
                    writeln!(
                        output,
                        "obzenflow_journal_appended_frame_bytes_total{{{}}} {bytes}",
                        labels(journal)
                    )?;
                }
            }
            writeln!(output)?;
        }

        writeln!(
            output,
            "# HELP obzenflow_journal_append_duration_seconds The time in seconds from the start of a settled append to its storage result."
        )?;
        writeln!(
            output,
            "# TYPE obzenflow_journal_append_duration_seconds histogram"
        )?;
        for (journal, health) in &journals {
            let labels = labels(journal);
            let mut cumulative = 0u64;
            for (bound, count) in JournalWriteHealth::DURATION_BOUNDS
                .iter()
                .zip(health.append_duration_buckets)
            {
                cumulative = cumulative.saturating_add(count);
                writeln!(
                    output,
                    "obzenflow_journal_append_duration_seconds_bucket{{{labels},le=\"{}\"}} {cumulative}",
                    bound.as_secs_f64()
                )?;
            }
            let settled = health
                .committed_appends
                .saturating_add(health.failed_appends)
                .saturating_add(health.indeterminate_appends);
            writeln!(
                output,
                "obzenflow_journal_append_duration_seconds_bucket{{{labels},le=\"+Inf\"}} {settled}"
            )?;
            writeln!(
                output,
                "obzenflow_journal_append_duration_seconds_sum{{{labels}}} {}",
                health.append_duration_sum.as_secs_f64()
            )?;
            writeln!(
                output,
                "obzenflow_journal_append_duration_seconds_count{{{labels}}} {settled}"
            )?;
        }
        writeln!(output)?;

        Ok(())
    }

    fn render_reader_positions(
        &self,
        output: &mut String,
        snapshot: &JournalMetricsSnapshot,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let Some(flow_id) = snapshot.flow_id else {
            return Ok(());
        };
        if snapshot.reader_positions.is_empty() {
            return Ok(());
        }
        let mut readers: Vec<_> = snapshot.reader_positions.iter().collect();
        readers.sort_by_key(|reader| (reader.journal_id, reader.reader));
        let flow_id = escape_label(&flow_id.to_string());
        writeln!(
            output,
            "# HELP obzenflow_journal_reader_position The number of records of the journal that the reader took. After the reader receives the end of its input, the series shows the committed records of the journal."
        )?;
        writeln!(output, "# TYPE obzenflow_journal_reader_position gauge")?;
        for reader in readers {
            writeln!(
                output,
                "obzenflow_journal_reader_position{{flow_id=\"{flow_id}\",journal_id=\"{}\",reader_stage_id=\"{}\"}} {}",
                escape_label(&reader.journal_id.to_string()),
                escape_label(&reader.reader.to_string()),
                reader.position
            )?;
        }
        writeln!(output)?;
        Ok(())
    }

    fn render_status_histograms(
        &self,
        output: &mut String,
        snapshot: &AppMetricsSnapshot,
        metric_name: &str,
        histograms: &HashMap<(StageId, WorkStatus), HistogramSnapshot>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let mut series: Vec<_> = histograms
            .iter()
            .filter_map(|((stage_id, status), histogram)| {
                snapshot
                    .stage_metadata
                    .get(stage_id)
                    .map(|metadata| (metadata, *stage_id, *status, histogram))
            })
            .collect();
        series.sort_by(|left, right| {
            (&left.0.name, left.1, left.2.label()).cmp(&(&right.0.name, right.1, right.2.label()))
        });
        for (metadata, stage_id, status, histogram) in series {
            let stage_id = stage_id.to_string();
            let flow_id = metadata.flow_id.map(|id| id.to_string());
            let mut labels: Vec<(&str, &str)> = vec![
                ("flow", &metadata.flow_name),
                ("stage", &metadata.name),
                ("stage_id", &stage_id),
                ("status", status.label()),
            ];
            if let Some(flow_id) = flow_id.as_deref() {
                labels.insert(1, ("flow_id", flow_id));
            }
            render_histogram(
                output,
                metric_name,
                &format_labels(&labels),
                histogram.buckets,
                histogram.sum.as_secs_f64(),
                histogram.count,
            )?;
        }
        Ok(())
    }
}

fn render_histogram(
    output: &mut String,
    metric_name: &str,
    labels: &str,
    cumulative: [u64; DurationBuckets::LEN],
    sum_seconds: f64,
    count: u64,
) -> std::fmt::Result {
    for (bound, cumulative) in DurationBuckets::BOUNDS.iter().zip(cumulative) {
        writeln!(
            output,
            "{metric_name}_bucket{{{labels},le=\"{}\"}} {cumulative}",
            bound.as_secs_f64()
        )?;
    }
    writeln!(
        output,
        "{metric_name}_bucket{{{labels},le=\"+Inf\"}} {count}"
    )?;
    writeln!(output, "{metric_name}_sum{{{labels}}} {sum_seconds}")?;
    writeln!(output, "{metric_name}_count{{{labels}}} {count}")
}

fn journal_kind_label(kind: RunJournalKind) -> &'static str {
    match kind {
        RunJournalKind::System => "system",
        RunJournalKind::MetricsCoordination => "metrics_coordination",
        RunJournalKind::MetricsExport => "metrics_export",
        RunJournalKind::Data => "data",
        RunJournalKind::Error => "error",
    }
}

/// Escape a label value for Prometheus
struct ContractMetricLabels<'a> {
    flow_name: &'a str,
    flow_id: Option<FlowId>,
    upstream_id: String,
    downstream_id: String,
    upstream_name: &'a str,
    downstream_name: &'a str,
    contract: &'a str,
    selected_event_type: String,
    feed_role: &'a str,
}

impl<'a> ContractMetricLabels<'a> {
    fn from_edge(
        edge: &'a ContractMetricEdgeKey,
        stage_metadata: &'a std::collections::HashMap<StageId, StageMetadata>,
    ) -> Self {
        let upstream_meta = stage_metadata.get(&edge.upstream);
        let downstream_meta = stage_metadata.get(&edge.downstream);

        Self {
            flow_name: upstream_meta
                .map(|m| m.flow_name.as_str())
                .or_else(|| downstream_meta.map(|m| m.flow_name.as_str()))
                .unwrap_or("unknown"),
            flow_id: upstream_meta
                .and_then(|m| m.flow_id)
                .or_else(|| downstream_meta.and_then(|m| m.flow_id)),
            upstream_id: edge.upstream.to_string(),
            downstream_id: edge.downstream.to_string(),
            upstream_name: upstream_meta.map(|m| m.name.as_str()).unwrap_or("unknown"),
            downstream_name: downstream_meta
                .map(|m| m.name.as_str())
                .unwrap_or("unknown"),
            contract: edge.contract.as_str(),
            selected_event_type: edge
                .selected_event_type
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            feed_role: edge
                .feed_role
                .as_ref()
                .map(|role| role.as_str())
                .unwrap_or(""),
        }
    }
}

fn circuit_state_gauge(state: CircuitState) -> f64 {
    match state {
        CircuitState::Closed => 0.0,
        CircuitState::HalfOpen => 0.5,
        CircuitState::Open => 1.0,
    }
}

fn circuit_state_label(state: CircuitState) -> &'static str {
    match state {
        CircuitState::Closed => "closed",
        CircuitState::HalfOpen => "half_open",
        CircuitState::Open => "open",
    }
}

fn rate_limiter_mode_gauge(mode: RateLimiterMode) -> f64 {
    match mode {
        RateLimiterMode::Normal => 0.0,
        RateLimiterMode::Limiting => 1.0,
    }
}

struct UnitFamily<'a> {
    name: &'a str,
    help: &'a str,
    kind: &'a str,
}

fn render_unit_family<V>(
    output: &mut String,
    snapshot: &AppMetricsSnapshot,
    family: UnitFamily<'_>,
    values: &std::collections::HashMap<ControlUnit, V>,
    value: impl Fn(&V) -> f64,
) -> std::fmt::Result {
    let series: Vec<(String, f64)> = values
        .iter()
        .filter_map(|(unit, measured)| {
            format_unit_labels(unit, snapshot).map(|labels| (labels, value(measured)))
        })
        .collect();
    write_unit_series(output, family, series)
}

fn write_unit_series(
    output: &mut String,
    family: UnitFamily<'_>,
    mut series: Vec<(String, f64)>,
) -> std::fmt::Result {
    if series.is_empty() {
        return Ok(());
    }
    series.sort_by(|left, right| left.0.cmp(&right.0));
    let UnitFamily { name, help, kind } = family;
    writeln!(output, "# HELP {name} {help}")?;
    writeln!(output, "# TYPE {name} {kind}")?;
    for (labels, value) in series {
        writeln!(output, "{name}{{{labels}}} {value}")?;
    }
    writeln!(output)
}

const UNIT_ACTIVITY_FAMILIES: [(UnitActivity, UnitFamily<'static>); 4] = [
    (
        UnitActivity::ProbeInProgress,
        UnitFamily {
            name: "obzenflow_circuit_breaker_probe_in_progress",
            help: "1 when the last heartbeat of a stage that calls the unit found a probe of the breaker in progress, and 0 otherwise",
            kind: "gauge",
        },
    ),
    (
        UnitActivity::WaitingForBreaker,
        UnitFamily {
            name: "obzenflow_circuit_breaker_waiting",
            help: "1 when the last heartbeat of a stage that calls the unit found a call that waits for the open breaker, and 0 otherwise",
            kind: "gauge",
        },
    ),
    (
        UnitActivity::WaitingForLimiter,
        UnitFamily {
            name: "obzenflow_rate_limiter_waiting",
            help: "1 when the last heartbeat of a stage that calls the unit found a call that waits for a permit of the limiter, and 0 otherwise",
            kind: "gauge",
        },
    ),
    (
        UnitActivity::WaitingToRetry,
        UnitFamily {
            name: "obzenflow_retry_waiting",
            help: "1 when the last heartbeat of a stage that calls the unit found a call that waits for its next attempt after a failure, and 0 otherwise",
            kind: "gauge",
        },
    ),
];

fn render_unit_activity(
    output: &mut String,
    infra: &InfraMetricsSnapshot,
    snapshot: &AppMetricsSnapshot,
) -> std::fmt::Result {
    for (activity, family) in UNIT_ACTIVITY_FAMILIES {
        let series = infra
            .liveness_metrics
            .unit_activity
            .iter()
            .filter(|((_, measured), _)| *measured == activity)
            .flat_map(|((unit, _), stages)| unit_activity_series(unit, activity, stages, snapshot))
            .collect();
        write_unit_series(output, family, series)?;
    }
    Ok(())
}

fn unit_activity_series(
    unit: &ControlUnit,
    activity: UnitActivity,
    stages: &HashMap<StageId, bool>,
    snapshot: &AppMetricsSnapshot,
) -> Vec<(String, f64)> {
    match activity {
        UnitActivity::WaitingToRetry => stages
            .iter()
            .filter_map(|(stage, open)| {
                format_retry_labels(unit, stage, snapshot)
                    .map(|labels| (labels, f64::from(u8::from(*open))))
            })
            .collect(),
        UnitActivity::WaitingForLimiter
        | UnitActivity::WaitingForBreaker
        | UnitActivity::ProbeInProgress => format_unit_labels(unit, snapshot)
            .map(|labels| {
                (
                    labels,
                    f64::from(u8::from(stages.values().any(|open| *open))),
                )
            })
            .into_iter()
            .collect(),
    }
}

fn render_control_metrics(output: &mut String, snapshot: &AppMetricsSnapshot) -> std::fmt::Result {
    render_unit_family(
        output,
        snapshot,
        UnitFamily {
            name: "obzenflow_circuit_breaker_state",
            help: "State that the last transition fact of the unit records (0=closed, 0.5=half_open, 1=open)",
            kind: "gauge",
        },
        &snapshot.circuit_breaker_state,
        |state| circuit_state_gauge(*state),
    )?;
    render_unit_family(
        output,
        snapshot,
        UnitFamily {
            name: "obzenflow_circuit_breaker_rejection_rate",
            help: "Circuit breaker rejection rate (0.0-1.0)",
            kind: "gauge",
        },
        &snapshot.circuit_breaker_rejection_rate,
        |rate| *rate,
    )?;
    render_unit_family(
        output,
        snapshot,
        UnitFamily {
            name: "obzenflow_circuit_breaker_consecutive_failures",
            help: "Consecutive failures in circuit breaker",
            kind: "gauge",
        },
        &snapshot.circuit_breaker_consecutive_failures,
        |count| *count as f64,
    )?;
    for (name, help, values) in [
        (
            "obzenflow_circuit_breaker_requests_total",
            "Total requests processed by the circuit breaker",
            &snapshot.circuit_breaker_requests_total,
        ),
        (
            "obzenflow_circuit_breaker_rejections_total",
            "Total requests rejected by the circuit breaker",
            &snapshot.circuit_breaker_rejections_total,
        ),
        (
            "obzenflow_circuit_breaker_opened_total",
            "Total times circuit breaker has opened",
            &snapshot.circuit_breaker_opened_total,
        ),
        (
            "obzenflow_circuit_breaker_successes_total",
            "Physical calls of the unit that the breaker classified as a success",
            &snapshot.circuit_breaker_successes_total,
        ),
        (
            "obzenflow_circuit_breaker_failures_total",
            "Physical calls of the unit that the breaker counted as a failure, except rate-limited calls",
            &snapshot.circuit_breaker_failures_total,
        ),
        (
            "obzenflow_circuit_breaker_slow_total",
            "Physical calls at or above the configured slow threshold",
            &snapshot.circuit_breaker_slow_total,
        ),
    ] {
        render_unit_family(
            output,
            snapshot,
            UnitFamily {
                name,
                help,
                kind: "counter",
            },
            values,
            |count| *count as f64,
        )?;
    }
    let mut time_in_state: Vec<(String, f64)> = snapshot
        .circuit_breaker_time_in_state_seconds_total
        .iter()
        .filter_map(|((unit, state), seconds)| {
            format_unit_labels(unit, snapshot).map(|labels| {
                (
                    format!("{labels},state=\"{}\"", circuit_state_label(*state)),
                    *seconds,
                )
            })
        })
        .collect();
    if !time_in_state.is_empty() {
        time_in_state.sort_by(|left, right| left.0.cmp(&right.0));
        writeln!(
            output,
            "# HELP obzenflow_circuit_breaker_time_in_state_seconds_total Seconds that the breaker of the unit spent in each state until the last stage that calls it stopped"
        )?;
        writeln!(
            output,
            "# TYPE obzenflow_circuit_breaker_time_in_state_seconds_total counter"
        )?;
        for (labels, seconds) in time_in_state {
            writeln!(
                output,
                "obzenflow_circuit_breaker_time_in_state_seconds_total{{{labels}}} {seconds}"
            )?;
        }
        writeln!(output)?;
    }

    render_unit_family(
        output,
        snapshot,
        UnitFamily {
            name: "obzenflow_rate_limiter_utilization",
            help: "Part of the bucket capacity of the unit that is in use at the last measurement, from 0 to 1",
            kind: "gauge",
        },
        &snapshot.rate_limiter_utilization,
        |ratio| *ratio,
    )?;
    render_unit_family(
        output,
        snapshot,
        UnitFamily {
            name: "obzenflow_rate_limiter_window_utilization",
            help: "Use of the last closed window of the limiter, as consumed tokens per second over the configured rate. It can be more than 1.",
            kind: "gauge",
        },
        &snapshot.rate_limiter_window_utilization,
        |ratio| *ratio,
    )?;
    render_unit_family(
        output,
        snapshot,
        UnitFamily {
            name: "obzenflow_rate_limiter_mode",
            help: "Mode that the last mode fact of the unit records (0=normal, 1=limiting)",
            kind: "gauge",
        },
        &snapshot.rate_limiter_mode,
        |mode| rate_limiter_mode_gauge(*mode),
    )?;
    for (name, help, values) in [
        (
            "obzenflow_rate_limiter_events_total",
            "Total events processed by the rate limiter",
            &snapshot.rate_limiter_events_total,
        ),
        (
            "obzenflow_rate_limiter_delayed_total",
            "Total events delayed by the rate limiter",
            &snapshot.rate_limiter_delayed_total,
        ),
    ] {
        render_unit_family(
            output,
            snapshot,
            UnitFamily {
                name,
                help,
                kind: "counter",
            },
            values,
            |count| *count as f64,
        )?;
    }
    for (name, help, kind, values) in [
        (
            "obzenflow_rate_limiter_tokens_consumed_total",
            "Total tokens consumed by the rate limiter",
            "counter",
            &snapshot.rate_limiter_tokens_consumed_total,
        ),
        (
            "obzenflow_rate_limiter_delay_seconds_total",
            "Time that the limiter set as the first wait of each delayed call of the unit",
            "counter",
            &snapshot.rate_limiter_delay_seconds_total,
        ),
        (
            "obzenflow_rate_limiter_bucket_tokens",
            "Current tokens available in the rate limiter bucket",
            "gauge",
            &snapshot.rate_limiter_bucket_tokens,
        ),
        (
            "obzenflow_rate_limiter_bucket_capacity",
            "Maximum capacity of the rate limiter bucket",
            "gauge",
            &snapshot.rate_limiter_bucket_capacity,
        ),
    ] {
        render_unit_family(
            output,
            snapshot,
            UnitFamily { name, help, kind },
            values,
            |value| *value,
        )?;
    }
    Ok(())
}

fn render_call_metrics(output: &mut String, snapshot: &AppMetricsSnapshot) -> std::fmt::Result {
    let mut units: Vec<_> = snapshot
        .effect_calls
        .iter()
        .filter_map(|(unit, calls)| {
            format_unit_labels(unit, snapshot).map(|labels| (labels, calls))
        })
        .collect();
    if units.is_empty() {
        return Ok(());
    }
    units.sort_by(|left, right| left.0.cmp(&right.0));

    writeln!(
        output,
        "# HELP obzenflow_effect_calls_total Physical calls of the unit that ended, by how they ended"
    )?;
    writeln!(output, "# TYPE obzenflow_effect_calls_total counter")?;
    for (labels, calls) in &units {
        for (outcome, total) in [
            ("succeeded", calls.succeeded_total),
            ("failed", calls.failed_total),
            ("unresolved", calls.unresolved_total),
        ] {
            writeln!(
                output,
                "obzenflow_effect_calls_total{{{labels},outcome=\"{outcome}\"}} {total}"
            )?;
        }
    }
    writeln!(output)?;

    writeln!(
        output,
        "# HELP obzenflow_effect_in_flight Physical calls of the unit that started and did not end"
    )?;
    writeln!(output, "# TYPE obzenflow_effect_in_flight gauge")?;
    for (labels, calls) in &units {
        writeln!(
            output,
            "obzenflow_effect_in_flight{{{labels}}} {}",
            calls.in_flight
        )?;
    }
    writeln!(output)?;

    writeln!(
        output,
        "# HELP obzenflow_effect_duration_seconds Time from the start of each physical call of the unit to its end, by how the call ended"
    )?;
    writeln!(output, "# TYPE obzenflow_effect_duration_seconds histogram")?;
    for (labels, calls) in &units {
        let ended = [
            ("succeeded", calls.succeeded_total, Some(&calls.succeeded)),
            ("failed", calls.failed_total, calls.failed.as_deref()),
        ];
        for (outcome, count, durations) in ended {
            if let Some(durations) = durations {
                render_histogram(
                    output,
                    "obzenflow_effect_duration_seconds",
                    &format!("{labels},outcome=\"{outcome}\""),
                    durations.duration_buckets.cumulative(),
                    durations.duration_seconds_total,
                    count,
                )?;
            }
        }
    }
    writeln!(output)?;

    writeln!(
        output,
        "# HELP obzenflow_effect_wait_seconds_total Time that the calls of the unit waited for a limiter, a retry or an open breaker, also before a refusal"
    )?;
    writeln!(output, "# TYPE obzenflow_effect_wait_seconds_total counter")?;
    for (labels, calls) in &units {
        writeln!(
            output,
            "obzenflow_effect_wait_seconds_total{{{labels}}} {}",
            calls.wait_seconds_total
        )?;
    }
    writeln!(output)
}

fn render_retry_metrics(output: &mut String, snapshot: &AppMetricsSnapshot) -> std::fmt::Result {
    let mut units: Vec<_> = snapshot
        .retry_metrics
        .iter()
        .filter_map(|((unit, stage), retry)| {
            format_retry_labels(unit, stage, snapshot).map(|labels| (labels, retry))
        })
        .collect();
    if units.is_empty() {
        return Ok(());
    }
    units.sort_by(|left, right| left.0.cmp(&right.0));

    writeln!(
        output,
        "# HELP obzenflow_retry_scheduled_total Retries and breaker waits that the retry policy of the unit scheduled"
    )?;
    writeln!(output, "# TYPE obzenflow_retry_scheduled_total counter")?;
    for (labels, retry) in &units {
        writeln!(
            output,
            "obzenflow_retry_scheduled_total{{{labels}}} {}",
            retry.scheduled_total
        )?;
    }
    writeln!(output)?;

    writeln!(
        output,
        "# HELP obzenflow_retry_calls_total Calls that retried, waited or gave up, by how they ended"
    )?;
    writeln!(output, "# TYPE obzenflow_retry_calls_total counter")?;
    for (labels, retry) in &units {
        for outcome in RetryCallOutcome::ALL {
            writeln!(
                output,
                "obzenflow_retry_calls_total{{{labels},outcome=\"{}\"}} {}",
                outcome.as_str(),
                retry.calls(outcome)
            )?;
        }
    }
    writeln!(output)?;

    writeln!(
        output,
        "# HELP obzenflow_retry_backoff_seconds_total Time that the calls of the unit waited to retry"
    )?;
    writeln!(
        output,
        "# TYPE obzenflow_retry_backoff_seconds_total counter"
    )?;
    for (labels, retry) in &units {
        writeln!(
            output,
            "obzenflow_retry_backoff_seconds_total{{{labels}}} {}",
            retry.backoff_ms_total as f64 / 1000.0
        )?;
    }
    writeln!(output)
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn contract_boundary_labels(contract: &CompositeContract) -> (&str, &str) {
    match contract.direction {
        BoundaryDirection::Inbound => (contract.name.as_str(), ""),
        BoundaryDirection::Outbound => ("", contract.name.as_str()),
    }
}

fn format_unit_labels(unit: &ControlUnit, snapshot: &AppMetricsSnapshot) -> Option<String> {
    let owner = match &unit.owner {
        ControlUnitOwner::Stage(stage_id) => snapshot
            .stage_metadata
            .get(stage_id)
            .map(|metadata| format_stage_labels(stage_id, metadata)),
        ControlUnitOwner::Composite(composite) => snapshot
            .stage_metadata
            .values()
            .next()
            .map(|metadata| format_composite_unit_labels(composite, metadata)),
    }?;
    Some(format!(
        "{owner},surface=\"{}\",effect_type=\"{}\"",
        unit.surface.label(),
        escape_label(unit.surface.effect_type_label()),
    ))
}

fn format_retry_labels(
    unit: &ControlUnit,
    stage: &StageId,
    snapshot: &AppMetricsSnapshot,
) -> Option<String> {
    let labels = format_unit_labels(unit, snapshot)?;
    match &unit.owner {
        ControlUnitOwner::Stage(_) => Some(labels),
        ControlUnitOwner::Composite(_) => {
            let member = snapshot.stage_metadata.get(stage)?;
            Some(format!(
                "{labels},member=\"{}\"",
                escape_label(&member.name)
            ))
        }
    }
}

fn format_composite_unit_labels(composite: &StageKey, metadata: &StageMetadata) -> String {
    match &metadata.flow_id {
        Some(flow_id) => format!(
            "flow=\"{}\",flow_id=\"{}\",stage=\"{}\"",
            escape_label(&metadata.flow_name),
            escape_label(&flow_id.to_string()),
            escape_label(composite.as_str()),
        ),
        None => format!(
            "flow=\"{}\",stage=\"{}\"",
            escape_label(&metadata.flow_name),
            escape_label(composite.as_str()),
        ),
    }
}

/// Centralized stage label formatting (FLOWIP-059a-3 Issue 2)
///
/// All stage-scoped metrics MUST use this function to ensure consistent labeling.
/// Returns the standard label set: flow, flow_id (when available), stage, stage_id
fn format_stage_labels(stage_id: &StageId, metadata: &StageMetadata) -> String {
    let stage_id_str = stage_id.to_string();
    let reference_mode = metadata
        .reference_mode
        .as_deref()
        .map(|mode| format!(",reference_mode=\"{}\"", escape_label(mode)))
        .unwrap_or_default();

    if let Some(flow_id) = &metadata.flow_id {
        format!(
            "flow=\"{}\",flow_id=\"{}\",stage=\"{}\",stage_id=\"{}\"{}",
            escape_label(&metadata.flow_name),
            escape_label(&flow_id.to_string()),
            escape_label(&metadata.name),
            escape_label(&stage_id_str),
            reference_mode,
        )
    } else {
        format!(
            "flow=\"{}\",stage=\"{}\",stage_id=\"{}\"{}",
            escape_label(&metadata.flow_name),
            escape_label(&metadata.name),
            escape_label(&stage_id_str),
            reference_mode,
        )
    }
}

/// Format label pairs for Prometheus
fn format_labels(labels: &[(&str, &str)]) -> String {
    labels
        .iter()
        .map(|(k, v)| format!("{}=\"{}\"", k, escape_label(v)))
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;
    use obzenflow_core::event::context::StageType;
    use obzenflow_core::event::observability::{
        CallDurations, EffectCallMeasurements, HttpPullMeasurements,
        HttpSurfaceRouteMetricsSnapshot,
    };
    use obzenflow_core::event::payloads::system_payload::{
        ContractName, ContractResultStatusLabel, SystemFeedRole,
    };
    use obzenflow_core::metrics::ControlSurface;
    use obzenflow_core::metrics::{
        AiChunkingMetricsSnapshot, CompositeBoundaryTraffic, CompositeDurationBucket,
        CompositeDurationHistogram, CompositeDurationInvalid, CompositeMemberHealth,
        ContractViolationCauseLabel, InfraMetricsSnapshot,
    };
    use obzenflow_core::time::MetricsDuration;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn test_prometheus_format() {
        let exporter = PrometheusProjection::new();

        // Create a test app snapshot
        let mut event_counts = HashMap::new();
        let stage_id = StageId::new();
        event_counts.insert(stage_id, 100);

        // Create stage metadata
        let mut stage_metadata = HashMap::new();
        stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "validation".to_string(),
                flow_name: "order_flow".to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_id: None,
            },
        );

        let mut snapshot = AppMetricsSnapshot::default();
        snapshot.event_counts = event_counts;
        snapshot.stage_metadata = stage_metadata;
        snapshot.pipeline_state = "Created".to_string();

        // Update and render
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = exporter.render(&view).unwrap();

        // Check output
        assert!(output.contains("# TYPE obzenflow_events_total counter"));
        let expected = format!(
            "obzenflow_events_total{{flow=\"order_flow\",stage=\"validation\",stage_id=\"{}\"}} 100",
            escape_label(&stage_id.to_string())
        );
        assert!(output.contains(&expected));
    }

    fn counted(durations: &[MetricsDuration]) -> HistogramSnapshot {
        let mut buckets = DurationBuckets::default();
        let mut sum_nanos = 0u64;
        for duration in durations {
            buckets.record(*duration);
            sum_nanos += duration.as_nanos();
        }
        HistogramSnapshot::counted(durations.len() as u64, sum_nanos, &buckets)
    }

    fn histogram_snapshot(stages: &[(StageId, &str, StageType)]) -> AppMetricsSnapshot {
        let mut snapshot = AppMetricsSnapshot::default();
        for (stage_id, name, stage_type) in stages {
            snapshot.stage_metadata.insert(
                *stage_id,
                StageMetadata {
                    name: name.to_string(),
                    flow_name: "order_flow".to_string(),
                    stage_type: *stage_type,
                    reference_mode: None,
                    flow_id: None,
                },
            );
        }
        snapshot
    }

    fn rendered(snapshot: AppMetricsSnapshot) -> String {
        PrometheusProjection::new()
            .render(&MetricsReadView {
                app: Some(Arc::new(snapshot)),
                ..Default::default()
            })
            .unwrap()
    }

    fn series_lines<'a>(output: &'a str, metric: &str, labels: &str) -> Vec<&'a str> {
        output
            .lines()
            .filter(|line| line.starts_with(metric) && line.contains(labels))
            .collect()
    }

    #[test]
    fn processing_histogram_known_counts_renders_cumulative() {
        let stage = StageId::new();
        let mut snapshot = histogram_snapshot(&[(stage, "validation", StageType::Transform)]);
        snapshot.processing_times.insert(
            (stage, WorkStatus::Success),
            counted(&[
                MetricsDuration::from_micros(44),
                MetricsDuration::from_micros(900),
                MetricsDuration::from_micros(5_900),
                MetricsDuration::from_secs(601),
            ]),
        );
        let output = rendered(snapshot);
        let labels = format!("stage=\"validation\",stage_id=\"{stage}\",status=\"success\"");
        let lines = series_lines(&output, "obzenflow_processing_time_seconds", &labels);
        let bucket = |le: &str| {
            lines
                .iter()
                .find(|line| line.contains(&format!("le=\"{le}\"}}")))
                .and_then(|line| line.rsplit(' ').next())
                .map(|count| count.parse::<u64>().unwrap())
        };
        assert_eq!(bucket("0.0001"), Some(1));
        assert_eq!(bucket("0.0005"), Some(1));
        assert_eq!(bucket("0.001"), Some(2));
        assert_eq!(bucket("0.005"), Some(2));
        assert_eq!(bucket("0.01"), Some(3));
        assert_eq!(bucket("300"), Some(3));
        assert_eq!(bucket("600"), Some(3));
        assert_eq!(bucket("+Inf"), Some(4));
        assert_eq!(lines.len(), DurationBuckets::LEN + 3);
        assert!(output.contains(
            "# HELP obzenflow_processing_time_seconds Time of each unit of work of the stage, with each wait in that time"
        ));
        assert!(output.contains(&format!(
            "obzenflow_processing_time_seconds_count{{flow=\"order_flow\",{labels}}} 4"
        )));
    }

    #[test]
    fn latency_histogram_known_counts_renders_cumulative() {
        let sink = StageId::new();
        let mut snapshot = histogram_snapshot(&[(sink, "paid_orders", StageType::Sink)]);
        snapshot.flow_latency_seconds.insert(
            (sink, WorkStatus::Success),
            counted(&[
                MetricsDuration::from_millis(25),
                MetricsDuration::from_millis(26),
                MetricsDuration::from_secs(61),
            ]),
        );
        let output = rendered(snapshot);
        let labels = format!("stage=\"paid_orders\",stage_id=\"{sink}\",status=\"success\"");
        let cumulative: Vec<u64> =
            series_lines(&output, "obzenflow_flow_latency_seconds_bucket", &labels)
                .iter()
                .map(|line| line.rsplit(' ').next().unwrap().parse().unwrap())
                .collect();
        assert_eq!(
            cumulative,
            [0, 0, 0, 0, 0, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3]
        );
        assert!(output.contains(&format!(
            "obzenflow_flow_latency_seconds_sum{{flow=\"order_flow\",{labels}}} 61.051"
        )));
    }

    #[test]
    fn flow_latency_series_returns_sink_labels() {
        let sink = StageId::new();
        let totals = StageId::new();
        let flow_id = FlowId::new();
        let mut snapshot = histogram_snapshot(&[
            (sink, "paid_orders", StageType::Sink),
            (totals, "day_totals", StageType::Stateful),
        ]);
        for metadata in snapshot.stage_metadata.values_mut() {
            metadata.flow_id = Some(flow_id);
        }
        for stage in [sink, totals] {
            snapshot.flow_latency_seconds.insert(
                (stage, WorkStatus::Success),
                counted(&[MetricsDuration::from_millis(3)]),
            );
        }
        let output = rendered(snapshot);
        for (name, stage) in [("paid_orders", sink), ("day_totals", totals)] {
            let count = format!(
                "obzenflow_flow_latency_seconds_count{{flow=\"order_flow\",flow_id=\"{flow_id}\",stage=\"{name}\",stage_id=\"{stage}\",status=\"success\"}} 1"
            );
            assert!(output.contains(&count), "missing {count}");
        }
    }

    #[test]
    fn latency_error_counts_renders_status_series() {
        let sink = StageId::new();
        let mut snapshot = histogram_snapshot(&[(sink, "paid_orders", StageType::Sink)]);
        snapshot.flow_latency_seconds.insert(
            (sink, WorkStatus::Success),
            counted(&[
                MetricsDuration::from_millis(2),
                MetricsDuration::from_millis(3),
            ]),
        );
        snapshot.flow_latency_seconds.insert(
            (sink, WorkStatus::Error),
            counted(&[MetricsDuration::from_secs(2)]),
        );
        let output = rendered(snapshot);
        for (status, count) in [("success", 2), ("error", 1)] {
            let labels = format!("stage_id=\"{sink}\",status=\"{status}\"");
            let infinite = series_lines(&output, "obzenflow_flow_latency_seconds_bucket", &labels)
                .into_iter()
                .find(|line| line.contains("le=\"+Inf\""))
                .unwrap();
            assert!(infinite.ends_with(&format!(" {count}")));
            assert!(output.contains(&format!(
                "obzenflow_flow_latency_seconds_count{{flow=\"order_flow\",stage=\"paid_orders\",{labels}}} {count}"
            )));
        }
    }

    fn retry_view(
        retry: obzenflow_core::event::provenance::RetryAccounting,
    ) -> (StageId, MetricsReadView) {
        let stage_id = StageId::new();
        let mut snapshot = AppMetricsSnapshot::default();
        snapshot.stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "authorize_payment".to_string(),
                flow_name: "payment_gateway_resilience_demo".to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_id: None,
            },
        );
        snapshot.retry_metrics.insert(
            (
                ControlUnit::new(
                    ControlUnitOwner::Stage(stage_id),
                    ControlSurface::of_call(StageType::Transform, &"payment.authorize".into()),
                ),
                stage_id,
            ),
            retry,
        );
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        (stage_id, view)
    }

    fn retry_series(output: &str) -> Vec<&str> {
        output
            .lines()
            .filter(|line| line.starts_with("obzenflow_retry_"))
            .collect()
    }

    fn zero_retry_series(labels: &str) -> Vec<String> {
        let outcomes = [
            "succeeded",
            "not_retryable",
            "attempt_limit",
            "attempt_start_window",
            "circuit_no_longer_closed",
            "outage_wait_limit",
        ]
        .map(|outcome| format!("obzenflow_retry_calls_total{{{labels},outcome=\"{outcome}\"}} 0"));
        [format!("obzenflow_retry_scheduled_total{{{labels}}} 0")]
            .into_iter()
            .chain(outcomes)
            .chain([format!(
                "obzenflow_retry_backoff_seconds_total{{{labels}}} 0"
            )])
            .collect()
    }

    #[test]
    fn retry_stage_without_facts_renders_zeros() {
        let (stage_id, view) = retry_view(Default::default());
        let output = PrometheusProjection::new().render(&view).unwrap();
        let labels = format!(
            "flow=\"payment_gateway_resilience_demo\",stage=\"authorize_payment\",stage_id=\"{}\",\
             surface=\"effect\",effect_type=\"payment.authorize\"",
            escape_label(&stage_id.to_string())
        );
        assert_eq!(retry_series(&output), zero_retry_series(&labels));
    }

    #[test]
    fn retry_series_effect_unit_carries_labels() {
        let mut snapshot = AppMetricsSnapshot::default();
        let stage_id = StageId::new();
        snapshot.stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "notify_customer".to_string(),
                flow_name: "parcel".to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_id: None,
            },
        );
        for (effect_type, scheduled_total) in [("notify.email", 3), ("notify.sms", 2)] {
            snapshot.retry_metrics.insert(
                (
                    ControlUnit::new(
                        ControlUnitOwner::Stage(stage_id),
                        ControlSurface::of_call(StageType::Transform, &effect_type.into()),
                    ),
                    stage_id,
                ),
                obzenflow_core::event::provenance::RetryAccounting {
                    scheduled_total,
                    ..Default::default()
                },
            );
        }
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = PrometheusProjection::new().render(&view).unwrap();
        let scheduled: Vec<&str> = output
            .lines()
            .filter(|line| line.starts_with("obzenflow_retry_scheduled_total{"))
            .collect();
        let stage_labels = format!(
            "flow=\"parcel\",stage=\"notify_customer\",stage_id=\"{}\"",
            escape_label(&stage_id.to_string())
        );
        assert_eq!(
            scheduled,
            [
                format!(
                    "obzenflow_retry_scheduled_total{{{stage_labels},surface=\"effect\",\
                     effect_type=\"notify.email\"}} 3"
                ),
                format!(
                    "obzenflow_retry_scheduled_total{{{stage_labels},surface=\"effect\",\
                     effect_type=\"notify.sms\"}} 2"
                ),
            ]
        );
    }

    fn digest_calls() -> EffectCallMeasurements {
        EffectCallMeasurements::new(
            "digest".into(),
            ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into()),
        )
    }

    fn call_durations(calls: u64, takes: MetricsDuration) -> CallDurations {
        let mut duration_buckets = DurationBuckets::default();
        for _ in 0..calls {
            duration_buckets.record(takes);
        }
        CallDurations {
            duration_buckets,
            duration_seconds_total: MetricsDuration::from_nanos(calls * takes.as_nanos())
                .as_secs_f64(),
        }
    }

    fn rendered_calls(calls: EffectCallMeasurements) -> Vec<String> {
        let mut snapshot = AppMetricsSnapshot::default();
        snapshot.stage_metadata.insert(
            StageId::new(),
            StageMetadata {
                name: "digest__map".to_string(),
                flow_name: "hn_ai_digest_demo".to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_id: None,
            },
        );
        snapshot.effect_calls.insert(
            ControlUnit::new(
                ControlUnitOwner::Composite(calls.unit.clone()),
                calls.surface.clone(),
            ),
            calls,
        );
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        PrometheusProjection::new()
            .render(&view)
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("obzenflow_effect_"))
            .map(str::to_owned)
            .collect()
    }

    const DIGEST_LABELS: &str = "flow=\"hn_ai_digest_demo\",stage=\"digest\",surface=\"effect\",\
                                 effect_type=\"obzenflow.ai.chat_completion\"";

    #[test]
    fn effect_call_families_carry_unit_labels() {
        let lines = rendered_calls(EffectCallMeasurements {
            succeeded_total: 12,
            failed_total: 3,
            unresolved_total: 1,
            in_flight: 1,
            wait_seconds_total: 0.75,
            ..digest_calls()
        });

        let values: Vec<_> = lines
            .iter()
            .filter(|line| !line.starts_with("obzenflow_effect_duration_seconds"))
            .cloned()
            .collect();
        assert_eq!(
            values,
            [
                format!("obzenflow_effect_calls_total{{{DIGEST_LABELS},outcome=\"succeeded\"}} 12"),
                format!("obzenflow_effect_calls_total{{{DIGEST_LABELS},outcome=\"failed\"}} 3"),
                format!("obzenflow_effect_calls_total{{{DIGEST_LABELS},outcome=\"unresolved\"}} 1"),
                format!("obzenflow_effect_in_flight{{{DIGEST_LABELS}}} 1"),
                format!("obzenflow_effect_wait_seconds_total{{{DIGEST_LABELS}}} 0.75"),
            ]
        );
    }

    #[test]
    fn effect_duration_buckets_render_cumulative_counts() {
        let mut succeeded = call_durations(10, MetricsDuration::from_micros(900));
        let past_last_bound = MetricsDuration::from_millis(700_000);
        succeeded.duration_buckets.record(past_last_bound);
        succeeded.duration_seconds_total += past_last_bound.as_secs_f64();
        let lines = rendered_calls(EffectCallMeasurements {
            succeeded_total: 11,
            succeeded,
            failed_total: 1,
            failed: Some(Box::new(call_durations(
                1,
                MetricsDuration::from_micros(400),
            ))),
            ..digest_calls()
        });

        for (series, value) in [
            ("bucket", "outcome=\"succeeded\",le=\"0.0005\"} 0"),
            ("bucket", "outcome=\"succeeded\",le=\"0.001\"} 10"),
            ("bucket", "outcome=\"succeeded\",le=\"600\"} 10"),
            ("bucket", "outcome=\"succeeded\",le=\"+Inf\"} 11"),
            ("sum", "outcome=\"succeeded\"} 700.009"),
            ("count", "outcome=\"succeeded\"} 11"),
            ("bucket", "outcome=\"failed\",le=\"0.0001\"} 0"),
            ("bucket", "outcome=\"failed\",le=\"0.0005\"} 1"),
            ("sum", "outcome=\"failed\"} 0.0004"),
            ("count", "outcome=\"failed\"} 1"),
        ] {
            let line =
                format!("obzenflow_effect_duration_seconds_{series}{{{DIGEST_LABELS},{value}");
            assert!(lines.contains(&line), "{line} is not in {lines:#?}");
        }
    }

    #[test]
    fn effect_duration_without_failed_omits_series() {
        let lines = rendered_calls(EffectCallMeasurements {
            succeeded_total: 1,
            succeeded: call_durations(1, MetricsDuration::from_micros(900)),
            ..digest_calls()
        });

        let failed: Vec<_> = lines
            .iter()
            .filter(|line| line.starts_with("obzenflow_effect_duration_seconds"))
            .filter(|line| line.contains("outcome=\"failed\""))
            .collect();
        assert!(failed.is_empty(), "{failed:#?}");
    }

    #[test]
    fn mode_gauge_rendered_carries_unit_labels() {
        let mut snapshot = AppMetricsSnapshot::default();
        let stage_id = StageId::new();
        snapshot.stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "authorize_payment".to_string(),
                flow_name: "payment_gateway_resilience_demo".to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_id: None,
            },
        );
        snapshot.rate_limiter_mode.insert(
            ControlUnit::new(
                ControlUnitOwner::Stage(stage_id),
                ControlSurface::of_call(StageType::Transform, &"payment.authorize".into()),
            ),
            RateLimiterMode::Limiting,
        );
        snapshot.rate_limiter_mode.insert(
            ControlUnit::new(
                ControlUnitOwner::Stage(stage_id),
                ControlSurface::SourcePoll,
            ),
            RateLimiterMode::Normal,
        );
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = PrometheusProjection::new().render(&view).unwrap();
        let stage_labels = format!(
            "flow=\"payment_gateway_resilience_demo\",stage=\"authorize_payment\",stage_id=\"{}\"",
            escape_label(&stage_id.to_string())
        );
        assert!(output.contains(
            "# HELP obzenflow_rate_limiter_mode Mode that the last mode fact of the unit records \
             (0=normal, 1=limiting)"
        ));
        assert!(output.contains(&format!(
            "obzenflow_rate_limiter_mode{{{stage_labels},surface=\"effect\",\
             effect_type=\"payment.authorize\"}} 1"
        )));
        assert!(output.contains(&format!(
            "obzenflow_rate_limiter_mode{{{stage_labels},surface=\"source_poll\",effect_type=\"\"}} 0"
        )));
    }

    #[test]
    fn composite_member_retries_render_member_label() {
        let mut snapshot = AppMetricsSnapshot::default();
        let unit = ControlUnit::new(
            ControlUnitOwner::Composite("digest".into()),
            ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into()),
        );
        for name in ["digest__map", "digest__reduce"] {
            let stage_id = StageId::new();
            snapshot.stage_metadata.insert(
                stage_id,
                StageMetadata {
                    name: name.to_string(),
                    flow_name: "hn_ai_digest_demo".to_string(),
                    stage_type: StageType::Transform,
                    reference_mode: None,
                    flow_id: None,
                },
            );
            snapshot
                .retry_metrics
                .insert((unit.clone(), stage_id), Default::default());
        }
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = PrometheusProjection::new().render(&view).unwrap();
        let mut expected = zero_retry_series(
            "flow=\"hn_ai_digest_demo\",stage=\"digest\",surface=\"effect\",\
             effect_type=\"obzenflow.ai.chat_completion\",member=\"digest__map\"",
        );
        expected.extend(zero_retry_series(
            "flow=\"hn_ai_digest_demo\",stage=\"digest\",surface=\"effect\",\
             effect_type=\"obzenflow.ai.chat_completion\",member=\"digest__reduce\"",
        ));
        let families = [
            "obzenflow_retry_scheduled",
            "obzenflow_retry_calls",
            "obzenflow_retry_backoff",
        ];
        expected.sort_by_key(|line| families.iter().position(|family| line.starts_with(family)));
        assert_eq!(retry_series(&output), expected);
    }

    #[test]
    fn retry_counts_render_per_outcome() {
        use obzenflow_core::event::payloads::execution_payload::RetryStopReason;
        use obzenflow_core::event::provenance::RetryAccounting;
        let (_, view) = retry_view(RetryAccounting {
            scheduled_total: 4,
            calls_by_outcome: [
                (RetryCallOutcome::Succeeded, 1),
                (RetryCallOutcome::GaveUp(RetryStopReason::AttemptLimit), 1),
            ]
            .into(),
            backoff_ms_total: 15_479,
        });
        let output = PrometheusProjection::new().render(&view).unwrap();
        let values: Vec<&str> = retry_series(&output)
            .into_iter()
            .filter_map(|line| line.rsplit(' ').next())
            .collect();
        assert_eq!(values, ["4", "1", "0", "1", "0", "0", "0", "15.479"]);
    }

    #[test]
    fn a_composite_breaker_is_one_series_labelled_by_the_authored_stage() {
        let exporter = PrometheusProjection::new();
        let (map, reduce, other) = (StageId::new(), StageId::new(), StageId::new());
        let mut snapshot = AppMetricsSnapshot::default();
        for (stage_id, name) in [
            (map, "digest__map"),
            (reduce, "digest__reduce"),
            (other, "other"),
        ] {
            snapshot.stage_metadata.insert(
                stage_id,
                StageMetadata {
                    name: name.to_string(),
                    flow_name: "hn_ai_digest".to_string(),
                    stage_type: StageType::Transform,
                    reference_mode: None,
                    flow_id: None,
                },
            );
        }
        let chat =
            ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into());
        let digest = ControlUnit::new(ControlUnitOwner::Composite("digest".into()), chat.clone());
        let other_unit = ControlUnit::new(ControlUnitOwner::Stage(other), chat);
        snapshot
            .circuit_breaker_state
            .insert(digest.clone(), CircuitState::Open);
        snapshot
            .circuit_breaker_state
            .insert(other_unit.clone(), CircuitState::Closed);
        snapshot
            .circuit_breaker_successes_total
            .insert(digest.clone(), 9);
        snapshot
            .circuit_breaker_successes_total
            .insert(other_unit, 3);
        snapshot.rate_limiter_utilization.insert(digest, 0.5);
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };

        let output = exporter.render(&view).unwrap();
        let series = |metric: &str| {
            output
                .lines()
                .filter(|line| line.starts_with(&format!("{metric}{{")))
                .collect::<Vec<_>>()
        };
        let unit_labels = ",surface=\"effect\",effect_type=\"obzenflow.ai.chat_completion\"";
        let other_labels = format!(
            "flow=\"hn_ai_digest\",stage=\"other\",stage_id=\"{}\"{unit_labels}",
            escape_label(&other.to_string())
        );
        let digest_labels = format!("flow=\"hn_ai_digest\",stage=\"digest\"{unit_labels}");
        let state = series("obzenflow_circuit_breaker_state");
        assert_eq!(state.len(), 2);
        assert!(state
            .contains(&format!("obzenflow_circuit_breaker_state{{{digest_labels}}} 1").as_str()));
        assert!(state
            .contains(&format!("obzenflow_circuit_breaker_state{{{other_labels}}} 0").as_str()));
        let successes = series("obzenflow_circuit_breaker_successes_total");
        assert_eq!(successes.len(), 2);
        assert!(successes.contains(
            &format!("obzenflow_circuit_breaker_successes_total{{{digest_labels}}} 9").as_str()
        ));
        assert!(successes.contains(
            &format!("obzenflow_circuit_breaker_successes_total{{{other_labels}}} 3").as_str()
        ));
        assert_eq!(
            series("obzenflow_rate_limiter_utilization"),
            [format!(
                "obzenflow_rate_limiter_utilization{{{digest_labels}}} 0.5"
            )]
        );
    }

    #[test]
    fn hold_renewals_are_an_edge_counter_with_the_edge_series_labels() {
        let exporter = PrometheusProjection::new();
        let (upstream, downstream) = (StageId::new(), StageId::new());
        let mut snapshot = AppMetricsSnapshot::default();
        for (stage_id, name) in [(upstream, "live_tx"), (downstream, "posted")] {
            snapshot.stage_metadata.insert(
                stage_id,
                StageMetadata {
                    name: name.to_string(),
                    flow_name: "http_ingestion_piggy_bank_demo".to_string(),
                    stage_type: StageType::Transform,
                    reference_mode: None,
                    flow_id: None,
                },
            );
        }
        snapshot
            .backpressure_hold_renewals_total
            .insert((upstream, downstream), 41872);
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };

        let output = exporter.render(&view).unwrap();
        assert!(output.contains("# TYPE obzenflow_backpressure_hold_renewals_total counter"));
        assert!(output.contains(&format!(
            "obzenflow_backpressure_hold_renewals_total{{flow=\"http_ingestion_piggy_bank_demo\",upstream_stage_id=\"{}\",downstream_stage_id=\"{}\",upstream=\"live_tx\",downstream=\"posted\"}} 41872",
            escape_label(&upstream.to_string()),
            escape_label(&downstream.to_string()),
        )));
    }

    #[test]
    fn ingress_evidence_is_journal_only() {
        // FLOWIP-084l: ingress attempts are read through journal facts; no
        // `http_ingestion_*` series claims to count them.
        let view = MetricsReadView {
            app: Some(Arc::new(AppMetricsSnapshot::default())),
            ..Default::default()
        };
        let output = PrometheusProjection::new().render(&view).unwrap();
        assert!(!output.contains("http_ingestion_"), "{output}");
    }

    #[test]
    fn semantic_liveness_states_preserve_prometheus_wire_values() {
        use obzenflow_core::event::observability::{EdgeLivenessState, StageActivity};
        use obzenflow_core::event::types::{DurationMs, EventId};

        let upstream = StageId::new();
        let downstream = StageId::new();
        for (state, expected) in [
            (EdgeLivenessState::Healthy, "1"),
            (EdgeLivenessState::Idle, "0.5"),
            (EdgeLivenessState::Suspect, "0.25"),
            (EdgeLivenessState::Stalled, "0"),
        ] {
            let mut snapshot = InfraMetricsSnapshot::default();
            snapshot
                .liveness_metrics
                .edge_liveness_state
                .insert((upstream, downstream), state);
            let view = MetricsReadView {
                infra: Some(Arc::new(snapshot)),
                ..Default::default()
            };
            let output = PrometheusProjection::new().render(&view).unwrap();
            assert!(output.lines().any(|line| line == format!(
                "obzenflow_edge_liveness_state{{flow=\"unknown\",upstream_stage_id=\"{upstream}\",downstream_stage_id=\"{downstream}\",upstream=\"unknown\",downstream=\"unknown\"}} {expected}"
            )), "{state:?}: {output}");
        }

        for (activity, expected) in [
            (StageActivity::Polling, "0"),
            (
                StageActivity::Processing {
                    event_id: EventId::new(),
                    elapsed_ms: DurationMs(7),
                },
                "1",
            ),
            (StageActivity::Draining, "2"),
            (StageActivity::Completed, "3"),
            (
                StageActivity::WaitingOnQuietInput {
                    upstream: Some(upstream),
                },
                "4",
            ),
            (StageActivity::WaitingToRetry, "5"),
            (StageActivity::WaitingForLimiter, "6"),
            (StageActivity::Backpressured, "7"),
        ] {
            let mut snapshot = InfraMetricsSnapshot::default();
            snapshot
                .liveness_metrics
                .stage_activity
                .insert(downstream, activity);
            let view = MetricsReadView {
                infra: Some(Arc::new(snapshot)),
                ..Default::default()
            };
            let output = PrometheusProjection::new().render(&view).unwrap();
            assert!(
                output.lines().any(|line| line
                    == format!(
                        "obzenflow_stage_activity_state{{stage=\"{downstream}\"}} {expected}"
                    )),
                "{activity:?}: {output}"
            );
        }
    }

    fn rendered_activity(
        activity: obzenflow_core::event::observability::StageActivity,
    ) -> (StageId, String) {
        let stage = StageId::new();
        let mut snapshot = InfraMetricsSnapshot::default();
        snapshot
            .liveness_metrics
            .stage_activity
            .insert(stage, activity);
        let view = MetricsReadView {
            infra: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        (stage, PrometheusProjection::new().render(&view).unwrap())
    }

    #[test]
    fn fan_in_wait_names_quiet_input() {
        use obzenflow_core::event::observability::EdgeLivenessState;
        let [web, store, validate, authorize] = [(); 4].map(|()| StageId::new());
        let mut snapshot = InfraMetricsSnapshot::default();
        let liveness = &mut snapshot.liveness_metrics;
        for edge in [(web, validate), (store, validate), (validate, authorize)] {
            liveness
                .edge_liveness_state
                .insert(edge, EdgeLivenessState::Healthy);
        }
        liveness.stage_activity.insert(
            validate,
            StageActivity::WaitingOnQuietInput {
                upstream: Some(store),
            },
        );
        let view = MetricsReadView {
            infra: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = PrometheusProjection::new().render(&view).unwrap();
        let series: Vec<_> = output
            .lines()
            .filter(|line| line.starts_with("obzenflow_fan_in_waiting{"))
            .collect();
        let line = |upstream: StageId, value: u8| {
            format!(
                "obzenflow_fan_in_waiting{{flow=\"unknown\",upstream_stage_id=\"{upstream}\",downstream_stage_id=\"{validate}\",upstream=\"unknown\",downstream=\"unknown\"}} {value}"
            )
        };
        assert_eq!(series.len(), 2, "{output}");
        assert!(series.contains(&line(store, 1).as_str()), "{output}");
        assert!(series.contains(&line(web, 0).as_str()), "{output}");
    }

    #[test]
    fn calling_activity_renders_code_eight() {
        use obzenflow_core::event::observability::StageActivity;
        use obzenflow_core::event::types::{DurationMs, EventId};
        let (stage, output) = rendered_activity(StageActivity::Calling {
            event_id: EventId::new(),
            elapsed_ms: DurationMs(12_000),
        });
        assert!(
            output.lines().any(
                |line| line == format!("obzenflow_stage_activity_state{{stage=\"{stage}\"}} 8")
            ),
            "{output}"
        );
    }

    #[test]
    fn activity_state_help_lists_calling() {
        use obzenflow_core::event::observability::StageActivity;
        let (_, output) = rendered_activity(StageActivity::Polling);
        assert!(
            output.lines().any(|line| line
                == "# HELP obzenflow_stage_activity_state The code of the activity state of the stage (0=polling,1=processing,2=draining,3=completed,4=waiting_on_quiet_input,5=waiting_to_retry,6=waiting_for_limiter,7=backpressured,8=calling)"),
            "{output}"
        );
    }

    fn known_stage_view(
        configure: impl FnOnce(StageId, &mut InfraMetricsSnapshot),
    ) -> (String, String) {
        let stage = StageId::new();
        let flow_id = obzenflow_core::FlowId::new();
        let mut app = AppMetricsSnapshot::default();
        app.stage_metadata.insert(
            stage,
            StageMetadata {
                name: "live_tx".to_string(),
                stage_type: StageType::InfiniteSource,
                flow_name: "piggy_bank".to_string(),
                flow_id: Some(flow_id),
                reference_mode: None,
            },
        );
        let mut infra = InfraMetricsSnapshot::default();
        configure(stage, &mut infra);
        let view = MetricsReadView {
            app: Some(Arc::new(app)),
            infra: Some(Arc::new(infra)),
        };
        let labels = format!(
            "flow=\"piggy_bank\",flow_id=\"{flow_id}\",stage=\"live_tx\",stage_id=\"{stage}\""
        );
        (labels, PrometheusProjection::new().render(&view).unwrap())
    }

    fn source_unit_view(readings: &[(UnitActivity, bool)]) -> (String, String) {
        known_stage_view(|stage, infra| {
            let unit = ControlUnit::new(ControlUnitOwner::Stage(stage), ControlSurface::SourcePoll);
            for (activity, open) in readings {
                infra
                    .liveness_metrics
                    .unit_activity
                    .insert((unit.clone(), *activity), HashMap::from([(stage, *open)]));
            }
        })
    }

    fn unit_series_line(family: &str, labels: &str, value: u8) -> String {
        format!("{family}{{{labels},surface=\"source_poll\",effect_type=\"\"}} {value}\n")
    }

    #[test]
    fn unit_activity_open_wait_renders_one() {
        let (labels, output) = source_unit_view(&[(UnitActivity::WaitingForLimiter, true)]);

        let line = unit_series_line("obzenflow_rate_limiter_waiting", &labels, 1);
        assert!(output.contains(&line), "{output}");
    }

    #[test]
    fn breaker_wait_open_renders_one() {
        let (labels, output) = source_unit_view(&[(UnitActivity::WaitingForBreaker, true)]);

        let line = unit_series_line("obzenflow_circuit_breaker_waiting", &labels, 1);
        assert!(output.contains(&line), "{output}");
    }

    #[test]
    fn breaker_wait_retry_family_renders_zero() {
        let (labels, output) = source_unit_view(&[
            (UnitActivity::WaitingForBreaker, true),
            (UnitActivity::WaitingToRetry, false),
        ]);

        let line = unit_series_line("obzenflow_retry_waiting", &labels, 0);
        assert!(output.contains(&line), "{output}");
    }

    fn composite_wait_series(activity: UnitActivity, family: &str) -> Vec<String> {
        let mut app = AppMetricsSnapshot::default();
        let mut infra = InfraMetricsSnapshot::default();
        let unit = ControlUnit::new(
            ControlUnitOwner::Composite("digest".into()),
            ControlSurface::of_call(StageType::Transform, &"obzenflow.ai.chat_completion".into()),
        );
        let mut members = HashMap::new();
        for (name, open) in [("digest__map", true), ("digest__reduce", false)] {
            let stage_id = StageId::new();
            app.stage_metadata.insert(
                stage_id,
                StageMetadata {
                    name: name.to_string(),
                    flow_name: "hn_ai_digest_demo".to_string(),
                    stage_type: StageType::Transform,
                    reference_mode: None,
                    flow_id: None,
                },
            );
            members.insert(stage_id, open);
        }
        infra
            .liveness_metrics
            .unit_activity
            .insert((unit, activity), members);
        let view = MetricsReadView {
            app: Some(Arc::new(app)),
            infra: Some(Arc::new(infra)),
        };
        let mut series: Vec<String> = PrometheusProjection::new()
            .render(&view)
            .unwrap()
            .lines()
            .filter(|line| line.starts_with(&format!("{family}{{")))
            .map(str::to_owned)
            .collect();
        series.sort();
        series
    }

    #[test]
    fn composite_member_breaker_waits_merge_unit() {
        let family = "obzenflow_circuit_breaker_waiting";
        assert_eq!(
            composite_wait_series(UnitActivity::WaitingForBreaker, family),
            [format!("{family}{{{DIGEST_LABELS}}} 1")]
        );
    }

    #[test]
    fn composite_member_retry_waits_name_member() {
        let family = "obzenflow_retry_waiting";
        assert_eq!(
            composite_wait_series(UnitActivity::WaitingToRetry, family),
            [
                format!("{family}{{{DIGEST_LABELS},member=\"digest__map\"}} 1"),
                format!("{family}{{{DIGEST_LABELS},member=\"digest__reduce\"}} 0"),
            ]
        );
    }

    #[test]
    fn stage_liveness_known_stage_renders_labels() {
        use obzenflow_core::event::StageLivenessState;
        let (labels, output) = known_stage_view(|stage, infra| {
            infra
                .liveness_metrics
                .stage_liveness_state
                .insert(stage, StageLivenessState::Suspect);
        });
        assert!(output.contains("# TYPE obzenflow_stage_liveness_state gauge"));
        assert!(
            output
                .lines()
                .any(|line| line == format!("obzenflow_stage_liveness_state{{{labels}}} 0.25")),
            "{output}"
        );
    }

    #[test]
    fn heartbeat_count_known_stage_renders_labels() {
        let (labels, output) = known_stage_view(|stage, infra| {
            infra.liveness_metrics.stage_heartbeats.insert(stage, 20);
        });
        assert!(output.contains("# TYPE obzenflow_stage_heartbeats_total counter"));
        assert!(
            output
                .lines()
                .any(|line| line == format!("obzenflow_stage_heartbeats_total{{{labels}}} 20")),
            "{output}"
        );
    }

    #[test]
    fn dormant_heartbeat_policy_renders_stage_labels() {
        use obzenflow_core::event::context::HeartbeatExecutionPolicy;
        let stage = StageId::new();
        let flow_id = obzenflow_core::FlowId::new();
        let mut app = AppMetricsSnapshot::default();
        app.stage_metadata.insert(
            stage,
            StageMetadata {
                name: "authorize_payment".to_string(),
                stage_type: StageType::Transform,
                flow_name: "payment_gateway_resilience_demo".to_string(),
                flow_id: Some(flow_id),
                reference_mode: None,
            },
        );
        app.stage_heartbeat_policy
            .insert(stage, HeartbeatExecutionPolicy::DormantUntilLive);
        let view = MetricsReadView {
            app: Some(Arc::new(app)),
            ..Default::default()
        };

        let output = PrometheusProjection::new().render(&view).unwrap();

        assert!(output.contains("# TYPE obzenflow_stage_heartbeat_policy gauge"));
        assert!(
            output.lines().any(|line| line
                == format!(
                    "obzenflow_stage_heartbeat_policy{{flow=\"payment_gateway_resilience_demo\",flow_id=\"{flow_id}\",stage=\"authorize_payment\",stage_id=\"{stage}\",policy=\"dormant_until_live\"}} 1"
                )),
            "{output}"
        );
    }

    #[test]
    fn activity_seconds_family_renders_each_state() {
        use obzenflow_core::event::observability::{StageActivityKind, StageActivitySeconds};
        let held = StageId::new();
        let idle = StageId::new();
        let mut snapshot = InfraMetricsSnapshot::default();
        snapshot.liveness_metrics.stage_activity_seconds.insert(
            held,
            StageActivitySeconds::from_fn(|kind| match kind {
                StageActivityKind::Processing => 0.69,
                StageActivityKind::WaitingForLimiter => 4.25,
                StageActivityKind::Calling => 12.9,
                _ => 0.0,
            }),
        );
        snapshot
            .liveness_metrics
            .stage_activity_seconds
            .insert(idle, StageActivitySeconds::default());
        let view = MetricsReadView {
            infra: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = PrometheusProjection::new().render(&view).unwrap();

        assert!(output.contains("# TYPE obzenflow_stage_activity_seconds_total counter"));
        let held_label = escape_label(&held.to_string());
        for (state, value) in [
            ("polling", "0"),
            ("processing", "0.69"),
            ("draining", "0"),
            ("waiting_on_quiet_input", "0"),
            ("waiting_to_retry", "0"),
            ("waiting_for_limiter", "4.25"),
            ("backpressured", "0"),
            ("calling", "12.9"),
        ] {
            assert!(
                output.lines().any(|line| line
                    == format!(
                        "obzenflow_stage_activity_seconds_total{{stage=\"{held_label}\",state=\"{state}\"}} {value}"
                    )),
                "{state}: {output}"
            );
        }
        assert!(!output.contains("state=\"completed\""));
        let series: Vec<_> = output
            .lines()
            .filter(|line| line.starts_with("obzenflow_stage_activity_seconds_total{"))
            .collect();
        assert_eq!(series.len(), 16);
        let stages: Vec<_> = series
            .iter()
            .filter_map(|line| line.split(",state=").next())
            .collect();
        let mut sorted = stages.clone();
        sorted.sort();
        assert_eq!(stages, sorted);
    }

    #[test]
    fn test_liveness_metrics_rendered() {
        let exporter = PrometheusProjection::new();

        let upstream = StageId::new();
        let downstream = StageId::new();

        let mut snapshot = InfraMetricsSnapshot::default();
        snapshot
            .liveness_metrics
            .stage_handler_blocked_seconds
            .insert(downstream, 12.5);
        snapshot.liveness_metrics.stage_activity.insert(
            downstream,
            obzenflow_core::event::observability::StageActivity::Processing {
                event_id: obzenflow_core::event::types::EventId::new(),
                elapsed_ms: obzenflow_core::event::types::DurationMs(0),
            },
        );
        snapshot
            .liveness_metrics
            .edge_idle_seconds
            .insert((upstream, downstream), 3.25);

        let view = MetricsReadView {
            infra: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = exporter.render(&view).unwrap();

        assert!(output.contains("# TYPE obzenflow_stage_handler_blocked_seconds gauge"));
        assert!(output.contains(&format!(
            "obzenflow_stage_handler_blocked_seconds{{stage=\"{}\"}} 12.5",
            escape_label(&downstream.to_string())
        )));

        assert!(output.contains("# TYPE obzenflow_stage_activity_state gauge"));
        assert!(output.contains(&format!(
            "obzenflow_stage_activity_state{{stage=\"{}\"}} 1",
            escape_label(&downstream.to_string())
        )));

        assert!(output.contains("# TYPE obzenflow_edge_idle_seconds gauge"));
        assert!(output.contains(&format!(
            "obzenflow_edge_idle_seconds{{upstream_stage_id=\"{}\",downstream_stage_id=\"{}\"}} 3.25",
            escape_label(&upstream.to_string()),
            escape_label(&downstream.to_string())
        )));
    }

    #[test]
    fn test_http_surface_metrics_rendered() {
        let exporter = PrometheusProjection::new();

        let mut snapshot = AppMetricsSnapshot::default();
        snapshot
            .http_surface_metrics
            .push(HttpSurfaceRouteMetricsSnapshot {
                surface_name: "ingestion:/api/ingest".to_string(),
                method: obzenflow_core::web::HttpMethod::Post,
                path: "/api/ingest".to_string(),
                status_class: "2xx".to_string(),
                requests_total: 10,
                request_duration_ms_total: 1_000,
                request_bytes_total: 1_024,
                response_bytes_total: 512,
            });

        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = exporter.render(&view).unwrap();

        let surface_name = escape_label("ingestion:/api/ingest");
        let path = escape_label("/api/ingest");
        assert!(output.contains("# TYPE http_surface_requests_total counter"));
        assert!(output.contains(&format!(
            "http_surface_requests_total{{surface_name=\"{surface_name}\",method=\"POST\",path=\"{path}\",status_class=\"2xx\"}} 10"
        )));
        assert!(output.contains(&format!(
            "http_surface_request_duration_seconds_sum{{surface_name=\"{surface_name}\",method=\"POST\",path=\"{path}\",status_class=\"2xx\"}} 1"
        )));
        assert!(output.contains(&format!(
            "http_surface_request_bytes_total{{surface_name=\"{surface_name}\",method=\"POST\",path=\"{path}\",status_class=\"2xx\"}} 1024"
        )));
        assert!(output.contains(&format!(
            "http_surface_response_bytes_total{{surface_name=\"{surface_name}\",method=\"POST\",path=\"{path}\",status_class=\"2xx\"}} 512"
        )));
    }

    fn render_source_remaining(remaining: Option<u64>) -> (String, String) {
        let stage_id = StageId::new();
        let mut snapshot = AppMetricsSnapshot::default();
        snapshot.stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "store_orders".to_string(),
                flow_name: "payment".to_string(),
                stage_type: StageType::FiniteSource,
                reference_mode: None,
                flow_id: None,
            },
        );
        if let Some(records) = remaining {
            snapshot.source_remaining.insert(stage_id, records);
        }
        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = PrometheusProjection::new().render(&view).unwrap();
        (output, escape_label(&stage_id.to_string()))
    }

    #[test]
    fn source_remaining_reported_stage_renders_gauge() {
        let (output, stage_id) = render_source_remaining(Some(8));
        assert!(output.contains("# TYPE obzenflow_source_remaining_records gauge"));
        assert!(output.contains(&format!(
            "obzenflow_source_remaining_records{{flow=\"payment\",stage=\"store_orders\",stage_id=\"{stage_id}\"}} 8"
        )));
    }

    #[test]
    fn source_remaining_absent_omits_family() {
        let (output, _) = render_source_remaining(None);
        assert!(!output.contains("obzenflow_source_remaining_records"));
    }

    #[test]
    fn test_http_pull_metrics_rendered() {
        let exporter = PrometheusProjection::new();

        let stage_id = StageId::new();
        let mut stage_metadata = HashMap::new();
        stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "http_pull".to_string(),
                flow_name: "order_flow".to_string(),
                stage_type: StageType::FiniteSource,
                reference_mode: None,
                flow_id: None,
            },
        );

        let mut http_pull_metrics = HashMap::new();
        http_pull_metrics.insert(
            stage_id,
            HttpPullMeasurements {
                requests_total: 10,
                responses_2xx: 7,
                responses_4xx: 2,
                responses_5xx: 1,
                rate_limited_total: 1,
            },
        );

        let mut snapshot = AppMetricsSnapshot::default();
        snapshot.stage_metadata = stage_metadata;
        snapshot.http_pull_metrics = http_pull_metrics;

        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = exporter.render(&view).unwrap();

        let stage_id = escape_label(&stage_id.to_string());
        assert!(output.contains("# TYPE http_pull_requests_total counter"));
        assert!(output.contains(&format!(
            "http_pull_requests_total{{flow=\"order_flow\",stage=\"http_pull\",stage_id=\"{stage_id}\"}} 10"
        )));
        assert!(output.contains(&format!(
            "http_pull_responses_total{{flow=\"order_flow\",stage=\"http_pull\",stage_id=\"{stage_id}\",status_class=\"2xx\"}} 7"
        )));
        assert!(!output.contains("http_pull_waiting"));
    }

    #[test]
    fn test_ai_chunking_metrics_rendered() {
        let exporter = PrometheusProjection::new();

        let stage_id = StageId::new();
        let mut stage_metadata = HashMap::new();
        stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "chunk".to_string(),
                flow_name: "order_flow".to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_id: None,
            },
        );

        let mut ai_chunking_metrics = HashMap::new();
        ai_chunking_metrics.insert(
            stage_id,
            AiChunkingMetricsSnapshot {
                jobs_total: Some(2),
                input_items_total: Some(10),
                planned_items_total: Some(9),
                excluded_items_total: Some(1),
                chunks_emitted_total: Some(3),
                rerender_attempts_total: Some(4),
                max_depth_reached: Some(2),
                budget_overhead_tokens: Some(123),
            },
        );

        let mut snapshot = AppMetricsSnapshot::default();
        snapshot.stage_metadata = stage_metadata;
        snapshot.ai_chunking_metrics = ai_chunking_metrics;

        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = exporter.render(&view).unwrap();

        let stage_id = escape_label(&stage_id.to_string());
        assert!(output.contains("# TYPE obzenflow_ai_chunking_jobs_total counter"));
        assert!(output.contains(&format!(
            "obzenflow_ai_chunking_jobs_total{{flow=\"order_flow\",stage=\"chunk\",stage_id=\"{stage_id}\"}} 2"
        )));
        assert!(output.contains("# TYPE obzenflow_ai_chunking_max_depth_reached gauge"));
        assert!(output.contains(&format!(
            "obzenflow_ai_chunking_max_depth_reached{{flow=\"order_flow\",stage=\"chunk\",stage_id=\"{stage_id}\"}} 2"
        )));
        assert!(output.contains("# TYPE obzenflow_ai_chunking_budget_overhead_tokens gauge"));
        assert!(output.contains(&format!(
            "obzenflow_ai_chunking_budget_overhead_tokens{{flow=\"order_flow\",stage=\"chunk\",stage_id=\"{stage_id}\"}} 123"
        )));
    }

    #[test]
    fn current_ai_measurements_do_not_publish_missing_historical_totals_as_zero() {
        let stage_id = StageId::new();
        let mut snapshot = AppMetricsSnapshot::default();
        snapshot.stage_metadata.insert(
            stage_id,
            StageMetadata {
                name: "chunk".into(),
                flow_name: "test".into(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_id: None,
            },
        );
        snapshot.ai_chunking_metrics.insert(
            stage_id,
            AiChunkingMetricsSnapshot {
                rerender_attempts_total: Some(4),
                ..Default::default()
            },
        );
        let output = PrometheusProjection::new()
            .render(&MetricsReadView {
                app: Some(Arc::new(snapshot)),
                ..Default::default()
            })
            .unwrap();
        assert!(output
            .lines()
            .any(|line| line.starts_with("obzenflow_ai_chunking_rerender_attempts_total{")));
        assert!(!output
            .lines()
            .any(|line| line.starts_with("obzenflow_ai_chunking_jobs_total{")));
        assert!(!output
            .lines()
            .any(|line| line.starts_with("obzenflow_ai_chunking_planned_items_total{")));
    }

    #[test]
    fn exact_composite_boundary_families_render_without_legacy_aliases() {
        let exporter = PrometheusProjection::new();
        let composite = obzenflow_core::id::CompositeId::new("saga:checkout");
        let peer = StageId::new();
        let mut snapshot = AppMetricsSnapshot::default();
        snapshot.composite_boundary_traffic = vec![
            CompositeBoundaryTraffic::new(
                composite.clone(),
                "commands",
                BoundaryDirection::Inbound,
                10,
            ),
            CompositeBoundaryTraffic::new(
                composite.clone(),
                "completed",
                BoundaryDirection::Outbound,
                7,
            ),
        ];
        snapshot.composite_member_health = vec![CompositeMemberHealth::new(composite.clone(), 2)];
        snapshot.composite_boundary_durations = vec![CompositeDurationHistogram::new(
            composite.clone(),
            "commands",
            "completed",
            [
                0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
                300.0,
            ]
            .into_iter()
            .map(|upper_bound| CompositeDurationBucket::new(upper_bound, 3))
            .collect(),
            3,
            0.7,
        )];
        snapshot.composite_boundary_duration_invalid = vec![
            CompositeDurationInvalid::new(
                composite.clone(),
                "commands",
                "failed",
                "exit_precedes_entry",
                1,
            ),
            CompositeDurationInvalid::new(
                composite.clone(),
                "commands",
                "completed",
                "unknown_input",
                4,
            ),
            CompositeDurationInvalid::new(
                composite.clone(),
                "commands",
                "failed",
                "unbounded_user_text",
                99,
            ),
        ];
        let mut contract = CompositeContract::new(
            composite,
            "completed",
            peer,
            BoundaryDirection::Outbound,
            Some(obzenflow_core::EventDescriptor {
                event_kind: obzenflow_core::event::payloads::chain_payload::EventKind::Fact,
                event_type: "checkout.completed".into(),
                payload_schema_version: std::num::NonZeroU32::MIN,
            }),
            Some(SystemFeedRole::Input),
        );
        contract.results.push((
            ContractName::new("SinkContract"),
            ContractResultStatusLabel::Passed,
            5,
        ));
        contract.violations.push((
            ContractName::new("TransportContract"),
            ContractViolationCauseLabel::new("seq_divergence"),
            2,
        ));
        contract.reader_seq = Some(55);
        contract.advertised_writer_seq = Some(60);
        let mut dimensionless_contract = CompositeContract::new(
            obzenflow_core::id::CompositeId::new("saga:checkout"),
            "failed",
            peer,
            BoundaryDirection::Outbound,
            None,
            None,
        );
        dimensionless_contract.reader_seq = Some(0);
        snapshot.composite_contracts = vec![contract, dimensionless_contract];

        let view = MetricsReadView {
            app: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = exporter.render(&view).unwrap();
        assert!(output.contains(
            "obzenflow_composite_output_events_total{composite=\"saga:checkout\",output=\"completed\"} 7"
        ));
        assert!(output.contains(
            "obzenflow_composite_input_events_total{composite=\"saga:checkout\",input=\"commands\"} 10"
        ));
        assert!(output
            .contains("obzenflow_composite_member_errors_total{composite=\"saga:checkout\"} 2"));
        for upper_bound in [
            "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30",
            "60", "300",
        ] {
            assert!(output.contains(&format!(
                "obzenflow_composite_boundary_duration_seconds_bucket{{composite=\"saga:checkout\",input=\"commands\",output=\"completed\",le=\"{upper_bound}\"}} 3"
            )));
        }
        assert!(output.contains(
            "obzenflow_composite_boundary_duration_seconds_bucket{composite=\"saga:checkout\",input=\"commands\",output=\"completed\",le=\"+Inf\"} 3"
        ));
        assert!(output.contains(
            "obzenflow_composite_boundary_duration_seconds_count{composite=\"saga:checkout\",input=\"commands\",output=\"completed\"} 3"
        ));
        assert!(output.contains(
            "obzenflow_composite_boundary_duration_seconds_sum{composite=\"saga:checkout\",input=\"commands\",output=\"completed\"} 0.7"
        ));
        assert!(output.contains(
            "obzenflow_composite_boundary_duration_invalid_total{composite=\"saga:checkout\",input=\"commands\",output=\"failed\",reason=\"exit_precedes_entry\"} 1"
        ));
        assert!(output.contains(
            "obzenflow_composite_boundary_duration_invalid_total{composite=\"saga:checkout\",input=\"commands\",output=\"completed\",reason=\"unknown_input\"} 4"
        ));
        assert!(!output.contains("unbounded_user_text"));
        let peer = escape_label(&peer.to_string());
        assert!(output.contains(&format!(
            "obzenflow_composite_contract_results_total{{composite=\"saga:checkout\",input=\"\",output=\"completed\",peer=\"{peer}\",selected_event_type=\"fact/checkout.completed@1\",feed_role=\"input\",contract=\"SinkContract\",status=\"passed\"}} 5"
        )));
        assert!(output.contains(&format!(
            "obzenflow_composite_contract_violations_total{{composite=\"saga:checkout\",input=\"\",output=\"completed\",peer=\"{peer}\",selected_event_type=\"fact/checkout.completed@1\",feed_role=\"input\",contract=\"TransportContract\",cause=\"seq_divergence\"}} 2"
        )));
        assert!(output.contains(&format!(
            "obzenflow_composite_contract_reader_seq{{composite=\"saga:checkout\",input=\"\",output=\"completed\",peer=\"{peer}\",selected_event_type=\"fact/checkout.completed@1\",feed_role=\"input\"}} 55"
        )));
        assert!(output.contains(&format!(
            "obzenflow_composite_contract_advertised_writer_seq{{composite=\"saga:checkout\",input=\"\",output=\"completed\",peer=\"{peer}\",selected_event_type=\"fact/checkout.completed@1\",feed_role=\"input\"}} 60"
        )));
        assert!(output.contains(&format!(
            "obzenflow_composite_contract_reader_seq{{composite=\"saga:checkout\",input=\"\",output=\"failed\",peer=\"{peer}\",selected_event_type=\"\",feed_role=\"\"}} 0"
        )));
        assert!(!output.contains("obzenflow_composite_port_events_total"));
        assert!(!output.contains("entry_port"));
        assert!(!output.contains("obzenflow_composite_events_out_total"));
        assert!(!output.contains("obzenflow_composite_events_in_total"));
        assert!(!output.contains("obzenflow_composite_errors_total"));
        assert!(!output.contains("obzenflow_composite_boundary_latency_ms"));
    }

    struct RenderedJournal {
        output: String,
        series: String,
        info: String,
    }

    fn render_journal(sync: Option<&str>, health: JournalWriteHealth) -> RenderedJournal {
        let flow_id = FlowId::new();
        let stage_id = StageId::new();
        let journal = RunJournal {
            id: obzenflow_core::id::JournalId::new(),
            kind: RunJournalKind::Data,
            stage: Some(obzenflow_core::journal::read::RunStage {
                key: "authorize_payment".into(),
                id: stage_id,
                stage_type: StageType::Transform,
                is_effectful: true,
            }),
        };
        let snapshot = InfraMetricsSnapshot {
            journal_metrics: JournalMetricsSnapshot {
                flow_id: Some(flow_id),
                run_journals: vec![journal.clone()],
                journals: HashMap::from([(journal.id, health)]),
                sync: sync.map(str::to_owned),
                reader_positions: Vec::new(),
            },
            ..InfraMetricsSnapshot::default()
        };
        let view = MetricsReadView {
            infra: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let identity = format!("flow_id=\"{flow_id}\",journal_id=\"{}\"", journal.id);
        RenderedJournal {
            output: PrometheusProjection::new().render(&view).unwrap(),
            info: format!(
                "obzenflow_journal_info{{{identity},kind=\"data\",stage_id=\"{stage_id}\""
            ),
            series: identity,
        }
    }

    #[test]
    fn histogram_with_slow_append_renders_cumulative() {
        let mut buckets = [0; 10];
        buckets[0] = 1;
        buckets[2] = 2;
        let health = JournalWriteHealth {
            committed_records: 7,
            committed_appends: 3,
            failed_appends: 1,
            appended_records: 3,
            append_duration_buckets: buckets,
            append_duration_sum: MetricsDuration::from_millis(6_001),
            ..JournalWriteHealth::default()
        };
        let RenderedJournal { output, series, .. } = render_journal(None, health);
        let name = "obzenflow_journal_append_duration_seconds";
        for (le, count) in [
            ("0.0001", 1),
            ("0.0005", 1),
            ("0.001", 3),
            ("0.005", 3),
            ("0.01", 3),
            ("0.05", 3),
            ("0.1", 3),
            ("0.5", 3),
            ("1", 3),
            ("5", 3),
            ("+Inf", 4),
        ] {
            let line = format!("{name}_bucket{{{series},le=\"{le}\"}} {count}");
            assert!(output.contains(&line), "{line}\n{output}");
        }
        assert!(output.contains(&format!("{name}_count{{{series}}} 4")));
        assert!(output.contains(&format!("{name}_sum{{{series}}} 6.001")));
        assert!(output.contains(&format!(
            "obzenflow_journal_appends_total{{{series},outcome=\"failed\"}} 1"
        )));
        assert!(output.contains(&format!(
            "obzenflow_journal_committed_records{{{series}}} 7"
        )));
        assert!(!output.contains("obzenflow_journal_committed_frame_bytes"));
        for retired in [
            "obzenflow_journal_writes_total",
            "obzenflow_journal_bytes_written_total",
            "obzenflow_journal_throughput_events_per_second",
            "obzenflow_journal_write_duration_seconds",
        ] {
            assert!(!output.contains(retired), "{retired}");
        }
    }

    #[test]
    fn journal_info_absent_sync_omits_label() {
        let RenderedJournal { output, info, .. } =
            render_journal(None, JournalWriteHealth::default());
        assert!(output.contains(&format!("{info}}} 1")), "{info}\n{output}");
        assert!(!output.contains("sync="));
    }

    #[test]
    fn journal_info_configured_sync_renders_token() {
        let RenderedJournal { output, info, .. } =
            render_journal(Some("off"), JournalWriteHealth::default());
        assert!(
            output.contains(&format!("{info},sync=\"off\"}} 1")),
            "{info}\n{output}"
        );
    }

    fn render_positions(positions: Vec<obzenflow_core::metrics::JournalReaderPosition>) -> String {
        let snapshot = InfraMetricsSnapshot {
            journal_metrics: JournalMetricsSnapshot {
                flow_id: Some(FlowId::new()),
                reader_positions: positions,
                ..JournalMetricsSnapshot::default()
            },
            ..InfraMetricsSnapshot::default()
        };
        let view = MetricsReadView {
            infra: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        PrometheusProjection::new().render(&view).unwrap()
    }

    #[test]
    fn reader_positions_unsorted_renders_sorted_series() {
        let mut journals = [
            obzenflow_core::id::JournalId::new(),
            obzenflow_core::id::JournalId::new(),
        ];
        journals.sort();
        let mut readers = [StageId::new(), StageId::new()];
        readers.sort();
        let position =
            |journal_id, reader, position| obzenflow_core::metrics::JournalReaderPosition {
                journal_id,
                reader,
                position,
            };
        let output = render_positions(vec![
            position(journals[1], readers[0], 5),
            position(journals[0], readers[1], 3),
            position(journals[0], readers[0], 7),
        ]);
        let rendered: Vec<String> = output
            .lines()
            .filter(|line| line.starts_with("obzenflow_journal_reader_position{"))
            .map(|line| {
                let journal = line
                    .split("journal_id=\"")
                    .nth(1)
                    .unwrap()
                    .split('"')
                    .next()
                    .unwrap();
                let reader = line
                    .split("reader_stage_id=\"")
                    .nth(1)
                    .unwrap()
                    .split('"')
                    .next()
                    .unwrap();
                let value = line.rsplit(' ').next().unwrap();
                format!("{journal} {reader} {value}")
            })
            .collect();
        assert_eq!(
            rendered,
            [
                format!("{} {} 7", journals[0], readers[0]),
                format!("{} {} 3", journals[0], readers[1]),
                format!("{} {} 5", journals[1], readers[0]),
            ],
            "{output}"
        );
        assert!(output.contains("# TYPE obzenflow_journal_reader_position gauge"));
        assert!(
            output.contains(
                "# HELP obzenflow_journal_reader_position The number of records of the journal \
                 that the reader took. After the reader receives the end of its input, the \
                 series shows the committed records of the journal.\n"
            ),
            "{output}"
        );
    }

    #[test]
    fn reader_positions_empty_omits_family() {
        let output = render_positions(Vec::new());
        assert!(
            !output.contains("obzenflow_journal_reader_position"),
            "{output}"
        );
    }

    #[test]
    fn flow_elapsed_started_run_renders_seconds() {
        let flow_id = FlowId::new();
        let snapshot = InfraMetricsSnapshot {
            journal_metrics: JournalMetricsSnapshot {
                flow_id: Some(flow_id),
                ..JournalMetricsSnapshot::default()
            },
            flow_elapsed_seconds: Some(42.3),
            ..InfraMetricsSnapshot::default()
        };
        let view = MetricsReadView {
            infra: Some(Arc::new(snapshot)),
            ..Default::default()
        };
        let output = PrometheusProjection::new().render(&view).unwrap();
        assert!(
            output.contains(&format!(
                "obzenflow_flow_elapsed_seconds{{flow_id=\"{flow_id}\"}} 42.300\n"
            )),
            "{output}"
        );
    }
}
