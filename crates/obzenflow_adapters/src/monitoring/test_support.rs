// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::projections::PrometheusProjection;
use super::read_model::MetricsReadModel;
use crate::middleware::control::ControlPolicyTelemetryRegistry;
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::payloads::execution_payload::ControlSurface;
use obzenflow_core::metrics::{AppMetricsSnapshot, MetricsSnapshotExporter, StageMetadata};
use obzenflow_core::{FlowId, StageId};
use std::sync::Arc;

pub(crate) const FLOW: &str = "control_flow";

pub(crate) fn flow_app(flow_id: FlowId, stages: &[(StageId, &str)]) -> AppMetricsSnapshot {
    let mut app = AppMetricsSnapshot::default();
    for (stage_id, name) in stages {
        app.stage_metadata.insert(
            *stage_id,
            StageMetadata {
                name: (*name).to_string(),
                flow_name: FLOW.to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_id: Some(flow_id),
            },
        );
    }
    app
}

pub(crate) fn scrape(
    registry: Option<&Arc<ControlPolicyTelemetryRegistry>>,
    app: AppMetricsSnapshot,
) -> String {
    let model = registry.map_or_else(MetricsReadModel::default, |registry| {
        MetricsReadModel::with_control_policy_telemetry(registry.clone())
    });
    model.publish_app_snapshot(app);
    PrometheusProjection::new()
        .render(&model.snapshot())
        .expect("the projection renders")
}

pub(crate) fn series<'a>(output: &'a str, family: &str) -> Vec<&'a str> {
    let prefix = format!("{family}{{");
    output
        .lines()
        .filter(|line| line.starts_with(&prefix))
        .collect()
}

pub(crate) fn unit_labels(
    flow_id: FlowId,
    stage: &str,
    stage_id: Option<StageId>,
    surface: &ControlSurface,
) -> String {
    let stage_id = stage_id
        .map(|stage_id| format!(",stage_id=\"{stage_id}\""))
        .unwrap_or_default();
    format!(
        "flow=\"{FLOW}\",flow_id=\"{flow_id}\",stage=\"{stage}\"{stage_id},surface=\"{}\",effect_type=\"{}\"",
        surface.label(),
        surface.effect_type_label()
    )
}

pub(crate) fn value(line: &str) -> f64 {
    line.rsplit(' ')
        .next()
        .and_then(|value| value.parse().ok())
        .expect("a series line ends with its value")
}
