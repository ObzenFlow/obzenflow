// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Builder for creating MetricsAggregator with proper FSM lifecycle
//!
//! This builder ensures the metrics aggregator is created and started correctly
//! according to the FSM architecture patterns, returning only a handle for control.

use super::{
    fsm::{MetricsAggregatorContext, MetricsAggregatorEvent, MetricsAggregatorState},
    inputs::MetricsInputs,
    supervisor::MetricsAggregatorSupervisor,
};
use crate::supervised_base::{
    BuilderError, ChannelBuilder, HandleBuilder, StandardHandle, SupervisorBuilder,
    SupervisorTaskBuilder,
};
use obzenflow_core::event::vocabulary::supervisor::METRICS_NAME;
use obzenflow_core::{
    event::SystemEvent,
    journal::Journal,
    metrics::{CompositeBoundary, MetricsSnapshotExporter, StageMetadata},
    StageId, StageKey,
};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

/// Physical histories owned by the metrics supervisor. Lifecycle evidence and
/// export notices are recorded separately; the pipeline observes metrics
/// completion through the supervisor handle.
#[derive(Clone)]
pub struct MetricsJournals {
    pub system_id: obzenflow_core::SystemId,
    pub coordination: Arc<dyn Journal<SystemEvent>>,
    pub export: Arc<dyn Journal<SystemEvent>>,
}

/// Builder for creating a metrics aggregator with proper FSM lifecycle
pub struct MetricsAggregatorBuilder {
    /// Metrics inputs containing stage and system journals
    inputs: MetricsInputs,
    journals: MetricsJournals,

    /// System journal for reporting
    system_journal: Arc<dyn Journal<SystemEvent>>,

    /// Publishes the latest snapshots to the reporting read model.
    metrics_exporter: Arc<dyn MetricsSnapshotExporter>,

    /// Stage metadata for display and categorization
    stage_metadata: HashMap<StageId, StageMetadata>,

    /// Composite boundaries for composite RED projection (FLOWIP-128a B4).
    composite_boundaries: Vec<CompositeBoundary>,

    export_interval: std::time::Duration,
    pipeline_writer: Option<obzenflow_core::event::WriterId>,
    control_units: super::control_fold::SeededUnits,
    composite_members: HashMap<StageId, StageKey>,
    journey_ends: BTreeSet<StageId>,
}

impl MetricsAggregatorBuilder {
    /// Create a new metrics aggregator builder with MetricsInputs
    pub fn new(
        inputs: MetricsInputs,
        system_journal: Arc<dyn Journal<SystemEvent>>,
        journals: MetricsJournals,
        metrics_exporter: Arc<dyn MetricsSnapshotExporter>,
    ) -> Self {
        Self {
            inputs,
            journals,
            system_journal,
            metrics_exporter,
            stage_metadata: HashMap::new(),
            composite_boundaries: Vec::new(),
            pipeline_writer: None,
            export_interval: std::time::Duration::from_millis(
                crate::runtime_config::schema::DEFAULT_OBSERVATION_EXPORT_INTERVAL_MS,
            ),
            control_units: Default::default(),
            composite_members: HashMap::new(),
            journey_ends: BTreeSet::new(),
        }
    }

    pub(crate) fn with_journey_ends(mut self, stages: BTreeSet<StageId>) -> Self {
        self.journey_ends = stages;
        self
    }

    pub(crate) fn with_pipeline_writer(mut self, writer: obzenflow_core::event::WriterId) -> Self {
        self.pipeline_writer = Some(writer);
        self
    }

    pub(crate) fn with_control_units(mut self, units: super::control_fold::SeededUnits) -> Self {
        self.control_units = units;
        self
    }

    pub(crate) fn with_composite_members(mut self, members: HashMap<StageId, StageKey>) -> Self {
        self.composite_members = members;
        self
    }

    /// Bind the flow's resolved runtime configuration.
    pub(crate) fn with_observation_export_interval(
        mut self,
        interval: std::time::Duration,
    ) -> Self {
        self.export_interval = interval;
        self
    }

    /// Set stage metadata for display and categorization
    pub fn with_stage_metadata(mut self, metadata: HashMap<StageId, StageMetadata>) -> Self {
        self.stage_metadata = metadata;
        self
    }

    /// Set composite boundaries for composite RED projection (FLOWIP-128a B4).
    #[doc(hidden)]
    pub fn with_composite_boundaries(mut self, boundaries: Vec<CompositeBoundary>) -> Self {
        self.composite_boundaries = boundaries;
        self
    }
}

#[async_trait::async_trait]
impl SupervisorBuilder for MetricsAggregatorBuilder {
    type Handle = StandardHandle<MetricsAggregatorEvent, MetricsAggregatorState>;
    type Error = BuilderError;

    async fn build(self) -> Result<Self::Handle, Self::Error> {
        self.prepare().await?.start()
    }
}

/// Prepared journal inputs, with no live child and no published readiness.
pub(crate) struct PreparedMetricsAggregator {
    context: MetricsAggregatorContext,
    system_journal: Arc<dyn Journal<SystemEvent>>,
    system_id: obzenflow_core::id::SystemId,
}

impl MetricsAggregatorBuilder {
    pub(crate) async fn prepare(self) -> Result<PreparedMetricsAggregator, BuilderError> {
        // Create system ID for metrics aggregator
        let system_id = self.journals.system_id;

        // Create metrics context with all mutable state
        let mut metrics_context = MetricsAggregatorContext::new(
            self.inputs.clone(),
            self.system_journal.clone(),
            self.journals.clone(),
            self.metrics_exporter,
            self.export_interval,
            self.stage_metadata,
            self.composite_boundaries,
        )
        .await
        .map_err(BuilderError::Other)?;

        metrics_context.pipeline_writer = self.pipeline_writer;
        let stages: Vec<StageId> = metrics_context.stage_metadata.keys().copied().collect();
        metrics_context
            .metrics_store
            .seed_populations(stages, &self.journey_ends);
        metrics_context
            .metrics_store
            .seed_control_units(self.control_units);
        metrics_context.metrics_store.composite_members = self.composite_members;

        Ok(PreparedMetricsAggregator {
            context: metrics_context,
            system_journal: self.journals.coordination,
            system_id,
        })
    }
}

impl PreparedMetricsAggregator {
    pub(crate) fn writer_id(&self) -> obzenflow_core::event::WriterId {
        self.system_id.into()
    }

    /// The caller authorises the child's lifetime. Preparation creates no
    /// journal readers; owned tail tasks start inside the supervisor.
    pub(crate) fn start(self) -> Result<super::MetricsHandle, BuilderError> {
        let Self {
            context: metrics_context,
            system_journal,
            system_id,
        } = self;

        let (event_sender, event_receiver, state_watcher) =
            ChannelBuilder::<MetricsAggregatorEvent, MetricsAggregatorState>::new()
                .with_event_buffer(10) // Small buffer, rarely used
                .build(MetricsAggregatorState::Created);

        // Create supervisor (private struct)
        let supervisor = MetricsAggregatorSupervisor {
            name: METRICS_NAME.to_string(),
            system_journal,
            system_id,
            control: event_receiver.into(),
            readers: None,
            final_refresh: None,
            state_watcher: state_watcher.clone(),
            last_state: Some(MetricsAggregatorState::Created),
        };

        // Spawn the supervisor task
        let supervisor_task =
            SupervisorTaskBuilder::<MetricsAggregatorSupervisor>::new(METRICS_NAME)
                .spawn_self_supervised(
                    supervisor,
                    MetricsAggregatorState::Created,
                    metrics_context,
                );

        // Build and return the standard handle
        HandleBuilder::new()
            .with_event_sender(event_sender)
            .with_state_watcher(state_watcher)
            .with_supervisor_task(supervisor_task)
            .build_standard()
            .map_err(|e| BuilderError::Other(e.to_string()))
    }
}
