// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Pipeline builder pattern for creating supervisors with proper FSM lifecycle
//!
//! This builder ensures supervisors are created and started correctly according
//! to the FSM architecture patterns, returning only a FlowHandle for control.

use super::{
    fsm::{PipelineContext, PipelineFsmEvent, PipelineFsmState},
    handle::{FlowHandle, FlowHandleExtras, RunJournals},
    metrics::prepare_metrics,
    supervisor::PipelineSupervisor,
    PipelineState,
};
use crate::metrics::observations::ObservationRegistry;
use crate::{
    backpressure::BackpressureRegistry,
    feed_plan::{FeedKey, FeedPlan},
    id_conversions::StageIdExt,
    messaging::ReaderPositions,
    stages::common::stage_handle::BoxedStageHandle,
    stages::LivenessSnapshots,
    supervised_base::{BuilderError, ChannelBuilder, HandleBuilder, SupervisorTaskBuilder},
};
use obzenflow_core::event::observability::{NoObservations, ObservationRecorder};
use obzenflow_core::event::vocabulary::supervisor::PIPELINE_NAME;
use obzenflow_core::event::{ChainEvent, SystemEvent, WriterId};
use obzenflow_core::id::{FlowId, SystemId};
use obzenflow_core::journal::factory::RunSubstrateState;
use obzenflow_core::journal::read::{RunJournal, RunJournalKind, RunStage};
use obzenflow_core::journal::Journal;
use obzenflow_core::metrics::MetricsSnapshotExporter;
use obzenflow_core::{StageId, TransportContract};
use obzenflow_topology::Topology;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

type StageJournalList = Vec<(StageId, Arc<dyn Journal<ChainEvent>>)>;

fn run_journals(
    flow_id: FlowId,
    system_journal: &Arc<dyn Journal<SystemEvent>>,
    metrics_journals: Option<&crate::metrics::builder::MetricsJournals>,
    stage_journals: [(RunJournalKind, &StageJournalList); 2],
    stages: &[RunStage],
) -> RunJournals {
    let system = |kind, journal: &Arc<dyn Journal<SystemEvent>>| {
        let role = RunJournal {
            id: *journal.id(),
            kind,
            stage: None,
        };
        (role, journal.clone())
    };
    let mut system_journals = vec![system(RunJournalKind::System, system_journal)];
    if let Some(metrics) = metrics_journals {
        system_journals.push(system(
            RunJournalKind::MetricsCoordination,
            &metrics.coordination,
        ));
        system_journals.push(system(RunJournalKind::MetricsExport, &metrics.export));
    }
    let stage_journals = stage_journals
        .into_iter()
        .flat_map(|(kind, journals)| {
            journals.iter().map(move |(stage_id, journal)| {
                let role = RunJournal {
                    id: *journal.id(),
                    kind,
                    stage: stages.iter().find(|stage| stage.id == *stage_id).cloned(),
                };
                (role, journal.clone())
            })
        })
        .collect();
    RunJournals {
        flow_id,
        stage_journals,
        system_journals,
    }
}

fn derive_expected_contract_keys(topology: &Topology, feed_plan: &FeedPlan) -> HashSet<FeedKey> {
    let mut keys: HashSet<FeedKey> = feed_plan
        .all_feeds()
        .iter()
        .map(|feed| feed.key.clone())
        .collect();

    for edge in topology.edges() {
        let upstream = StageId::from_topology_id(edge.from);
        let downstream = StageId::from_topology_id(edge.to);
        if keys
            .iter()
            .any(|key| key.matches_stage_pair(upstream, downstream))
        {
            continue;
        }
        keys.insert(FeedKey::legacy_stage_pair(upstream, downstream));
    }

    keys
}

fn derive_contract_attachments(
    topology: &Topology,
    feed_plan: &FeedPlan,
    mut attachments: HashMap<(StageId, StageId), Vec<String>>,
) -> HashMap<(StageId, StageId), Vec<String>> {
    let stage_pairs: HashSet<(StageId, StageId)> =
        derive_expected_contract_keys(topology, feed_plan)
            .iter()
            .map(|key| (key.upstream_stage, key.downstream_stage))
            .collect();

    for (upstream, downstream) in &stage_pairs {
        let entry = attachments.entry((*upstream, *downstream)).or_default();
        if !entry.iter().any(|n| n == TransportContract::NAME) {
            entry.push(TransportContract::NAME.to_string());
        }
    }
    attachments
}

/// Builder for creating a pipeline with proper FSM lifecycle
pub struct PipelineBuilder {
    pipeline_system_id: SystemId,
    topology: Arc<Topology>,
    system_journal: Arc<dyn Journal<SystemEvent>>,
    flow_id: FlowId,
    stages: Vec<BoxedStageHandle>,
    sources: Vec<BoxedStageHandle>,
    metrics_exporter: Option<Arc<dyn MetricsSnapshotExporter>>,
    metrics_journals: Option<crate::metrics::builder::MetricsJournals>,
    stage_journals: Option<StageJournalList>,
    error_journals: Option<StageJournalList>,
    run_stages: Vec<RunStage>,
    flow_name: Option<String>,
    contract_attachments: Option<HashMap<(StageId, StageId), Vec<String>>>,
    backpressure_registry: Option<Arc<BackpressureRegistry>>,
    liveness_snapshots: Option<LivenessSnapshots>,
    reader_positions: Option<ReaderPositions>,
    observations: Arc<ObservationRegistry>,
    host_observations: Arc<dyn ObservationRecorder>,
    feed_plan: FeedPlan,
    run_substrate: Option<RunSubstrateState>,
    flow_effective_config: Option<Arc<crate::runtime_config::FlowEffectiveConfig>>,
    runtime_execution: Option<crate::execution::RuntimeExecution>,
    archive_flow_evidence: obzenflow_core::journal::archive_actions::FlowEvidence,
}

impl PipelineBuilder {
    pub fn with_metrics_journals(
        mut self,
        journals: crate::metrics::builder::MetricsJournals,
    ) -> Self {
        self.metrics_journals = Some(journals);
        self
    }

    /// Use the identity allocated by the composition root for the run manifest.
    pub fn with_pipeline_system_id(mut self, system_id: SystemId) -> Self {
        self.pipeline_system_id = system_id;
        self
    }

    pub fn with_runtime_execution(mut self, execution: crate::execution::RuntimeExecution) -> Self {
        self.runtime_execution = Some(execution);
        self
    }

    pub fn with_observations(
        mut self,
        observations: Arc<ObservationRegistry>,
        host: Arc<dyn ObservationRecorder>,
    ) -> Self {
        self.observations = observations;
        self.host_observations = host;
        self
    }

    /// Create a new pipeline builder
    pub fn new(
        topology: Arc<Topology>,
        system_journal: Arc<dyn Journal<SystemEvent>>,
        flow_id: FlowId,
    ) -> Self {
        Self {
            pipeline_system_id: match system_journal.owner() {
                Some(obzenflow_core::JournalOwner::System { system_id }) => *system_id,
                _ => SystemId::new(),
            },
            topology,
            system_journal,
            flow_id,
            stages: Vec::new(),
            sources: Vec::new(),
            metrics_exporter: None,
            metrics_journals: None,
            stage_journals: None,
            error_journals: None,
            run_stages: Vec::new(),
            flow_name: None,
            contract_attachments: None,
            backpressure_registry: None,
            liveness_snapshots: None,
            reader_positions: None,
            observations: Arc::new(ObservationRegistry::default()),
            host_observations: Arc::new(NoObservations),
            feed_plan: FeedPlan::default(),
            run_substrate: None,
            flow_effective_config: None,
            runtime_execution: None,
            archive_flow_evidence: Default::default(),
        }
    }

    /// Attach the facts the flow builder derived from this flow.
    pub fn with_archive_flow_evidence(
        mut self,
        evidence: obzenflow_core::journal::archive_actions::FlowEvidence,
    ) -> Self {
        self.archive_flow_evidence = evidence;
        self
    }

    /// Attach the selected run substrate (FLOWIP-120u). The DSL always sets
    /// this; a builder used directly defaults to `Ephemeral` at build.
    pub fn with_run_substrate(mut self, run_substrate: RunSubstrateState) -> Self {
        self.run_substrate = Some(run_substrate);
        self
    }

    /// Attach the build-resolved effective config (FLOWIP-010), carried out
    /// through the flow handle for the host's read surface.
    pub fn with_flow_effective_config(
        mut self,
        config: Arc<crate::runtime_config::FlowEffectiveConfig>,
    ) -> Self {
        self.flow_effective_config = Some(config);
        self
    }

    /// Add stages to the pipeline
    pub fn with_stages(mut self, stages: Vec<BoxedStageHandle>) -> Self {
        self.stages = stages;
        self
    }

    /// Add source stages to the pipeline
    pub fn with_sources(mut self, sources: Vec<BoxedStageHandle>) -> Self {
        self.sources = sources;
        self
    }

    /// Inject the run-owned destination for application observations.
    pub fn with_metrics_exporter(mut self, exporter: Arc<dyn MetricsSnapshotExporter>) -> Self {
        self.metrics_exporter = Some(exporter);
        self
    }

    /// Add stage journals for metrics aggregator
    pub fn with_stage_journals(mut self, journals: StageJournalList) -> Self {
        self.stage_journals = Some(journals);
        self
    }

    /// Add error journals for error sink
    pub fn with_error_journals(mut self, journals: StageJournalList) -> Self {
        self.error_journals = Some(journals);
        self
    }

    /// `PipelineBuilder::with_run_stages` attaches the key, the type and the
    /// effectful flag of each stage. The journal inventory of the run gives
    /// these values to the data and error journals of each stage.
    pub fn with_run_stages(mut self, stages: Vec<RunStage>) -> Self {
        self.run_stages = stages;
        self
    }

    /// Set the user-specified flow name from the flow! macro
    pub fn with_flow_name(mut self, name: impl Into<String>) -> Self {
        self.flow_name = Some(name.into());
        self
    }

    /// Attach structural contract names per edge (for topology observability).
    ///
    /// Note: as of FLOWIP-114b, stage typing, join metadata, subgraph
    /// membership, and middleware configuration are baked into the
    /// canonical `Topology` at flow build time, so they are no longer
    /// threaded through `PipelineBuilder` as side maps. Contracts remain a
    /// side map because they are derived in `PipelineBuilder::build` from
    /// the topology shape and are not yet baked into the canonical
    /// `Topology`.
    pub fn with_contract_attachments(
        mut self,
        attachments: HashMap<(StageId, StageId), Vec<String>>,
    ) -> Self {
        self.contract_attachments = Some(attachments);
        self
    }

    /// Provide the flow-scoped backpressure registry for observability (FLOWIP-086k).
    pub fn with_backpressure_registry(mut self, registry: Arc<BackpressureRegistry>) -> Self {
        self.backpressure_registry = Some(registry);
        self
    }

    /// Add flow-scoped stage liveness snapshots for continuous heartbeat metrics (FLOWIP-063e).
    pub fn with_liveness_snapshots(mut self, snapshots: LivenessSnapshots) -> Self {
        self.liveness_snapshots = Some(snapshots);
        self
    }

    /// `PipelineBuilder::with_reader_positions` adds the positions of the
    /// subscription readers of the flow. The metrics read the position of each
    /// reader from them.
    pub fn with_reader_positions(mut self, positions: ReaderPositions) -> Self {
        self.reader_positions = Some(positions);
        self
    }

    /// Add flow-scoped logical feed metadata for contract gating (FLOWIP-120b).
    pub fn with_feed_plan(mut self, feed_plan: FeedPlan) -> Self {
        self.feed_plan = feed_plan;
        self
    }
}

impl PipelineBuilder {
    /// Build and start the pipeline, returning a FlowHandle
    pub async fn build(self) -> Result<FlowHandle, BuilderError> {
        // FD preflight for disk journals runs at the factory seam via
        // FlowJournalFactory::resource_preflight (FLOWIP-086n, moved by
        // FLOWIP-120u), before any journal is created.

        // ErrorSink will be automatically created by the flow DSL
        // similar to how MetricsAggregator is created

        // Prepare stage supervisors map
        let mut stage_map = HashMap::new();
        for stage in self.stages {
            let stage_id = stage.stage_id();
            stage_map.insert(
                stage_id,
                Arc::<dyn crate::stages::common::stage_handle::StageHandle>::from(stage),
            );
        }

        // Prepare source supervisors map
        let mut source_map = HashMap::new();
        for source in self.sources {
            let stage_id = source.stage_id();
            source_map.insert(
                stage_id,
                Arc::<dyn crate::stages::common::stage_handle::StageHandle>::from(source),
            );
        }

        // Create pipeline context with all mutable state
        let system_id = self.pipeline_system_id;

        // DEBUG: Print topology information
        tracing::debug!("=== TOPOLOGY DEBUG ===");
        let stages: Vec<_> = self.topology.stages().collect();
        tracing::debug!("Topology stages count: {}", stages.len());
        for stage in stages {
            let upstreams = self.topology.upstream_stages(stage.id);
            let downstreams = self.topology.downstream_stages(stage.id);
            tracing::debug!(
                "Stage '{}' (id={:?}): upstreams={:?}, downstreams={:?}",
                stage.name,
                stage.id,
                upstreams,
                downstreams
            );
        }
        tracing::debug!("=== END TOPOLOGY DEBUG ===");

        let contract_attachments_map = derive_contract_attachments(
            &self.topology,
            &self.feed_plan,
            self.contract_attachments.unwrap_or_default(),
        );

        // Prefer the user-provided flow name (from `flow!`); fall back to a stable default.
        let flow_name = self
            .flow_name
            .clone()
            .unwrap_or_else(|| "unnamed_flow".to_string());

        // Retain the existing stage teardown handles for emergency cleanup if
        // the pipeline supervisor itself must be aborted during publication.
        let stage_cleanup: Vec<_> = stage_map
            .values()
            .chain(source_map.values())
            .cloned()
            .collect();
        let reconstruction = self
            .runtime_execution
            .as_ref()
            .and_then(|execution| execution.resume_control())
            .map(|control| {
                let (observer, crossings) = tokio::sync::mpsc::unbounded_channel();
                control.observe_crossings(observer);
                super::fsm::ReconstructionProgress {
                    pending: stage_map.keys().chain(source_map.keys()).copied().collect(),
                    crossings,
                }
            });
        let catch_up = self.runtime_execution.as_ref().and_then(|execution| {
            let mut checked: Vec<_> = stage_map
                .iter()
                .chain(source_map.iter())
                .filter(|(stage, _)| {
                    execution.input_end_check(**stage) == crate::execution::InputEndCheck::Settled
                })
                .map(|(stage, handle)| {
                    (
                        obzenflow_core::id::StageKey::from(handle.stage_name()),
                        *stage,
                    )
                })
                .collect();
            checked.sort();
            (!checked.is_empty()).then(|| super::fsm::SinkCatchUp::Pending {
                pending: checked.iter().map(|(_, stage)| *stage).collect(),
                stages: checked.into_iter().map(|(key, _)| key).collect(),
                held: Default::default(),
            })
        });
        let run_clock = super::RunClock::default();
        let mut pipeline_context = PipelineContext {
            system_id,
            topology: self.topology.clone(),
            flow_name: flow_name.clone(),
            flow_id: self.flow_id,
            system_journal: self.system_journal.clone(),
            stage_supervisors: stage_map,
            source_supervisors: source_map,
            completed_stages: Default::default(),
            reconstruction,
            catch_up,
            outstanding_milestones: Default::default(),
            outstanding_children: Default::default(),
            cleanup_deadline: None,
            metrics_deadline: None,
            stage_data_journals: self.stage_journals.unwrap_or_default(),
            stage_error_journals: self.error_journals.unwrap_or_default(),
            backpressure_registry: self.backpressure_registry.clone(),
            observations: self.observations.clone(),
            runtime_execution: self.runtime_execution.clone(),
            observation_export_interval: self
                .flow_effective_config
                .as_ref()
                .map(|config| config.observation_export_interval())
                .unwrap_or_else(|| {
                    std::time::Duration::from_millis(
                        crate::runtime_config::schema::DEFAULT_OBSERVATION_EXPORT_INTERVAL_MS,
                    )
                }),
            metrics_exporter: self.metrics_exporter.clone(),
            journey_ends: self
                .run_stages
                .iter()
                .filter(|stage| {
                    use obzenflow_core::event::context::StageType;
                    stage.stage_type == StageType::Sink
                        || (stage.stage_type == StageType::Stateful && !stage.is_effectful)
                })
                .map(|stage| stage.id)
                .collect(),
            metrics_journals: self.metrics_journals.clone(),
            resources: Default::default(),
            stage_lifecycle_metrics: HashMap::new(),
            run_clock: run_clock.clone(),
            stop_intent: Default::default(),
            termination: Default::default(),
            metrics_drain_timeout_ms: self
                .flow_effective_config
                .as_ref()
                .map(|cfg| cfg.metrics_drain_timeout_ms())
                .unwrap_or(5_000),
        };

        // Establish context Drop ownership before the first fallible await.
        // A returned failure joins supplied stages; dropping this build future
        // requests cancellation through that same context fallback.
        let preparation = async {
            pipeline_context.resources.prepared_metrics =
                prepare_metrics(&pipeline_context).await?;
            Ok::<(), BuilderError>(())
        }
        .await;
        if let Err(error) = preparation {
            for handle in &stage_cleanup {
                handle.request_abort();
            }
            for handle in &stage_cleanup {
                if let Err(join_error) = handle.abort_and_join().await {
                    tracing::error!(%join_error, "Stage failed during pipeline construction cleanup");
                }
            }
            return Err(error);
        }
        let stage_journals = pipeline_context
            .stage_data_journals
            .iter()
            .map(|(stage, journal)| (*stage, journal.clone()))
            .collect();
        let mut system_journals = vec![self.system_journal.clone()];
        if let Some(metrics) = &pipeline_context.metrics_journals {
            system_journals.push(metrics.coordination.clone());
            system_journals.push(metrics.export.clone());
        }
        let run_journals = run_journals(
            self.flow_id,
            &self.system_journal,
            pipeline_context.metrics_journals.as_ref(),
            [
                (RunJournalKind::Data, &pipeline_context.stage_data_journals),
                (
                    RunJournalKind::Error,
                    &pipeline_context.stage_error_journals,
                ),
            ],
            &self.run_stages,
        );
        let published_outcome = pipeline_context.termination.published.clone();
        let metrics = pipeline_context.resources.metrics.clone();
        let operational_failure = pipeline_context.resources.failure.clone();
        let publications = pipeline_context.resources.publications.clone();
        let (event_sender, event_receiver, state_watcher) =
            ChannelBuilder::<PipelineFsmEvent, PipelineState>::new().build(PipelineState::Created);
        let supervisor = PipelineSupervisor::new(
            system_id,
            event_receiver,
            state_watcher.clone(),
            operational_failure.clone(),
        );
        let supervisor_task = SupervisorTaskBuilder::new(PIPELINE_NAME)
            .with_publications(publications.clone())
            .spawn_self_supervised(supervisor, PipelineFsmState::Created, pipeline_context);

        // Build the standard handle first
        let standard_handle = HandleBuilder::new()
            .with_event_sender(event_sender)
            .with_state_watcher(state_watcher)
            .with_supervisor_task(supervisor_task)
            .build_standard()
            .map_err(|e| BuilderError::Other(e.to_string()))?;

        // Wrap it in FlowHandle with pipeline-specific extras.
        // Clone topology for the handle (topology is Arc, so this is cheap);
        // it already carries the FLOWIP-114b annotation fields (typing,
        // join_metadata, middleware, subgraph membership, subgraph
        // registry).
        let topology = Some(self.topology.clone());
        let contract_attachments = Some(
            Arc::new(contract_attachments_map) as Arc<HashMap<(StageId, StageId), Vec<String>>>
        );

        Ok(FlowHandle::new(
            standard_handle,
            FlowHandleExtras {
                stage_cleanup,
                metrics,
                operational_failure,
                published_outcome,
                topology,
                flow_name,
                contract_attachments,
                system_journal: Some(self.system_journal.clone()),
                stage_journals,
                system_journals,
                run_journals,
                metrics_journals: self.metrics_journals.clone(),
                ingress_evidence: Some(super::ingress::IngressEvidenceWriter {
                    journal: self.system_journal.clone(),
                    owner: publications,
                    writer: system_id.into(),
                }),
                source_phases: self
                    .runtime_execution
                    .as_ref()
                    .map(crate::execution::RuntimeExecution::source_phases),
                reproduced_transition: self.runtime_execution.as_ref().map_or(
                    crate::execution::ReproducedTransition::Skip,
                    crate::execution::RuntimeExecution::reproduced_transition,
                ),
                pipeline_writer_id: WriterId::from(system_id),
                observations: self.observations.clone(),
                host_observations: self.host_observations.clone(),
                liveness_snapshots: self.liveness_snapshots.clone(),
                reader_positions: self.reader_positions.clone(),
                run_clock,
                run_substrate: self
                    .run_substrate
                    .clone()
                    .unwrap_or(RunSubstrateState::Ephemeral),
                flow_effective_config: self.flow_effective_config.clone(),
                archive_flow_evidence: self.archive_flow_evidence.clone(),
                feed_plan: self.feed_plan.clone(),
            },
        ))
    }
}

#[cfg(any(test, feature = "test-support"))]
#[path = "tests/builder.rs"]
pub(crate) mod tests;
