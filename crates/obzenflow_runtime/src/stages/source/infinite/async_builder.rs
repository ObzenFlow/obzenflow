// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Builder for async infinite source stages

use super::async_supervisor::AsyncInfiniteSourceSupervisor;
use super::config::InfiniteSourceConfig;
use super::fsm::{InfiniteSourceContext, InfiniteSourceContextInit, InfiniteSourceState};
use super::handle::InfiniteSourceHandle;
use crate::metrics::instrumentation::StageInstrumentation;
use crate::stages::common::handlers::source::prepared::AdmittedSource;
use crate::stages::common::handlers::UnifiedAsyncInfiniteSourceHandler;
use crate::stages::common::heartbeat::{spawn_heartbeat, HeartbeatConfig, HeartbeatState};
use crate::stages::observer::{ObserverTarget, StageObserverBundle};
use crate::stages::resources_builder::StageResources;
use crate::stages::source::replay_lifecycle::ReplayCompletionGuard;
use crate::stages::source::strategies::{CompletionGate, JonestownSourceStrategy};
use crate::supervised_base::idle_backoff::IdleBackoff;
use crate::supervised_base::{
    BuilderError, ChannelBuilder, HandleBuilder, SupervisorBuilder, SupervisorTaskBuilder,
};
use obzenflow_core::WriterId;
use std::sync::Arc;
use std::time::Duration;

/// Builder for creating async infinite source stages.
pub struct AsyncInfiniteSourceBuilder<H: UnifiedAsyncInfiniteSourceHandler + Send + Sync + 'static>
{
    source: AdmittedSource<H>,
    config: InfiniteSourceConfig,
    resources: StageResources,
    instrumentation: Option<Arc<StageInstrumentation>>,
}

impl<H: UnifiedAsyncInfiniteSourceHandler + Send + Sync + 'static> AsyncInfiniteSourceBuilder<H> {
    pub fn new(
        source: AdmittedSource<H>,
        config: InfiniteSourceConfig,
        resources: StageResources,
    ) -> Self {
        Self {
            source,
            config,
            resources,
            instrumentation: None,
        }
    }

    pub fn with_instrumentation(mut self, instrumentation: Arc<StageInstrumentation>) -> Self {
        self.instrumentation = Some(instrumentation);
        self
    }

    pub fn with_control_strategy(mut self, strategy: Arc<dyn CompletionGate>) -> Self {
        self.config.control_strategy = Some(strategy);
        self
    }
}

#[async_trait::async_trait]
impl<H: UnifiedAsyncInfiniteSourceHandler + Send + Sync + 'static> SupervisorBuilder
    for AsyncInfiniteSourceBuilder<H>
{
    type Handle = InfiniteSourceHandle<H>;
    type Error = BuilderError;

    async fn build(self) -> Result<Self::Handle, Self::Error> {
        let observers = StageObserverBundle::compose_checked(
            &self.config.stage_name,
            ObserverTarget::InfiniteSource,
            self.config.observer_bindings,
        )?;

        let (event_sender, event_receiver, state_watcher) =
            ChannelBuilder::new().build(InfiniteSourceState::<H>::Created);

        let control_strategy = self
            .config
            .control_strategy
            .unwrap_or_else(|| Arc::new(JonestownSourceStrategy));

        let instrumentation = self
            .instrumentation
            .unwrap_or_else(|| Arc::new(StageInstrumentation::new()));
        instrumentation.bind_observations(
            self.resources.flow_id,
            WriterId::from(self.config.stage_id),
            &self.resources.runtime_execution,
        );

        if let Some(boundary) = &self.config.source_boundary {
            boundary.install_observation_recorder(instrumentation.observation_recorder());
        }
        if let Some(boundary) = self
            .source
            .hosted_ingress_slot()
            .and_then(|slot| slot.filled().and_then(|filled| filled.boundary.clone()))
        {
            boundary.install_observation_recorder(instrumentation.observation_recorder());
        }
        let publications = crate::supervised_base::publication::PublicationScope::new();
        let heartbeat_config = HeartbeatConfig::default();
        let heartbeat = if self
            .resources
            .runtime_execution
            .heartbeat_policy_for(self.config.stage_id)
            == crate::execution::HeartbeatExecutionPolicy::Suppressed
            || !heartbeat_config.enabled
        {
            None
        } else {
            Some(publications.enter_sync(|| {
                spawn_heartbeat(
                    self.config.stage_id,
                    self.config.stage_name.clone(),
                    instrumentation.clone(),
                    self.resources.liveness_snapshots.clone(),
                    HeartbeatState::new(Vec::new()),
                    heartbeat_config,
                    self.resources.runtime_execution.clone(),
                )
            }))
        };
        let heartbeat_state = heartbeat.as_ref().map(|heartbeat| heartbeat.state.clone());
        let context = InfiniteSourceContext::<H>::new(InfiniteSourceContextInit {
            stage_id: self.config.stage_id,
            stage_name: self.config.stage_name.clone(),
            observers,
            flow_name: self.config.flow_name.clone(),
            flow_id: self.resources.flow_id,
            data_journal: self.resources.data_journal.clone(),
            error_journal: self.resources.error_journal.clone(),
            runtime_execution: self.resources.runtime_execution.clone(),
            bus: self.resources.message_bus.clone(),
            instrumentation,
            control_strategy,
            backpressure_writer: self.resources.backpressure_writer.clone(),
            output_contract: self.resources.output_contract.clone(),
            heartbeat,
        });

        // Ensure the handler (and any wrappers) receive the stage writer id before running (FLOWIP-081d).
        let handler = self.source.handler;
        let idle_cap = handler.idle_backoff_cap();
        let kind = handler.supervisor_kind();

        let reads = crate::stages::common::handlers::source::read::read_stage(
            &self.resources,
            context.instrumentation.clone(),
            heartbeat_state,
        )
        .await
        .map_err(|error| BuilderError::Other(error.to_string()))?;
        let supervisor = AsyncInfiniteSourceSupervisor {
            reads,
            kind,
            name: self.config.stage_name.clone(),
            handler: Some(handler),
            data_journal: self.resources.data_journal.clone(),
            flow_context: self.resources.flow_context.clone(),
            stage_id: self.config.stage_id,
            continuation: self.source.continuation,
            registered: Default::default(),
            idle_backoff: IdleBackoff::exponential_with_cap(Duration::from_millis(1), idle_cap),
            pending_idle_delay: None,
            external_events: event_receiver.into(),
            state_watcher: state_watcher.clone(),
            last_state: None,
            replay_started_at: None,
            replay_completion: ReplayCompletionGuard::default(),
            source_boundary: self.config.source_boundary,
            pending_boundary_begin_drain: false,
            pending_failure: None,
        };

        let supervisor_name = format!("async_infinite_source_{}", self.config.stage_name);
        let task = SupervisorTaskBuilder::new(&supervisor_name)
            .with_publications(publications)
            .spawn_handler_supervised(supervisor, InfiniteSourceState::<H>::Created, context);

        HandleBuilder::new()
            .with_event_sender(event_sender)
            .with_state_watcher(state_watcher)
            .with_supervisor_task(task)
            .build_standard()
            .map_err(|e| BuilderError::Other(e.to_string()))
    }
}
