// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Builder for transform stages
//!
//! One builder serves every transform shape (FLOWIP-120c H3): sync handlers
//! arrive through the `TransformHandler` blanket impl of
//! `UnifiedTransformHandler`, and effectful handlers through
//! `EffectfulTransformHandlerAdapter`.

use std::collections::HashSet;
use std::sync::Arc;

use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::WriterId;

use crate::metrics::instrumentation::StageInstrumentation;
use crate::stages::common::control_strategies::{JonestownSignalStrategy, SignalGate};
use crate::stages::common::cycle_guard::CycleGuard;
use crate::stages::common::handlers::transform::traits::UnifiedTransformHandler;
use crate::stages::common::heartbeat::{spawn_heartbeat, HeartbeatConfig, HeartbeatState};
use crate::stages::common::supervision::catch_up::CatchUpHandle;
use crate::stages::common::supervision::flow_context_factory::make_flow_context;
use crate::stages::observer::{ObserverTarget, StageObserverBundle};
use crate::stages::resources_builder::StageResources;
use crate::supervised_base::{
    BuilderError, ChannelBuilder, HandleBuilder, HandlerSupervisedWithExternalEvents,
    SupervisorBuilder, SupervisorTaskBuilder,
};

use super::config::TransformConfig;
use super::fsm::{TransformContext, TransformResources, TransformState};
use super::handle::TransformHandle;
use super::supervisor::TransformSupervisor;

/// Builder for creating transform stages
pub struct TransformBuilder<
    H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
> {
    handler: H,
    config: TransformConfig,
    resources: StageResources,
    instrumentation: Option<Arc<StageInstrumentation>>,
    heartbeat_config: HeartbeatConfig,
}

impl<H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static>
    TransformBuilder<H>
{
    /// Create a new transform builder with StageResources
    pub fn new(handler: H, config: TransformConfig, resources: StageResources) -> Self {
        Self {
            handler,
            config,
            resources,
            instrumentation: None,
            heartbeat_config: HeartbeatConfig::default(),
        }
    }

    /// Set the instrumentation for this transform
    pub fn with_instrumentation(mut self, instrumentation: Arc<StageInstrumentation>) -> Self {
        self.instrumentation = Some(instrumentation);
        self
    }

    /// Set a custom control strategy (defaults to JonestownSignalStrategy)
    pub fn with_control_strategy(mut self, strategy: Arc<dyn SignalGate>) -> Self {
        self.config.control_strategy = Some(strategy);
        self
    }

    pub fn with_heartbeat(mut self, heartbeat_config: HeartbeatConfig) -> Self {
        self.heartbeat_config = heartbeat_config;
        self
    }
}

#[async_trait::async_trait]
impl<H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static> SupervisorBuilder
    for TransformBuilder<H>
{
    type Handle = TransformHandle<H>;
    type Error = BuilderError;

    async fn build(self) -> Result<Self::Handle, Self::Error> {
        let observers = StageObserverBundle::compose_checked(
            &self.config.stage_name,
            ObserverTarget::Transform {
                effects: &self.resources.effect_declarations,
            },
            self.config.observer_bindings,
        )?;

        // Create channels for supervisor communication
        let (event_sender, event_receiver, state_watcher) =
            ChannelBuilder::new().build(TransformState::<H>::Created);

        // Use provided strategy or default to JonestownSignalStrategy
        let control_strategy = self
            .config
            .control_strategy
            .unwrap_or_else(|| Arc::new(JonestownSignalStrategy));

        // Create instrumentation if not provided
        let instrumentation = self
            .instrumentation
            .unwrap_or_else(|| Arc::new(StageInstrumentation::new()));
        instrumentation.bind_observations(
            self.resources.flow_id,
            WriterId::from(self.config.stage_id),
            &self.resources.runtime_execution,
        );
        instrumentation.bind_unit_calls(
            &self.resources.unit_calls,
            self.resources.flow_context.stage_type,
            &self.resources.effect_declarations,
        );

        let cycle_guard_config = self.config.cycle_guard.clone();
        let publications = crate::supervised_base::publication::PublicationScope::new();
        let heartbeat_config = self.heartbeat_config.clone();

        let heartbeat = if self
            .resources
            .runtime_execution
            .heartbeat_policy_for(self.config.stage_id)
            == crate::execution::HeartbeatExecutionPolicy::Suppressed
            || !heartbeat_config.enabled
        {
            None
        } else {
            let heartbeat_state = HeartbeatState::new(self.resources.upstream_stages.clone());
            Some(publications.enter_sync(|| {
                spawn_heartbeat(
                    self.config.stage_id,
                    self.config.stage_name.clone(),
                    instrumentation.clone(),
                    self.resources.liveness_snapshots.clone(),
                    heartbeat_state,
                    heartbeat_config,
                    self.resources.runtime_execution.clone(),
                )
            }))
        };

        // Create context with bound subscription factory from resources.
        // FLOWIP-010 §7: handler meets resources here; install the
        // build-resolved lineage policy before the handler is boxed away.
        let mut handler = self.handler;
        handler.install_lineage_policy(self.resources.lineage_policy);
        handler.install_observation_recorder(instrumentation.observation_recorder());
        handler.install_writer_id(WriterId::from(self.config.stage_id));
        let stage_type = self.resources.flow_context.stage_type;
        let flow_context = Arc::new(make_flow_context(
            &self.config.flow_name,
            &self.resources.flow_id.to_string(),
            &self.config.stage_name,
            self.config.stage_id,
            stage_type,
        ));
        let catch_up = CatchUpHandle::producing(
            FlowContext::clone(&flow_context),
            self.resources.data_journal.clone(),
            instrumentation.clone(),
            self.resources.runtime_execution.clone(),
        );
        let resources = TransformResources {
            sink_batch: self
                .config
                .sink_batch
                .filter(|(size, _)| *size > 1)
                .map(|(size, wait)| super::supervisor::sink_batch::SinkBatch::new(size, wait)),
            handler: Some(handler),
            stage_id: self.config.stage_id,
            stage_name: self.config.stage_name.clone(),
            observers,
            flow_name: self.config.flow_name.clone(),
            flow_id: self.resources.flow_id,
            data_journal: self.resources.data_journal.clone(),
            effect_history: None,
            current_run_history: crate::effects::CurrentRunHistory::new(
                self.resources.data_journal.clone(),
            ),
            runtime_execution: self.resources.runtime_execution.clone(),
            effect_ports: self.resources.effect_ports.clone(),
            effect_declarations: self.resources.effect_declarations.clone(),
            direct_fact_plan: self.resources.direct_fact_plan.clone(),
            direct_fact_continuation: None,
            error_journal: self.resources.error_journal.clone(),
            writer_id: None,
            lineage_policy: self.resources.lineage_policy,
            subscription: None,
            contract_state: Vec::new(),
            last_contract_check: None,
            control_strategy,
            processing_context:
                crate::stages::common::control_strategies::ProcessingContext::default(),
            buffered_eof: None,
            terminal_eof_kind: None,
            terminal_eof_cause: Default::default(),
            instrumentation,
            upstream_subscription_factory: self.resources.upstream_subscription_factory,
            backpressure_writer: self.resources.backpressure_writer.clone(),
            output_contract: self.resources.output_contract.clone(),
            backpressure_readers: self.resources.backpressure_readers.clone(),
            pending_outputs: std::collections::VecDeque::new(),
            pending_parent: None,
            pending_ack_upstream: None,
            backpressure_stall: Default::default(),
            backpressure_registry: self.resources.backpressure_registry.clone(),
            cycle_guard_config: cycle_guard_config.clone(),
            external_eofs_received: HashSet::new(),
            drain_received: false,
            buffered_terminal_envelope: None,
            heartbeat,
            catch_up,
            flow_context,
            stage_constants: None,
        };

        let context = TransformContext::new(resources);

        // Create supervisor (private - not exposed)
        let supervisor = TransformSupervisor {
            name: self.config.stage_name.clone(),
            data_journal: self.resources.data_journal.clone(),
            stage_id: self.config.stage_id,
            stage_type,
            subscription: None,
            cycle_guard: cycle_guard_config.as_ref().map(|cfg| {
                CycleGuard::new(
                    cfg.max_iterations,
                    cfg.scc_id,
                    cfg.is_entry_point,
                    self.config.stage_name.clone(),
                )
            }),
            _marker: std::marker::PhantomData,
        };

        // Clone what we need for the task
        let state_watcher_for_task = state_watcher.clone();

        // Spawn the supervisor task
        let supervisor_name = match stage_type {
            obzenflow_core::event::context::StageType::Sink => {
                format!("sink_{}", self.config.stage_name)
            }
            _ => format!("transform_{}", self.config.stage_name),
        };
        let supervisor_with_events = HandlerSupervisedWithExternalEvents::new(
            supervisor,
            event_receiver,
            state_watcher_for_task,
            crate::supervised_base::with_external_events::stage_commands(
                self.resources.data_journal.clone(),
                self.resources.flow_context.clone(),
            ),
        );
        let task = SupervisorTaskBuilder::new(&supervisor_name)
            .with_publications(publications)
            .spawn_handler_supervised(
                supervisor_with_events,
                TransformState::<H>::Created,
                context,
            );

        // Build and return handle
        HandleBuilder::new()
            .with_event_sender(event_sender)
            .with_state_watcher(state_watcher)
            .with_supervisor_task(task)
            .build_standard()
            .map_err(|e| BuilderError::Other(e.to_string()))
    }
}
