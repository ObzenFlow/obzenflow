// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Reduces duplication across source supervisors while preserving
//! responsiveness and backpressure semantics.

/// The stage owns command admission. An owned source turn only receives a copy
/// of the first admitted interrupt, used at cancellation-safe input/credit waits.
/// Publications and replay reads never select on this signal: they must settle.
pub(crate) enum SourceControl<E> {
    Mailbox {
        commands: crate::supervised_base::with_external_events::CommandMailbox<E>,
        interrupt: Option<tokio::sync::watch::Sender<Option<E>>>,
    },
    Turn(tokio::sync::watch::Receiver<Option<E>>),
}

impl<E> From<crate::supervised_base::EventReceiver<E>> for SourceControl<E> {
    fn from(receiver: crate::supervised_base::EventReceiver<E>) -> Self {
        Self::Mailbox {
            commands: receiver.into(),
            interrupt: None,
        }
    }
}

impl<E: Clone> SourceControl<E> {
    pub(crate) fn begin_turn(&mut self) -> Self {
        let Self::Mailbox { interrupt, .. } = self else {
            unreachable!("only the owner starts work")
        };
        let (sender, receiver) = tokio::sync::watch::channel(None);
        *interrupt = Some(sender);
        Self::Turn(receiver)
    }

    pub(crate) fn end_turn(&mut self) {
        let Self::Mailbox { interrupt, .. } = self else {
            unreachable!("only the owner settles work")
        };
        *interrupt = None;
    }

    pub(crate) async fn recv(&mut self, admits: impl Fn(&E) -> bool) -> Option<E> {
        match self {
            Self::Mailbox {
                commands,
                interrupt,
            } => {
                let event = commands.recv(admits).await?;
                if let Some(interrupt) = interrupt {
                    interrupt.send_if_modified(|retained| {
                        if retained.is_some() {
                            return false;
                        }
                        *retained = Some(event.clone());
                        true
                    });
                }
                Some(event)
            }
            Self::Turn(interrupt) => interrupt.wait_for(Option::is_some).await.ok()?.clone(),
        }
    }
}

impl<E: crate::supervised_base::with_external_events::ExternalControlEvent + Send + 'static>
    SourceControl<E>
{
    pub(crate) fn close_and_record(
        &mut self,
        publish: crate::supervised_base::with_external_events::CommandRecorder,
        supervisor: &str,
        state: &str,
    ) -> futures::future::BoxFuture<'static, Result<(), Box<dyn std::error::Error + Send + Sync>>>
    {
        let Self::Mailbox { commands, .. } = self else {
            unreachable!("only the owner closes admission")
        };
        commands.close_and_record(publish, supervisor, state)
    }
}

use crate::backpressure::{BackpressureWriter, StallEpisode};
use crate::feed_plan::OutcomeContract;
use crate::metrics::instrumentation::{HeldInput, StageInstrumentation};
use crate::stages::common::backpressure_activity_pulse::BackpressureActivityPulse;
use crate::stages::common::handler_error::StageFatal;
use crate::stages::common::handlers::source::traits::SourceError;
use crate::stages::common::handlers::source::SourceContinuation;
use crate::stages::common::heartbeat::{HeartbeatState, PolicyWait, PolicyWaitGuard};
use crate::stages::common::supervision::backpressure_drain::{
    drain_one_pending_resolve, DrainAttempt, DrainRequest, PendingOutput,
};
use crate::stages::common::supervision::stage_fatal::{record_stage_fatal, StageFatalCommit};
use crate::stages::observer::dispatch::run_source_poll_observers;
use crate::stages::observer::{
    SourcePollObserverContext, SourcePollObserverOutcome, StageObserverBundle,
};
use crate::stages::source::boundary::{
    SourceBoundary, SourceBoundaryOutcome, SourceBoundaryReport, SourcePollExecution,
};
use crate::supervised_base::idle_backoff::IdleBackoff;
use crate::supervised_base::EventLoopDirective;
use obzenflow_core::event::context::MiddlewareExecutionScope;
use obzenflow_core::event::payloads::execution_payload::{
    ExecutionPayload, SourcePollErrorKind, SourceReattachedFact,
};
use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::journal::archive::{ReplayArchive, ReplayError};
use obzenflow_core::journal::AppendOptions;

use obzenflow_core::event::status::processing_status::{ErrorKind, ProcessingStatus};
use obzenflow_core::event::ChainEventFactory;
use obzenflow_core::journal::Journal;
use obzenflow_core::metrics::WorkStatus;
use obzenflow_core::{ChainEvent, EventId, FlowId, StageId, WriterId};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub(crate) async fn announce_replay_started(
    archive: &Arc<dyn ReplayArchive>,
    flow_context: &FlowContext,
    journal: &Arc<dyn Journal<ChainEvent>>,
) -> Result<(), BoxError> {
    let event = ChainEventFactory::execution_event(
        flow_context.stage_id.into(),
        obzenflow_core::event::payloads::execution_payload::ExecutionPayload::ReplayLifecycle(
            obzenflow_core::event::ReplayLifecycleEvent::Started {
                archive_path: archive.archive_path().to_path_buf(),
                archive_flow_id: archive.archive_flow_id().to_string(),
                archive_status: archive.archive_status(),
                archive_status_derivation: archive.status_derivation(),
                allow_incomplete: archive.allow_incomplete_archive(),
                source_stages: archive.source_stage_keys(),
            },
        ),
    )
    .with_flow_context(flow_context.clone());
    crate::supervised_base::publication::append(journal, event, Default::default()).await?;
    Ok(())
}

pub(crate) async fn recorded_input(
    archive: &Arc<dyn ReplayArchive>,
    stage_key: &str,
    stage_type: obzenflow_core::event::context::StageType,
) -> Result<crate::replay::ReplayDriver, ReplayError> {
    let head = replay_member(archive, stage_key, stage_type).await?;
    let mut ancestors = Vec::new();
    for ancestor in archive.ancestors() {
        if matches!(
            ancestor.archived_stage_id(stage_key),
            Err(ReplayError::StageNotInManifest { .. })
        ) {
            continue;
        }
        ancestors.push(replay_member(&ancestor, stage_key, stage_type).await?);
    }
    Ok(crate::replay::ReplayDriver::merged(head, ancestors))
}

async fn replay_member(
    archive: &Arc<dyn ReplayArchive>,
    stage_key: &str,
    stage_type: obzenflow_core::event::context::StageType,
) -> Result<crate::replay::ReplayMember, ReplayError> {
    Ok(crate::replay::ReplayMember {
        journal_path: archive.source_data_journal_path(stage_key)?,
        reader: archive.open_source_reader(stage_key, stage_type).await?,
        replay_context: crate::replay::ReplayContextTemplate {
            original_flow_id: archive.archive_flow_id().to_string(),
            original_stage_id: archive.archived_stage_id(stage_key)?,
        },
    })
}

pub(crate) fn source_error_kind(error: &SourceError) -> ErrorKind {
    error.kind().processing_error_kind()
}

pub(crate) fn source_poll_error_record(writer_id: WriterId, error: &SourceError) -> ChainEvent {
    use obzenflow_core::event::payloads::execution_payload::{
        ExecutionPayload, SourcePollFailedFact, SourceRecordRejectedFact,
    };
    let kind = source_error_kind(error);
    let diagnostic = error.diagnostic().clone();
    let (payload, detail) = match error {
        SourceError::Validation(_) => {
            let detail = match diagnostic.location().record_index() {
                Some(index) => format!("record {index}: {diagnostic}"),
                None => diagnostic.to_string(),
            };
            let rejected = SourceRecordRejectedFact {
                kind: kind.clone(),
                detail: detail.clone(),
                diagnostic,
            };
            (ExecutionPayload::SourceRecordRejected(rejected), detail)
        }
        _ => {
            let detail = diagnostic.to_string();
            let failure = SourcePollFailedFact {
                kind: kind.clone(),
                detail: detail.clone(),
                continuation: error.continuation(),
                diagnostic,
            };
            (ExecutionPayload::SourcePollFailed(failure), detail)
        }
    };
    ChainEventFactory::execution_event(writer_id, payload).mark_as_error(detail, kind)
}

/// A failure selected during a turn. Its staged events drain first; the
/// lifecycle failure links to `causal_event_id` only after that commit.
pub(crate) struct PendingFailure {
    pub(crate) message: String,
    pub(crate) causal_event_id: Option<EventId>,
}

impl PendingFailure {
    /// Hands the committed cause to the lifecycle failure and returns its message.
    pub(crate) fn select(self, failure_causal_event_id: &mut Option<EventId>) -> String {
        *failure_causal_event_id = self.causal_event_id;
        self.message
    }
}

/// A terminal report stops polling; its staged diagnostic becomes the cause.
pub(crate) fn terminal_poll_failure(
    stage_name: &str,
    error: &SourceError,
    diagnostic_event: &ChainEvent,
) -> Option<PendingFailure> {
    error.is_terminal().then(|| PendingFailure {
        message: poll_error_summary(stage_name, error),
        causal_event_id: Some(diagnostic_event.id),
    })
}

/// Operator-facing line for a poll error, rendered from typed fields only.
pub(crate) fn poll_error_summary(stage_name: &str, error: &SourceError) -> String {
    match error {
        _ if error.is_terminal() => format!("Source '{stage_name}' cannot continue: {error}"),
        SourceError::Validation(diagnostic) => match diagnostic.location().record_index() {
            Some(index) => format!("Source '{stage_name}' rejected record {index}: {diagnostic}"),
            None => format!("Source '{stage_name}' rejected a record: {diagnostic}"),
        },
        _ => format!("Source '{stage_name}' poll failed: {error}"),
    }
}

/// Record-local rejections advanced the reader and terminal reports end it, so
/// neither earns an idle backoff.
pub(crate) fn poll_error_backoff(
    error: &SourceError,
    backoff: &mut IdleBackoff,
) -> Option<Duration> {
    if error.is_terminal() || error.kind() == SourcePollErrorKind::Validation {
        backoff.reset();
        None
    } else {
        Some(backoff.next_delay())
    }
}

pub(crate) async fn commit_source_fact(
    journal: &Arc<dyn Journal<ChainEvent>>,
    stage_flow_context: &FlowContext,
    payload: ExecutionPayload,
) -> Result<EventId, BoxError> {
    let event =
        ChainEventFactory::execution_event(WriterId::from(stage_flow_context.stage_id), payload)
            .with_flow_context(stage_flow_context.clone());
    let recorded =
        crate::supervised_base::publication::append(journal, event, AppendOptions::default())
            .await?;
    Ok(recorded.envelope.provenance.event.id)
}

pub(crate) async fn commit_source_reattached(
    data_journal: &Arc<dyn Journal<ChainEvent>>,
    stage_flow_context: &FlowContext,
    continuation: SourceContinuation,
    generation: obzenflow_core::ReaderGeneration,
) -> Result<(), BoxError> {
    let guarantee = match continuation {
        SourceContinuation::Reattach { guarantee } => guarantee,
        SourceContinuation::RecordedRead => return Ok(()),
        SourceContinuation::Refuse => {
            return Err(format!(
                "source '{}' continued live without a declared reattachment",
                stage_flow_context.stage_name
            )
            .into())
        }
    };
    commit_source_fact(
        data_journal,
        stage_flow_context,
        ExecutionPayload::SourceReattached(SourceReattachedFact {
            generation: generation.0,
            guarantee,
        }),
    )
    .await?;
    Ok(())
}

/// Announce a source's live handoff (FLOWIP-120n), the transition the
/// presentation layer surfaces.
pub(crate) async fn announce_resumed_live(
    data_journal: &Arc<dyn Journal<ChainEvent>>,
    stage_flow_context: &FlowContext,
    execution: &crate::execution::RuntimeExecution,
    replayed_count: u64,
    generation: obzenflow_core::ReaderGeneration,
) {
    let resumed_live = ChainEventFactory::execution_event(
        WriterId::from(stage_flow_context.stage_id),
        ExecutionPayload::ReplayLifecycle(
            obzenflow_core::event::ReplayLifecycleEvent::ResumedLive {
                archive_flow_id: execution
                    .archive_for_io()
                    .map(|archive| archive.archive_flow_id().to_string())
                    .unwrap_or_default(),
                replayed_count: obzenflow_core::event::types::Count(replayed_count),
                generation: generation.0,
            },
        ),
    )
    .with_flow_context(stage_flow_context.clone());
    if let Err(error) =
        crate::supervised_base::publication::append(data_journal, resumed_live, Default::default())
            .await
    {
        tracing::error!(
            stage_name = %stage_flow_context.stage_name,
            journal_error = %error,
            "Failed to append ReplayLifecycle::ResumedLive system event"
        );
    }
}

/// Record a source adapter/runtime invariant through the common fatal lane.
/// Fatal polls contribute no source output, operational outbox, or policy
/// settlement evidence.
pub(crate) async fn record_source_stage_fatal(
    fatal: &StageFatal,
    stage_id: StageId,
    stage_key: &str,
    error_journal: &Arc<dyn Journal<ChainEvent>>,
) -> Result<(), BoxError> {
    record_stage_fatal(
        fatal,
        StageFatalCommit {
            error_journal,
            writer_id: WriterId::from(stage_id),
            stage_id,
            stage_key,
            input_position: None,
            parent: None,
            lineage: obzenflow_core::config::LineagePolicy::default(),
        },
    )
    .await?;
    Ok(())
}

pub(crate) async fn around_source_boundary<'a>(
    boundary: Option<Arc<dyn SourceBoundary>>,
    holds: crate::effects::InputHolds,
    execute: SourcePollExecution<'a>,
) -> SourceBoundaryReport {
    match boundary {
        Some(boundary) => boundary.around_poll(execute, holds).await,
        None => SourceBoundaryReport {
            outcome: SourceBoundaryOutcome::Polled(execute.await),
            control_events: Vec::new(),
        },
    }
}

pub(crate) fn emit_batch_to_pending_outputs(
    events: impl IntoIterator<Item = ChainEvent>,
    stage_flow_context: &FlowContext,
    instrumentation: &Arc<StageInstrumentation>,
    held: Option<HeldInput>,
    scope: obzenflow_core::MiddlewareExecutionScope,
    pending_outputs: &mut VecDeque<
        crate::stages::common::supervision::backpressure_drain::PendingOutput,
    >,
) {
    let first = pending_outputs.len();
    for event in events {
        let staged_event = event.with_flow_context(stage_flow_context.clone());

        // Track error-marked events for lifecycle/flow rollups.
        if let ProcessingStatus::Error { kind, .. } = &staged_event.processing.status {
            let k = kind.clone().unwrap_or(ErrorKind::Unknown);
            instrumentation.record_error(k);
        }

        if staged_event.consumes_data_credit() {
            instrumentation
                .events_processed_total
                .fetch_add(1, Ordering::Relaxed);
        }
        pending_outputs.push_back(
            crate::stages::common::supervision::backpressure_drain::PendingOutput {
                causal: crate::supervised_base::publication::capture(),
                event: staged_event,
                scope,
                held: None,
            },
        );
    }
    if let Some(last) = pending_outputs.iter_mut().skip(first).rev().find(|output| {
        !matches!(
            output.event.processing.status,
            ProcessingStatus::Error { .. }
        )
    }) {
        last.held = held;
    }
}

pub(crate) struct SourcePollObservation<'a> {
    flow_id: FlowId,
    stage_flow_context: &'a FlowContext,
    observers: &'a StageObserverBundle,
    scope: MiddlewareExecutionScope,
}

impl<'a> SourcePollObservation<'a> {
    pub(crate) fn new(
        flow_id: FlowId,
        stage_flow_context: &'a FlowContext,
        observers: &'a StageObserverBundle,
        scope: MiddlewareExecutionScope,
    ) -> Self {
        Self {
            flow_id,
            stage_flow_context,
            observers,
            scope,
        }
    }

    fn is_enabled(&self) -> bool {
        self.observers.has_source_poll() && !self.scope.is_deterministic_replay()
    }

    pub(crate) async fn observe(&self, outputs: &[ChainEvent], outcome: SourcePollObserverOutcome) {
        if !self.is_enabled() {
            return;
        }
        let observer_ctx =
            SourcePollObserverContext::new(self.flow_id, self.stage_flow_context, outcome);
        run_source_poll_observers(self.observers, self.scope, &observer_ctx, outputs);
    }

    pub(crate) async fn observe_empty(&self, outcome: SourcePollObserverOutcome) {
        self.observe(&[], outcome).await;
    }
}

pub(crate) async fn observe_source_boundary_rejection(
    observation: &SourcePollObservation<'_>,
    control_events: &[ChainEvent],
    policy: Option<&str>,
) {
    if !observation.is_enabled() {
        return;
    }
    let outcome = SourcePollObserverOutcome::Rejected {
        policy: policy.map(str::to_string),
    };
    if control_events.is_empty() {
        observation.observe_empty(outcome).await;
    } else {
        observation.observe(control_events, outcome).await;
    }
}

pub(crate) fn stage_source_poll_outputs(
    events: Vec<ChainEvent>,
    stage_flow_context: &FlowContext,
    instrumentation: &Arc<StageInstrumentation>,
    held_since: Option<std::time::Instant>,
    scope: obzenflow_core::MiddlewareExecutionScope,
    pending_outputs: &mut VecDeque<
        crate::stages::common::supervision::backpressure_drain::PendingOutput,
    >,
) {
    let returns_data = events.iter().any(|event| {
        event.consumes_data_credit()
            && !matches!(event.processing.status, ProcessingStatus::Error { .. })
    });
    let held = held_since
        .filter(|_| returns_data)
        .map(|since| HeldInput::new(since, WorkStatus::Success));
    emit_batch_to_pending_outputs(
        events,
        stage_flow_context,
        instrumentation,
        held,
        scope,
        pending_outputs,
    );
}

pub(crate) fn stage_boundary_control_events(
    control_events: Vec<ChainEvent>,
    stage_flow_context: &FlowContext,
    instrumentation: &Arc<StageInstrumentation>,
    scope: obzenflow_core::MiddlewareExecutionScope,
    pending_outputs: &mut VecDeque<
        crate::stages::common::supervision::backpressure_drain::PendingOutput,
    >,
) -> bool {
    if control_events.is_empty() {
        return false;
    }

    emit_batch_to_pending_outputs(
        control_events,
        stage_flow_context,
        instrumentation,
        None,
        scope,
        pending_outputs,
    );
    true
}

pub(crate) struct SourceDrain<'a> {
    pub pending_outputs: &'a mut VecDeque<PendingOutput>,
    pub stage_flow_context: &'a FlowContext,
    pub stage_id: StageId,
    pub heartbeat_state: Option<&'a Arc<HeartbeatState>>,
    pub data_journal: &'a Arc<dyn Journal<ChainEvent>>,
    pub error_journal: &'a Arc<dyn Journal<ChainEvent>>,
    pub instrumentation: &'a Arc<StageInstrumentation>,
    pub backpressure_writer: &'a BackpressureWriter,
    pub backpressure_pulse: &'a mut BackpressureActivityPulse,
    pub backpressure_stall: &'a mut StallEpisode,
    pub output_contract: Option<&'a OutcomeContract>,
}

pub(crate) async fn drain_pending_outputs_async<E>(
    drain: SourceDrain<'_>,
    committed: &mut Vec<EventId>,
    receive_control: impl std::future::Future<Output = Option<E>> + Send,
    on_channel_closed: impl FnOnce() -> E,
) -> Result<Option<EventLoopDirective<E>>, BoxError>
where
    E: Send,
{
    let SourceDrain {
        pending_outputs,
        stage_flow_context,
        stage_id,
        heartbeat_state,
        data_journal,
        error_journal,
        instrumentation,
        backpressure_writer,
        backpressure_pulse,
        backpressure_stall,
        output_contract,
    } = drain;
    let mut on_channel_closed = Some(on_channel_closed);

    while let Some(pending) = pending_outputs.pop_front() {
        if matches!(
            pending.event.processing.status,
            ProcessingStatus::Error { .. }
        ) {
            let event = instrumentation
                .capture_accounting()
                .attach_to(pending.event);
            crate::supervised_base::publication::append(
                error_journal,
                event,
                AppendOptions::default().with_capture(
                    instrumentation.journal_capture(Some(pending.scope), vec![(0, false)]),
                ),
            )
            .await
            .map_err(|e| format!("Failed to write event: {e}"))?;
            continue;
        }

        let event_id = pending.event.id;
        match drain_one_pending_resolve(DrainRequest {
            pending,
            flow_context: stage_flow_context,
            stage_id,
            heartbeat_state,
            data_journal,
            pending_parent: None,
            instrumentation,
            backpressure_writer,
            backpressure_pulse: &mut *backpressure_pulse,
            backpressure_stall: &mut *backpressure_stall,
            output_contract,
            pending_outputs: &mut *pending_outputs,
        })
        .await?
        {
            DrainAttempt::Committed { .. } => committed.push(event_id),
            DrainAttempt::BackedOff { bound, waker } => {
                // Sources keep their out-of-band arm: the credit wait races
                // the external-events channel, so drain, EOF, cancellation,
                // and shutdown interrupt the wait directly. The chunk bound
                // still applies; the anchored stall episode in
                // `backpressure_stall` decides the stall on re-entry.
                let credit = heartbeat_state
                    .map(|state| PolicyWaitGuard::new(state.clone(), PolicyWait::Credit));
                let wait_started = tokio::time::Instant::now();
                let wake = crate::stages::common::control_strategies::WakeOn::Notify(waker);
                let waited = tokio::select! {
                    biased;
                    maybe_event = receive_control => {
                        match maybe_event {
                            Some(event) => return Ok(Some(EventLoopDirective::Transition(event))),
                            None => {
                                let closed = on_channel_closed.take().expect("on_channel_closed is available");
                                return Ok(Some(EventLoopDirective::Transition(closed())));
                            }
                        }
                    }
                    _ = crate::stages::common::supervision::suspension::suspend_until(
                        &wake,
                        Some(bound),
                    ) => wait_started.elapsed(),
                };
                drop(credit);
                // The external-event arm returns early above, so this only
                // runs on a real wait.
                backpressure_writer.record_wait(waited);
                crate::stages::common::supervision::backpressure_drain::emit_blocked_pulse(
                    waited,
                    instrumentation,
                    backpressure_writer,
                    backpressure_pulse,
                )
                .await;
                return Ok(Some(EventLoopDirective::Continue));
            }
        }
    }

    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backpressure::{BackpressurePlan, BackpressureRegistry};
    use crate::execution::{RuntimeExecution, RuntimeMode};
    use crate::id_conversions::StageIdExt;
    use crate::supervised_base::ChannelBuilder;
    use async_trait::async_trait;
    use obzenflow_core::event::payloads::execution_payload::ExecutionPayload;
    use obzenflow_core::event::types::EventId;
    use obzenflow_core::event::{ChainEventFactory, ChainPayload, JournalWriterId, WriterId};
    use obzenflow_core::id::JournalId;
    use obzenflow_core::journal::{JournalError, JournalReader};
    use obzenflow_core::{ChainEvent, FlowId, Journal, JournalRecord};
    use obzenflow_topology::TopologyBuilder;
    use std::marker::PhantomData;
    use std::num::NonZeroU64;

    struct EmptyReader<T> {
        position: u64,
        _phantom: PhantomData<T>,
    }

    #[async_trait]
    impl<T> obzenflow_core::journal::JournalStorageReader<T> for EmptyReader<T>
    where
        T: obzenflow_core::event::JournalEvent,
    {
        async fn storage_next(
            &mut self,
        ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
            Ok(None)
        }

        fn storage_position(&self) -> u64 {
            self.position
        }
    }

    struct NoopJournal<T> {
        id: JournalId,
        _phantom: PhantomData<T>,
    }

    impl<T> NoopJournal<T> {
        fn new() -> Self {
            Self {
                id: JournalId::new(),
                _phantom: PhantomData,
            }
        }
    }

    #[async_trait]
    impl<T> obzenflow_core::journal::JournalStorage<T> for NoopJournal<T>
    where
        T: obzenflow_core::event::JournalEvent + Clone + 'static,
    {
        fn storage_id(&self) -> &JournalId {
            &self.id
        }

        fn storage_owner(&self) -> Option<&obzenflow_core::JournalOwner> {
            None
        }

        async fn storage_append(
            &self,
            event: T,
            mut options: obzenflow_core::journal::AppendOptions<T>,
        ) -> Result<JournalRecord<T::Payload>, JournalError> {
            let event = options.capture.prepare(0, event);
            Ok(JournalRecord::new(JournalWriterId::new(), event))
        }

        async fn storage_read_all_unordered(
            &self,
        ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
            Ok(Vec::new())
        }

        async fn storage_read_event(
            &self,
            _event_id: &EventId,
        ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
            Ok(None)
        }

        async fn storage_reader_from(
            &self,
            position: u64,
        ) -> Result<Box<dyn JournalReader<T>>, JournalError> {
            Ok(Box::new(EmptyReader {
                position,
                _phantom: PhantomData,
            }))
        }

        async fn storage_read_last_n(
            &self,
            _count: usize,
        ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
            Ok(Vec::new())
        }
    }

    // Test-local double for the `Journal<T>` port: retains appended events so
    // a test can read them back through the trait. Not an infra adapter, not
    // exported. Consolidating these doubles codebase-wide is FLOWIP-114t.
    struct RecordingJournal<T: obzenflow_core::event::JournalEvent> {
        id: JournalId,
        events: std::sync::Mutex<Vec<JournalRecord<T::Payload>>>,
        _phantom: PhantomData<T>,
    }

    impl<T: obzenflow_core::event::JournalEvent> RecordingJournal<T> {
        fn new() -> Self {
            Self {
                id: JournalId::new(),
                events: std::sync::Mutex::new(Vec::new()),
                _phantom: PhantomData,
            }
        }
    }

    #[async_trait]
    impl<T> obzenflow_core::journal::JournalStorage<T> for RecordingJournal<T>
    where
        T: obzenflow_core::event::JournalEvent + Clone + 'static,
    {
        fn storage_id(&self) -> &JournalId {
            &self.id
        }

        fn storage_owner(&self) -> Option<&obzenflow_core::JournalOwner> {
            None
        }

        async fn storage_append(
            &self,
            event: T,
            mut options: obzenflow_core::journal::AppendOptions<T>,
        ) -> Result<JournalRecord<T::Payload>, JournalError> {
            let event = options.capture.prepare(0, event);
            let envelope = JournalRecord::new(JournalWriterId::new(), event);
            self.events
                .lock()
                .expect("RecordingJournal: poisoned lock")
                .push(envelope.clone());
            Ok(envelope)
        }

        async fn storage_read_all_unordered(
            &self,
        ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
            Ok(self
                .events
                .lock()
                .expect("RecordingJournal: poisoned lock")
                .clone())
        }

        async fn storage_read_event(
            &self,
            _event_id: &EventId,
        ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
            Ok(None)
        }

        async fn storage_reader_from(
            &self,
            position: u64,
        ) -> Result<Box<dyn JournalReader<T>>, JournalError> {
            Ok(Box::new(EmptyReader {
                position,
                _phantom: PhantomData,
            }))
        }

        async fn storage_read_last_n(
            &self,
            _count: usize,
        ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
            Ok(Vec::new())
        }
    }

    #[derive(Debug)]
    enum TestEvent {
        BeginDrain,
        ChannelClosed,
    }

    #[test]
    fn a_source_records_a_rejected_row_or_a_failed_read() {
        use obzenflow_core::event::payloads::execution_payload::SourcePollContinuation;
        use obzenflow_core::event::{SourceDiagnostic, SourceDiagnosticReason};

        let writer_id = WriterId::from(StageId::new());
        let diagnostic = SourceDiagnostic::new(SourceDiagnosticReason::InvalidValue)
            .within_field("amount_cents")
            .record(4);
        let failed_reads = [
            (
                SourceError::Timeout(diagnostic.clone()),
                ErrorKind::Timeout,
                SourcePollContinuation::Recoverable,
            ),
            (
                SourceError::Transport(diagnostic.clone()),
                ErrorKind::Remote,
                SourcePollContinuation::Recoverable,
            ),
            (
                SourceError::Deserialization(diagnostic.clone()),
                ErrorKind::Deserialization,
                SourcePollContinuation::Recoverable,
            ),
            (
                SourceError::Other(diagnostic.clone()),
                ErrorKind::Unknown,
                SourcePollContinuation::Recoverable,
            ),
            (
                SourceError::Terminal {
                    kind: SourcePollErrorKind::Validation,
                    diagnostic: diagnostic.clone(),
                },
                ErrorKind::Validation,
                SourcePollContinuation::Terminal,
            ),
        ];

        for (error, expected_kind, expected_continuation) in failed_reads {
            let event = source_poll_error_record(writer_id, &error);
            assert_eq!(event.event_type(), "runtime.source.poll_failed");
            let expected_detail = diagnostic.to_string();
            assert!(matches!(
                event.processing.status,
                ProcessingStatus::Error {
                    ref message,
                    kind: Some(ref kind),
                } if *kind == expected_kind && *message == expected_detail
            ));
            match event.payload {
                ChainPayload::Execution(ExecutionPayload::SourcePollFailed(failure)) => {
                    assert_eq!(failure.kind, expected_kind);
                    assert_eq!(failure.detail, expected_detail);
                    assert_eq!(failure.continuation, expected_continuation);
                    assert_eq!(failure.diagnostic, diagnostic);
                }
                other => panic!("expected a failed read, got {other:?}"),
            }
        }

        let event =
            source_poll_error_record(writer_id, &SourceError::Validation(diagnostic.clone()));
        assert_eq!(event.event_type(), "runtime.source.record_rejected");
        let expected_detail = format!("record 4: {diagnostic}");
        assert!(matches!(
            event.processing.status,
            ProcessingStatus::Error {
                ref message,
                kind: Some(ErrorKind::Validation),
            } if *message == expected_detail
        ));
        match event.payload {
            ChainPayload::Execution(ExecutionPayload::SourceRecordRejected(rejected)) => {
                assert_eq!(rejected.kind, ErrorKind::Validation);
                assert_eq!(rejected.detail, expected_detail);
                assert_eq!(rejected.diagnostic, diagnostic);
            }
            other => panic!("expected a rejected row, got {other:?}"),
        }
    }

    #[test]
    fn a_rejected_rows_detail_names_its_record_and_position() {
        use obzenflow_core::event::{SourceDiagnostic, SourceDiagnosticReason};
        use std::num::NonZeroU32;

        let writer_id = WriterId::from(StageId::new());
        let line = NonZeroU32::new(119).expect("nonzero line");
        let rejected = SourceError::Validation(
            SourceDiagnostic::new(SourceDiagnosticReason::InvalidRecord)
                .record(117)
                .position(line, None),
        );
        let ChainPayload::Execution(ExecutionPayload::SourceRecordRejected(record)) =
            source_poll_error_record(writer_id, &rejected).payload
        else {
            panic!("expected a rejected row");
        };
        assert_eq!(record.detail, "record 117: invalid record (line 119)");

        let unplaced = SourceError::Validation(SourceDiagnosticReason::InvalidRecord.into());
        let ChainPayload::Execution(ExecutionPayload::SourceRecordRejected(record)) =
            source_poll_error_record(writer_id, &unplaced).payload
        else {
            panic!("expected a rejected row");
        };
        assert_eq!(record.detail, "invalid record");
    }

    #[test]
    fn only_terminal_reports_select_a_failure_and_rejections_skip_backoff() {
        use obzenflow_core::event::SourceDiagnosticReason;

        let rejected = SourceError::Validation(SourceDiagnosticReason::InvalidRecord.into());
        let transport = SourceError::Transport(SourceDiagnosticReason::InputUnavailable.into());
        let terminal = SourceError::Terminal {
            kind: SourcePollErrorKind::Transport,
            diagnostic: SourceDiagnosticReason::InputUnavailable.into(),
        };
        let writer_id = WriterId::from(StageId::new());
        let mut backoff =
            IdleBackoff::exponential_with_cap(Duration::from_millis(1), Duration::from_millis(10));

        let event = source_poll_error_record(writer_id, &rejected);
        assert!(terminal_poll_failure("orders", &rejected, &event).is_none());
        assert_eq!(poll_error_backoff(&rejected, &mut backoff), None);
        assert!(poll_error_backoff(&transport, &mut backoff).is_some());

        let event = source_poll_error_record(writer_id, &terminal);
        let failure = terminal_poll_failure("orders", &terminal, &event).expect("terminal");
        assert_eq!(failure.causal_event_id, Some(event.id));
        assert_eq!(
            failure.message,
            "Source 'orders' cannot continue: terminal source transport error: the input is unavailable"
        );
        assert_eq!(poll_error_backoff(&terminal, &mut backoff), None);
    }

    #[test]
    fn poll_error_summaries_distinguish_rejection_retry_and_terminal() {
        use obzenflow_core::event::{SourceDiagnostic, SourceDiagnosticReason};
        use std::num::NonZeroU32;

        let rejected = SourceError::Validation(
            SourceDiagnostic::new(SourceDiagnosticReason::InvalidValue)
                .record(1)
                .position(NonZeroU32::new(7).unwrap(), NonZeroU32::new(5))
                .within_field("initial_balance_cents"),
        );
        assert_eq!(
            poll_error_summary("accounts", &rejected),
            "Source 'accounts' rejected record 1: invalid value in field initial_balance_cents (line 7, column 5)"
        );
        let without_record_index =
            SourceError::Validation(SourceDiagnosticReason::InvalidRecord.into());
        assert!(poll_error_summary("tx", &without_record_index)
            .starts_with("Source 'tx' rejected a record: "));
        let retried = SourceError::Timeout(SourceDiagnosticReason::TimedOut.into());
        assert_eq!(
            poll_error_summary("feed", &retried),
            "Source 'feed' poll failed: source timeout error: the input timed out"
        );
        let terminal = SourceError::Terminal {
            kind: SourcePollErrorKind::Validation,
            diagnostic: SourceDiagnosticReason::RemoteRejected.into(),
        };
        assert!(
            poll_error_summary("feed", &terminal).starts_with("Source 'feed' cannot continue: ")
        );
    }

    #[test]
    fn stage_boundary_control_events_stages_rejected_outbox() {
        let stage_id = StageId::new();
        let instrumentation = Arc::new(StageInstrumentation::new());
        let stage_flow_context = FlowContext {
            flow_name: "flow".to_string(),
            flow_id: "flow_id".to_string(),
            stage_name: "source".to_string(),
            stage_id,
            stage_type: obzenflow_core::event::context::StageType::FiniteSource,
        };
        let control_event = ChainEventFactory::data_event(
            WriterId::from(stage_id),
            "test.boundary_control",
            std::num::NonZeroU32::MIN,
            serde_json::json!({"value": 1}),
        );
        let mut pending_outputs = VecDeque::new();

        assert!(stage_boundary_control_events(
            vec![control_event],
            &stage_flow_context,
            &instrumentation,
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
            &mut pending_outputs,
        ));
        assert_eq!(pending_outputs.len(), 1);
        let staged = pending_outputs.pop_front().expect("staged control event");
        assert_eq!(staged.event.flow_context.stage_name, "source");
        assert_eq!(staged.event.flow_context.stage_id, stage_id);

        assert!(!stage_boundary_control_events(
            Vec::new(),
            &stage_flow_context,
            &instrumentation,
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
            &mut pending_outputs,
        ));
        assert!(pending_outputs.is_empty());
    }

    #[tokio::test]
    async fn drain_pending_outputs_async_returns_external_event_while_backed_off() {
        if BackpressureWriter::is_bypass_enabled() {
            // When bypass is enabled, backpressure never blocks, so this test
            // cannot exercise the backoff select path.
            return;
        }

        // Arrange: a writer with credit=0 so drain_one_pending_resolve returns BackedOff.
        let mut builder = TopologyBuilder::new();
        let s_top = builder.add_stage(Some("s".to_string()));
        builder.add_stage(Some("d".to_string()));
        let topology = builder.build_unchecked().expect("topology");

        let s = StageId::from_topology_id(s_top);

        let plan = BackpressurePlan::disabled().with_stage_enforced(
            s,
            NonZeroU64::new(1).expect("window"),
            std::time::Duration::from_secs(30),
        );
        let registry = BackpressureRegistry::new(&topology, &plan);
        let writer = registry.writer(s);
        writer.reserve(1).expect("reserve").commit(1);
        assert!(writer.reserve(1).is_none(), "credit should be 0");

        let data_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(NoopJournal::new());
        let error_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(NoopJournal::new());
        let instrumentation = Arc::new(StageInstrumentation::new());

        let stage_flow_context = FlowContext {
            flow_name: "flow".to_string(),
            flow_id: "flow_id".to_string(),
            stage_name: "s".to_string(),
            stage_id: s,
            stage_type: obzenflow_core::event::context::StageType::FiniteSource,
        };

        let mut pending_outputs = VecDeque::new();
        pending_outputs.push_back(
            crate::stages::common::supervision::backpressure_drain::PendingOutput {
                causal: crate::supervised_base::publication::capture(),
                event: ChainEventFactory::data_event(
                    WriterId::from(s),
                    "test.event",
                    std::num::NonZeroU32::MIN,
                    serde_json::json!({"x": 1}),
                ),
                scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
                held: None,
            },
        );

        let mut backpressure_pulse = BackpressureActivityPulse::new();
        let mut backpressure_stall = StallEpisode::default();

        let (sender, mut receiver, _watcher) = ChannelBuilder::<TestEvent, ()>::new()
            .with_event_buffer(1)
            .build(());

        // Act: start draining (will back off), then deliver external event during the sleep.
        let drain_task = tokio::spawn(async move {
            drain_pending_outputs_async(
                SourceDrain {
                    pending_outputs: &mut pending_outputs,
                    stage_flow_context: &stage_flow_context,
                    stage_id: s,
                    heartbeat_state: None,
                    data_journal: &data_journal,
                    error_journal: &error_journal,
                    instrumentation: &instrumentation,
                    backpressure_writer: &writer,
                    backpressure_pulse: &mut backpressure_pulse,
                    backpressure_stall: &mut backpressure_stall,
                    output_contract: None,
                },
                &mut Vec::new(),
                receiver.recv(),
                || TestEvent::ChannelClosed,
            )
            .await
        });

        // Give the drain task a moment to enter the credit-wait select.
        tokio::time::sleep(Duration::from_millis(10)).await;
        sender.send(TestEvent::BeginDrain).await.expect("send");

        let directive = drain_task
            .await
            .expect("join")
            .expect("drain result")
            .expect("expected directive");

        match directive {
            EventLoopDirective::Transition(TestEvent::BeginDrain) => {}
            other => panic!("expected Transition(BeginDrain), got {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn async_source_blocked_wait_offers_activity_pulse_without_journal_rows() {
        if BackpressureWriter::is_bypass_enabled() {
            return;
        }

        let mut builder = TopologyBuilder::new();
        let s_top = builder.add_stage(Some("s".to_string()));
        // Downstream stage: gives `s` an outgoing edge to gate; its id is unused.
        builder.add_stage(Some("d".to_string()));
        let topology = builder.build_unchecked().expect("topology");
        let s = StageId::from_topology_id(s_top);

        let plan = BackpressurePlan::disabled().with_stage_enforced(
            s,
            NonZeroU64::new(1).expect("window"),
            std::time::Duration::from_secs(30),
        );
        let registry = BackpressureRegistry::new(&topology, &plan);
        let writer = registry.writer(s);
        writer.reserve(1).expect("reserve").commit(1);
        assert!(writer.reserve(1).is_none(), "credit should be 0");

        let data_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(RecordingJournal::new());
        let error_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(NoopJournal::new());
        let instrumentation = Arc::new(StageInstrumentation::new());
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        instrumentation.bind_observations(FlowId::new(), s.into(), &execution);
        let stage_flow_context = FlowContext {
            flow_name: "flow".to_string(),
            flow_id: "flow_id".to_string(),
            stage_name: "s".to_string(),
            stage_id: s,
            stage_type: obzenflow_core::event::context::StageType::FiniteSource,
        };

        let mut backpressure_pulse = BackpressureActivityPulse::new();
        let mut backpressure_stall = StallEpisode::default();

        // Keep the sender alive and never send: recv() pends, so the biased
        // select always resolves through the credit wait, which auto-advances
        // the paused clock one control cap per call.
        let (_sender, mut receiver, _watcher) = ChannelBuilder::<TestEvent, ()>::new()
            .with_event_buffer(1)
            .build(());

        let mut pending_outputs = VecDeque::new();
        pending_outputs.push_back(
            crate::stages::common::supervision::backpressure_drain::PendingOutput {
                causal: crate::supervised_base::publication::capture(),
                event: ChainEventFactory::data_event(
                    WriterId::from(s),
                    "test.event",
                    std::num::NonZeroU32::MIN,
                    serde_json::json!({"x": 1}),
                ),
                scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
                held: None,
            },
        );

        // Each call waits one control cap and requeues; after the coalescer's
        // one-second window elapses the pulse is appended.
        for _ in 0..6 {
            let directive = drain_pending_outputs_async(
                SourceDrain {
                    pending_outputs: &mut pending_outputs,
                    stage_flow_context: &stage_flow_context,
                    stage_id: s,
                    heartbeat_state: None,
                    data_journal: &data_journal,
                    error_journal: &error_journal,
                    instrumentation: &instrumentation,
                    backpressure_writer: &writer,
                    backpressure_pulse: &mut backpressure_pulse,
                    backpressure_stall: &mut backpressure_stall,
                    output_contract: None,
                },
                &mut Vec::new(),
                receiver.recv(),
                || TestEvent::ChannelClosed,
            )
            .await
            .expect("drain");
            assert!(
                matches!(directive, Some(EventLoopDirective::Continue)),
                "credit is exhausted, so each pass backs off"
            );
        }

        let appended = data_journal
            .read_all_unordered()
            .await
            .expect("read data journal");
        use obzenflow_core::event::observability::{ObservationRecord, ObservationSource};
        assert!(
            appended.is_empty(),
            "waiting must not append measurement rows"
        );
        assert!(
            execution
                .observations()
                .snapshot()
                .iter()
                .flat_map(|packet| &packet.records)
                .any(|record| matches!(record, ObservationRecord::BackpressureActivity { .. })),
            "blocked wait offers a live backpressure sample"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn source_credit_wait_counts_backpressured() {
        use crate::stages::common::supervision::backpressure_drain::{
            PendingOutput, CONTROL_RESPONSIVENESS_CAP,
        };
        use obzenflow_core::event::observability::StageActivityKind;
        if BackpressureWriter::is_bypass_enabled() {
            return;
        }

        let mut builder = TopologyBuilder::new();
        let s_top = builder.add_stage(Some("s".to_string()));
        builder.add_stage(Some("d".to_string()));
        let topology = builder.build_unchecked().expect("topology");
        let s = StageId::from_topology_id(s_top);
        let plan = BackpressurePlan::disabled().with_stage_enforced(
            s,
            NonZeroU64::new(1).expect("window"),
            std::time::Duration::from_secs(30),
        );
        let registry = BackpressureRegistry::new(&topology, &plan);
        let writer = registry.writer(s);
        writer.reserve(1).expect("reserve").commit(1);

        let data_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(NoopJournal::new());
        let error_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(NoopJournal::new());
        let instrumentation = Arc::new(StageInstrumentation::new());
        let stage_flow_context = FlowContext {
            flow_name: "flow".to_string(),
            flow_id: "flow_id".to_string(),
            stage_name: "s".to_string(),
            stage_id: s,
            stage_type: obzenflow_core::event::context::StageType::FiniteSource,
        };
        let heartbeat = HeartbeatState::new(Vec::new());
        let (_sender, mut receiver, _watcher) = ChannelBuilder::<TestEvent, ()>::new()
            .with_event_buffer(1)
            .build(());
        let mut pending_outputs = VecDeque::from([PendingOutput {
            causal: crate::supervised_base::publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(s),
                "test.event",
                std::num::NonZeroU32::MIN,
                serde_json::json!({"x": 1}),
            ),
            scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
            held: None,
        }]);

        let directive = drain_pending_outputs_async(
            SourceDrain {
                pending_outputs: &mut pending_outputs,
                stage_flow_context: &stage_flow_context,
                stage_id: s,
                heartbeat_state: Some(&heartbeat),
                data_journal: &data_journal,
                error_journal: &error_journal,
                instrumentation: &instrumentation,
                backpressure_writer: &writer,
                backpressure_pulse: &mut BackpressureActivityPulse::new(),
                backpressure_stall: &mut StallEpisode::default(),
                output_contract: None,
            },
            &mut Vec::new(),
            receiver.recv(),
            || TestEvent::ChannelClosed,
        )
        .await
        .expect("drain");

        assert!(matches!(directive, Some(EventLoopDirective::Continue)));
        assert_eq!(
            heartbeat
                .activity_seconds()
                .get(StageActivityKind::Backpressured),
            CONTROL_RESPONSIVENESS_CAP.as_secs_f64()
        );
    }

    struct PollStage {
        stage: StageId,
        downstream: StageId,
        registry: BackpressureRegistry,
        data_journal: Arc<dyn Journal<ChainEvent>>,
        error_journal: Arc<dyn Journal<ChainEvent>>,
        instrumentation: Arc<StageInstrumentation>,
        flow_context: FlowContext,
        pending: VecDeque<PendingOutput>,
    }

    fn poll_stage(window: u64) -> PollStage {
        let mut builder = TopologyBuilder::new();
        let stage = StageId::from_topology_id(builder.add_stage(Some("s".to_string())));
        let downstream = StageId::from_topology_id(builder.add_stage(Some("d".to_string())));
        let topology = builder.build_unchecked().expect("topology");
        let plan = BackpressurePlan::disabled().with_stage_enforced(
            stage,
            NonZeroU64::new(window).expect("window"),
            std::time::Duration::from_secs(30),
        );
        let registry = BackpressureRegistry::new(&topology, &plan);
        let instrumentation = Arc::new(StageInstrumentation::new());
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        instrumentation.bind_observations(FlowId::new(), stage.into(), &execution);
        PollStage {
            stage,
            downstream,
            registry,
            data_journal: Arc::new(crate::stages::source::finite::fsm::tests::TestJournal::<
                ChainEvent,
            >::new(
                obzenflow_core::journal::journal_owner::JournalOwner::stage(stage),
            )),
            error_journal: Arc::new(NoopJournal::new()),
            instrumentation,
            flow_context: FlowContext {
                flow_name: "flow".to_string(),
                flow_id: "flow_id".to_string(),
                stage_name: "s".to_string(),
                stage_id: stage,
                stage_type: obzenflow_core::event::context::StageType::FiniteSource,
            },
            pending: VecDeque::new(),
        }
    }

    impl PollStage {
        fn poll(&mut self, records: u64, held_since: std::time::Instant) {
            let events = (0..records)
                .map(|n| {
                    ChainEventFactory::data_event(
                        WriterId::from(self.stage),
                        "test.event",
                        std::num::NonZeroU32::MIN,
                        serde_json::json!({ "n": n }),
                    )
                })
                .collect();
            stage_source_poll_outputs(
                events,
                &self.flow_context,
                &self.instrumentation,
                Some(held_since),
                obzenflow_core::MiddlewareExecutionScope::LiveHandler,
                &mut self.pending,
            );
        }

        async fn drain(&mut self) {
            let (_sender, mut receiver, _watcher) = ChannelBuilder::<TestEvent, ()>::new()
                .with_event_buffer(1)
                .build(());
            let writer = self.registry.writer(self.stage);
            drain_pending_outputs_async(
                SourceDrain {
                    pending_outputs: &mut self.pending,
                    stage_flow_context: &self.flow_context,
                    stage_id: self.stage,
                    heartbeat_state: None,
                    data_journal: &self.data_journal,
                    error_journal: &self.error_journal,
                    instrumentation: &self.instrumentation,
                    backpressure_writer: &writer,
                    backpressure_pulse: &mut BackpressureActivityPulse::new(),
                    backpressure_stall: &mut StallEpisode::default(),
                    output_contract: None,
                },
                &mut Vec::new(),
                receiver.recv(),
                || TestEvent::ChannelClosed,
            )
            .await
            .expect("drain");
        }

        fn timing(&self) -> obzenflow_core::event::observability::TimingMeasurements {
            self.instrumentation
                .capture_observability(obzenflow_core::event::observability::CaptureReason::Record)
                .unwrap()
                .runtime
                .unwrap()
                .timing
                .unwrap()
        }

        async fn records(&self) -> Vec<Option<obzenflow_core::time::MetricsDuration>> {
            self.data_journal
                .read_all_unordered()
                .await
                .unwrap()
                .into_iter()
                .filter(|record| record.consumes_data_credit())
                .map(|record| {
                    record
                        .envelope
                        .observability
                        .as_ref()
                        .and_then(|packet| packet.processing_time)
                })
                .collect()
        }
    }

    #[tokio::test]
    async fn source_batch_poll_records_one_duration() {
        let mut source = poll_stage(8);
        source.poll(3, std::time::Instant::now());
        source.drain().await;
        assert!(source.pending.is_empty());
        let timing = source.timing();
        assert_eq!(timing.success.processing_time_count, 1);
        let times = source.records().await;
        assert_eq!(times.len(), 3);
        assert!(times[..2].iter().all(Option::is_none));
        assert!(times[2].is_some());
    }

    #[tokio::test]
    async fn source_poll_credit_wait_counts_duration() {
        let wait = std::time::Duration::from_millis(60);
        let mut source = poll_stage(2);
        source
            .registry
            .writer(source.stage)
            .reserve(2)
            .expect("fill the window")
            .commit(2);
        source.poll(2, std::time::Instant::now());
        source.drain().await;
        assert_eq!(source.pending.len(), 2);
        tokio::time::sleep(wait).await;
        source
            .registry
            .reader(source.stage, source.downstream)
            .ack_consumed(2);
        while !source.pending.is_empty() {
            source.drain().await;
        }
        let timing = source.timing();
        assert_eq!(timing.success.processing_time_count, 1);
        assert!(timing.success.processing_time_sum_nanos >= wait.as_nanos() as u64);
        let times = source.records().await;
        assert!(times[0].is_none());
        assert!(times[1].unwrap() >= obzenflow_core::time::MetricsDuration::from_millis(60));
    }
}
