// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Child results are authoritative. These decisions aggregate them and select
//! the pipeline's own work without inspecting child journals.

use super::context::StopRequestOutcome;
use super::guards::{invalid_input, require_phase};
use super::{
    PipelineAction as A, PipelineContext as C, PipelineFsmEvent as E, PipelineFsmState as S,
    PublicationStep,
};
use crate::pipeline::metrics::compute_flow_lifecycle_metrics;
use crate::pipeline::termination::ExecutionOutcome;
use crate::pipeline::FlowStopMode;
use crate::stages::common::stage_handle::{
    StageAck, StageError, StageMilestone, STOP_REASON_RECORDING_ENDED, STOP_REASON_TIMEOUT,
};
use crate::stages::common::stage_lifecycle::{LifecycleExit, StageSnapshot};
use crate::supervised_base::handler_supervised::SupervisorAction as H;
use crate::supervised_base::publication;
use futures::future::BoxFuture;
use obzenflow_core::event::payloads::supervisor_transition::SupervisorTransitionFact;
use obzenflow_core::event::types::{DurationMs, ViolationCause};
use obzenflow_core::event::{
    PipelineCancellationCause, PipelineStopAdmission, SystemEvent, SystemEventFactory,
};
use obzenflow_core::StageId;
use obzenflow_fsm::{FsmError, Transition};
use obzenflow_topology::StageType;

pub(super) type Change = Transition<S, A>;
pub(super) type Decision<'a> = BoxFuture<'a, Result<Change, FsmError>>;
fn change(state: S, actions: Vec<A>) -> Change {
    Transition {
        next_state: state,
        actions,
    }
}
fn decided<'a>(transition: Change) -> Decision<'a> {
    Box::pin(async move { Ok(transition) })
}
fn factory(ctx: &C) -> SystemEventFactory {
    SystemEventFactory::new(ctx.system_id)
}
fn record(from: &S, event: &E, to: &S) -> A {
    A::RecordTransition(SupervisorTransitionFact {
        from_state: from.into(),
        event: event.into(),
        to_state: to.into(),
    })
}
fn publish(event: SystemEvent, step: PublicationStep) -> A {
    A::Publish {
        event: Box::new(event),
        step,
    }
}
/// Publish reconstruction completion once no stage of a resumed run is still
/// reconstructing (FLOWIP-134i B6): each crossed into the resume generation
/// or completed before any stop.
fn reconstruction_progress(state: &S, ctx: &mut C) -> Vec<A> {
    if !matches!(state, S::Running | S::Draining) {
        return Vec::new();
    }
    let Some(control) = ctx
        .runtime_execution
        .as_ref()
        .and_then(|execution| execution.resume_control())
    else {
        return Vec::new();
    };
    let generation = control.resume_generation();
    let Some(progress) = ctx.reconstruction.as_mut() else {
        return Vec::new();
    };
    progress
        .pending
        .retain(|stage| !control.stage_is_live(*stage));
    if !progress.pending.is_empty() {
        return Vec::new();
    }
    ctx.reconstruction = None;
    vec![publish(
        factory(ctx).pipeline_reconstruction_completed(generation.0),
        PublicationStep::Evidence,
    )]
}

pub(super) fn stages_crossed<'a>(state: &'a S, _: &'a E, ctx: &'a mut C) -> Decision<'a> {
    let actions = reconstruction_progress(state, ctx);
    decided(change(state.clone(), actions))
}

fn catch_up_progress(state: &S, ctx: &mut C) -> Vec<A> {
    if !matches!(state, S::Running | S::Draining) {
        return Vec::new();
    }
    let Some(sinks) = ctx.catch_up.as_mut() else {
        return Vec::new();
    };
    let caught_up = sinks.take_caught_up();
    let ends_run = sinks.ends_run();
    let mut actions = Vec::new();
    if let Some(stages) = caught_up {
        actions.push(publish(
            factory(ctx).pipeline_sinks_caught_up(stages),
            PublicationStep::Evidence,
        ));
    }
    if ends_run {
        actions.push(A::Host(H::Emit(E::RecordingEnded)));
    }
    actions
}

fn observe_report(ctx: &mut C, ack: &StageAck) -> Result<(), FsmError> {
    if ctx.outstanding_children.contains(&ack.stage_id) {
        return observe(ctx, ack.stage_id, &ack.snapshot);
    }
    publication::incorporate(&ack.snapshot.causal_context)
        .map_err(|error| FsmError::HandlerError(error.to_string()))
}

pub(super) fn child_held<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        let E::ChildHeld(ack) = event else {
            return Err(invalid_input(state, event));
        };
        observe_report(ctx, ack)?;
        if let Some(sinks) = ctx.catch_up.as_mut() {
            sinks.hold(ack.stage_id);
        }
        let actions = catch_up_progress(state, ctx);
        Ok(change(state.clone(), actions))
    })
}

pub(super) fn child_caught_up<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        let E::ChildCaughtUp(ack) = event else {
            return Err(invalid_input(state, event));
        };
        observe_report(ctx, ack)?;
        if let Some(sinks) = ctx.catch_up.as_mut() {
            sinks.catch_up(ack.stage_id);
        }
        let actions = catch_up_progress(state, ctx);
        Ok(change(state.clone(), actions))
    })
}

fn observe(ctx: &mut C, stage: StageId, snapshot: &StageSnapshot) -> Result<(), FsmError> {
    publication::incorporate(&snapshot.causal_context)
        .map_err(|error| FsmError::HandlerError(error.to_string()))?;
    ctx.stage_lifecycle_metrics
        .insert(stage, (*snapshot.accounting).clone());
    Ok(())
}

pub(super) fn unhandled<'a>(
    state: &'a S,
    event: &'a E,
    _: &'a mut C,
) -> BoxFuture<'a, Result<(), FsmError>> {
    Box::pin(async move {
        // Late observation and completed publication results do not replay work.
        // Duplicate commands are admitted and interpreted here by the owner FSM.
        match event {
            E::Start
            | E::Cancel
            | E::GracefulStop { .. }
            | E::Abort { .. }
            | E::ObservationEnded
            | E::ChildAcknowledged(_)
            | E::MetricsReady(_)
            | E::RegistrationCompleted
            | E::ReadyPublished
            | E::StartPublished
            | E::RunningPublished
            | E::TerminalPublished
            | E::StagesCrossed
            | E::RecordingEnded
            | E::ChildHeld(_)
            | E::ChildCaughtUp(_)
            | E::MetricsExited(_) => Ok(()),
            _ => Err(invalid_input(state, event)),
        }
    })
}

pub(super) fn bootstrap<'a>(state: &'a S, event: &'a E, _: &'a mut C) -> Decision<'a> {
    let next_state = S::Registering;
    let actions = vec![
        A::ObserveChildren,
        A::Register,
        record(state, event, &next_state),
    ];
    decided(change(next_state, actions))
}
pub(super) fn registered<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    if ctx.topology.num_stages() == 0
        || ctx.stage_supervisors.len() + ctx.source_supervisors.len() != ctx.topology.num_stages()
    {
        return decided(fail_children(
            state,
            event,
            ctx,
            "Stage count mismatch between supervisors and topology".into(),
            None,
        ));
    }
    if ctx.stage_supervisors.is_empty() {
        return decided(fail_children(
            state,
            event,
            ctx,
            "source-only topologies are unsupported".into(),
            None,
        ));
    }
    let next_state = S::InitializingStages;
    let actions = vec![record(state, event, &next_state), A::InitialiseStages];
    decided(change(next_state, actions))
}
pub(super) fn initialized<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        require_phase(state, event, ctx)?;
        let next_state = S::StartingConsumers;
        let actions = vec![record(state, event, &next_state), A::StartConsumers];
        Ok(change(next_state, actions))
    })
}
pub(super) fn consumers_started<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        require_phase(state, event, ctx)?;
        let next_state = S::PublishingReady;
        let actions = vec![
            record(state, event, &next_state),
            publish(
                factory(ctx).pipeline_ready_for_run(Some(ctx.topology.num_stages())),
                PublicationStep::Ready,
            ),
        ];
        Ok(change(next_state, actions))
    })
}
pub(super) fn ready_published<'a>(state: &'a S, event: &'a E, _: &'a mut C) -> Decision<'a> {
    let next_state = S::ReadyForRun;
    let actions = vec![record(state, event, &next_state)];
    decided(change(next_state, actions))
}
pub(super) fn start<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    ctx.run_clock.start_at(std::time::Instant::now());
    let next_state = S::PublishingStart;
    let actions = vec![
        record(state, event, &next_state),
        publish(factory(ctx).pipeline_starting(), PublicationStep::Start),
    ];
    decided(change(next_state, actions))
}
pub(super) fn start_published<'a>(state: &'a S, event: &'a E, _: &'a mut C) -> Decision<'a> {
    let next_state = S::StartingSources;
    let actions = vec![record(state, event, &next_state), A::StartSources];
    decided(change(next_state, actions))
}
pub(super) fn sources_started<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        require_phase(state, event, ctx)?;
        let next_state = S::PublishingRunning;
        let actions = vec![
            record(state, event, &next_state),
            publish(factory(ctx).pipeline_running(), PublicationStep::Running),
        ];
        Ok(change(next_state, actions))
    })
}
pub(super) fn running_published<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    let next_state = S::Running;
    let mut actions = vec![record(state, event, &next_state)];
    // Sources may have crossed before the run was published as running.
    actions.extend(reconstruction_progress(&next_state, ctx));
    actions.extend(catch_up_progress(&next_state, ctx));
    decided(change(next_state, actions))
}
pub(super) fn sources_completed<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        require_phase(state, event, ctx)?;
        let next_state = S::Draining;
        let actions = vec![record(state, event, &next_state)];
        Ok(change(next_state, actions))
    })
}

pub(super) fn acknowledge<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        let E::ChildAcknowledged(ack) = event else {
            return Err(invalid_input(state, event));
        };
        let expected = match state {
            S::InitializingStages => StageMilestone::Initialized,
            _ => StageMilestone::Started,
        };
        if ack.milestone == expected && ctx.outstanding_milestones.remove(&ack.stage_id.into()) {
            observe(ctx, ack.stage_id, &ack.snapshot)?;
        }
        Ok(change(state.clone(), vec![]))
    })
}
pub(super) fn metrics_ready<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        let E::MetricsReady(ack) = event else {
            return Err(invalid_input(state, event));
        };
        if let Some(writer) = ctx.resources.metrics.writer_id() {
            ctx.outstanding_milestones.remove(&writer);
        }
        publication::incorporate(&ack.snapshot.causal_context)
            .map_err(|e| FsmError::HandlerError(e.to_string()))?;
        Ok(change(state.clone(), vec![]))
    })
}

fn fail_children(
    state: &S,
    event: &E,
    ctx: &mut C,
    message: String,
    violation: Option<ViolationCause>,
) -> Change {
    ctx.termination.fail(message, violation);
    let cause = ctx
        .termination
        .failure
        .as_ref()
        .expect("failure selected")
        .reason
        .clone();
    // An admitted graceful-stop deadline still bounds cleanup (FLOWIP-134i B19).
    let cleanup = tokio::time::Instant::now() + super::context::stop_drain_timeout();
    let bound = match (&ctx.stop_intent.mode, ctx.stop_intent.deadline) {
        (Some(FlowStopMode::Graceful { .. }), Some(graceful)) => cleanup.min(graceful),
        _ => cleanup,
    };
    ctx.cleanup_deadline = Some(ctx.cleanup_deadline.map_or(bound, |at| at.min(bound)));
    let next_state = S::FailingChildren { cause };
    let mut actions = Vec::new();
    if !matches!(state, S::PublishingFinalMarker) {
        actions.push(record(state, event, &next_state));
    }
    actions.push(A::CancelChildren);
    change(next_state, actions)
}
pub(super) fn failure<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        let (message, violation) = match event {
            E::ChildFailed(failure) => {
                observe(ctx, failure.stage_id, &failure.snapshot)?;
                if matches!(state, S::CancellingChildren | S::FailingChildren { .. })
                    && matches!(failure.cause, StageError::Aborted)
                {
                    return Ok(change(state.clone(), vec![]));
                }
                (
                    format!("Stage {}: {}", failure.stage_id, failure.cause),
                    failure
                        .cause
                        .contract_failure()
                        .map(|failure| failure.cause.clone()),
                )
            }
            E::Abort { reason } => (format!("Force abort: {reason}"), None),
            E::OperationalFailure { message } => {
                ctx.resources
                    .retain_failure(Box::new(std::io::Error::other(message.clone())));
                (message.clone(), None)
            }
            _ => return Err(invalid_input(state, event)),
        };
        if matches!(state, S::FailingChildren { .. }) {
            return Ok(change(state.clone(), vec![]));
        }
        Ok(fail_children(state, event, ctx, message, violation))
    })
}
pub(super) fn child_exited<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        let E::ChildExited(exit) = event else {
            return Err(invalid_input(state, event));
        };
        if !ctx.outstanding_children.remove(&exit.stage_id) {
            return Ok(change(state.clone(), vec![]));
        }
        observe(ctx, exit.stage_id, exit.outcome.snapshot())?;
        match &exit.outcome {
            LifecycleExit::Completed(_) => {
                ctx.completed_stages.insert(exit.stage_id);
                // Completing before any stop finished its recorded input.
                if !ctx.stop_intent.requested {
                    if let Some(progress) = ctx.reconstruction.as_mut() {
                        progress.pending.remove(&exit.stage_id);
                    }
                }
            }
            LifecycleExit::Cancelled { .. }
                if matches!(state, S::CancellingChildren | S::FailingChildren { .. }) => {}
            _ if matches!(state, S::FailingChildren { .. }) => {}
            LifecycleExit::Failed(failure) => {
                return Ok(fail_children(
                    state,
                    event,
                    ctx,
                    format!("Stage {} terminated: {}", exit.stage_id, failure.cause),
                    failure
                        .cause
                        .contract_failure()
                        .map(|failure| failure.cause.clone()),
                ))
            }
            _ => {
                return Ok(fail_children(
                    state,
                    event,
                    ctx,
                    format!("Stage {} terminated: {:?}", exit.stage_id, exit.outcome),
                    None,
                ))
            }
        }
        let actions = reconstruction_progress(state, ctx);
        Ok(change(state.clone(), actions))
    })
}

pub(super) fn stop<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        let (mode, reason) = match event {
            E::GracefulStop { timeout } => (FlowStopMode::Graceful { timeout: *timeout }, None),
            E::Cancel => (FlowStopMode::Cancel, None),
            E::RecordingEnded => (
                FlowStopMode::Cancel,
                Some(STOP_REASON_RECORDING_ENDED.to_owned()),
            ),
            E::GracefulStopExpired if ctx.stop_intent.timeout_due() => {
                (FlowStopMode::Cancel, Some(STOP_REASON_TIMEOUT.to_owned()))
            }
            _ => return Err(invalid_input(state, event)),
        };
        let StopRequestOutcome::Applied { mode, reason_label } =
            ctx.stop_intent.apply_request(mode, reason)
        else {
            return Ok(change(state.clone(), vec![]));
        };
        tracing::info!(%reason_label, ?mode, "Pipeline stop admitted");
        let cancel =
            matches!(mode, FlowStopMode::Cancel) || !matches!(state, S::Running | S::Draining);
        let admission = match mode {
            FlowStopMode::Graceful { timeout } => PipelineStopAdmission::Graceful {
                timeout_ms: DurationMs(timeout.as_millis().min(u64::MAX as u128) as u64),
            },
            FlowStopMode::Cancel => PipelineStopAdmission::Cancel {
                cause: if ctx.stop_intent.reason.as_deref() == Some(STOP_REASON_TIMEOUT) {
                    PipelineCancellationCause::GracefulTimeout
                } else {
                    PipelineCancellationCause::Requested
                },
            },
        };
        let (next_state, kept) = if cancel {
            (
                S::CancellingChildren,
                matches!(state, S::CancellingChildren),
            )
        } else {
            (S::Draining, matches!(state, S::Draining))
        };
        let mut actions = Vec::new();
        if !kept {
            actions.push(record(state, event, &next_state));
        }
        actions.push(if cancel {
            A::CancelChildren
        } else {
            A::StopSources
        });
        actions.push(publish(
            factory(ctx).pipeline_stop_admitted(admission),
            PublicationStep::Stop,
        ));
        if cancel {
            ctx.cleanup_deadline = Some(
                tokio::time::Instant::now()
                    + if matches!(event, E::GracefulStopExpired) {
                        std::time::Duration::ZERO
                    } else {
                        super::context::stop_drain_timeout()
                    },
            );
        }
        Ok(change(next_state, actions))
    })
}
pub(super) fn expire_children<'a>(state: &'a S, _: &'a E, ctx: &'a mut C) -> Decision<'a> {
    ctx.cleanup_deadline = None;
    decided(change(state.clone(), vec![A::AbortRemainingChildren]))
}

fn selected_outcome(ctx: &C) -> ExecutionOutcome {
    if let Some(failure) = &ctx.termination.failure {
        return ExecutionOutcome::Failed(failure.clone());
    }
    if ctx.run_clock.started().is_none() {
        return ExecutionOutcome::NotStarted;
    }
    if matches!(ctx.stop_intent.mode, Some(FlowStopMode::Cancel))
        || (ctx.stop_intent.requested
            && ctx
                .topology
                .stages()
                .any(|stage| matches!(stage.stage_type, StageType::InfiniteSource)))
    {
        ExecutionOutcome::Cancelled {
            reason: ctx.stop_intent.reason_label(),
        }
    } else {
        ExecutionOutcome::Completed
    }
}
pub(super) fn children_settled<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        require_phase(state, event, ctx)?;
        ctx.cleanup_deadline = None;
        if ctx.resources.publications.first_failure().is_some() {
            let next_state = S::FinalizingMetrics;
            let actions = vec![
                record(state, event, &next_state),
                A::FinishChildren,
                A::FinalizeMetrics,
                A::CancelMetrics,
            ];
            return Ok(change(next_state, actions));
        }
        let outcome = selected_outcome(ctx);
        let finished = std::time::Instant::now();
        ctx.run_clock.finish_at(finished);
        let duration = DurationMs(
            ctx.run_clock
                .started()
                .map(|start| finished.saturating_duration_since(start).as_millis() as u64)
                .unwrap_or(0),
        );
        let metrics = compute_flow_lifecycle_metrics(ctx);
        let terminal = match &outcome {
            ExecutionOutcome::Completed => factory(ctx).pipeline_completed(duration, metrics),
            ExecutionOutcome::Cancelled { reason } => {
                factory(ctx).pipeline_cancelled(reason.clone(), duration, Some(metrics), None)
            }
            ExecutionOutcome::Failed(failure) => factory(ctx).pipeline_failed(
                failure.reason.clone(),
                duration,
                Some(metrics),
                failure.cause.clone(),
            ),
            ExecutionOutcome::NotStarted => factory(ctx).pipeline_not_started(),
        };
        let next_state = S::PublishingTerminal;
        let actions = vec![
            record(state, event, &next_state),
            A::FinishChildren,
            A::PublishTerminal {
                event: Box::new(terminal),
                outcome,
            },
        ];
        Ok(change(next_state, actions))
    })
}
pub(super) fn terminal_published<'a>(state: &'a S, event: &'a E, _: &'a mut C) -> Decision<'a> {
    let next_state = S::FinalizingMetrics;
    let actions = vec![record(state, event, &next_state), A::FinalizeMetrics];
    decided(change(next_state, actions))
}
pub(super) fn late_failure<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    let message = match event {
        E::OperationalFailure { message } => message.clone(),
        E::Abort { reason } => reason.clone(),
        E::ChildFailed(failure) => failure.cause.to_string(),
        _ => "Finalization failed".into(),
    };
    ctx.resources
        .retain_failure(Box::new(std::io::Error::other(message.clone())));
    let violation = match event {
        E::ChildFailed(failure) => failure
            .cause
            .contract_failure()
            .map(|failure| failure.cause.clone()),
        _ => None,
    };
    ctx.termination.fail(message, violation);
    decided(match state {
        S::PublishingTerminal => {
            let next_state = S::FinalizingMetrics;
            let actions = vec![
                record(state, event, &next_state),
                A::FinalizeMetrics,
                A::CancelMetrics,
            ];
            change(next_state, actions)
        }
        S::FinalizingMetrics => change(state.clone(), vec![A::CancelMetrics]),
        _ => change(state.clone(), vec![]),
    })
}
pub(super) fn metrics_exited<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        let E::MetricsExited(exit) = event else {
            return Err(invalid_input(state, event));
        };
        // The child's settled result includes its accepted final publications.
        // Incorporate that result before selecting the pipeline's final marker.
        publication::incorporate(&exit.snapshot().causal_context)
            .map_err(|error| FsmError::HandlerError(error.to_string()))?;
        match exit {
            LifecycleExit::Completed(_) => {}
            LifecycleExit::Cancelled { .. } if ctx.metrics_deadline.is_none() => {}
            _ => {
                let message = exit.result().unwrap_err().to_string();
                ctx.resources
                    .retain_failure(Box::new(std::io::Error::other(message.clone())));
                ctx.termination.fail(message, None);
            }
        }
        Ok(change(state.clone(), vec![]))
    })
}
pub(super) fn metrics_settled<'a>(state: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    Box::pin(async move {
        require_phase(state, event, ctx)?;
        ctx.metrics_deadline = None;
        let next_state = S::PublishingFinalMarker;
        let actions = vec![
            record(state, event, &next_state),
            A::Host(H::CloseMailbox),
            A::PublishFinalMarker,
        ];
        Ok(change(next_state, actions))
    })
}
pub(super) fn expire_metrics<'a>(state: &'a S, _: &'a E, ctx: &'a mut C) -> Decision<'a> {
    ctx.metrics_deadline = None;
    decided(change(state.clone(), vec![A::CancelMetrics]))
}
pub(super) fn finish<'a>(_: &'a S, event: &'a E, ctx: &'a mut C) -> Decision<'a> {
    if let E::FinalizationCompleted {
        error: Some(message),
    } = event
    {
        ctx.resources
            .retain_failure(Box::new(std::io::Error::other(message.clone())));
        ctx.termination.fail(message.clone(), None);
    }
    decided(change(
        S::Finished {
            outcome: selected_outcome(ctx),
        },
        vec![],
    ))
}
