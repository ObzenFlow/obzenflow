// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Supervisor-owned parked continuation for descriptor-bounded generated
//! direct effects.

use super::TransformSupervisor;
use crate::backpressure::DirectFactAdmission;
use crate::effects::EffectInvocationContext;
use crate::messaging::DeliveredRecord;
use crate::metrics::instrumentation::{process_with_instrumentation, work_status, HeldInput};
use crate::stages::common::handler_error::{HandlerError, StageFatal};
use crate::stages::common::handlers::transform::traits::UnifiedTransformHandler;
use crate::stages::common::heartbeat::HeartbeatProcessingGuard;
use crate::stages::common::supervision::backpressure_drain::{
    acquire_direct_fact_lease, drain_one_pending, DirectFactLeaseRequest, DrainOutcome,
    DrainRequest, PendingOutput,
};
use crate::stages::common::supervision::error_routing::{
    error_row_in_scope, processing_failed, route_to_error_journal,
};
use crate::stages::common::supervision::output_committer::{
    commit_framework_observability_events, is_framework_middleware_observability_event,
    FrameworkObservabilityCommit,
};
use crate::stages::common::supervision::stage_fatal::{record_stage_fatal, StageFatalCommit};
use crate::stages::observer::dispatch::{
    run_after_handler_observers, run_before_handler_observers,
};
use crate::stages::transform::fsm::{
    DirectFactContinuation, DirectFactContinuationStart, DirectFactPollState, TransformEvent,
    TransformResources,
};
use crate::supervised_base::EventLoopDirective;
use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::event::status::processing_status::{ErrorKind, ProcessingStatus};
use obzenflow_core::event::{ChainPayload, StageFatalCode, StageFatalReason};
use obzenflow_core::journal::AppendOptions;
use obzenflow_core::metrics::WorkStatus;
use obzenflow_core::{ChainEvent, MiddlewareExecutionScope, StageId};
use std::collections::VecDeque;
use std::sync::Arc;
use std::task::Poll;

fn direct_fatal(
    code: StageFatalCode,
    reason: StageFatalReason,
    detail: impl Into<String>,
) -> StageFatal {
    StageFatal::new(code, reason, detail)
}

/// Install a frozen continuation when this exact physical input is named by
/// the descriptor's generated direct-fact plan.
pub(super) async fn start_if_eligible<
    H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
>(
    ctx: &mut TransformResources<H>,
    envelope: &DeliveredRecord<ChainPayload>,
    upstream_stage: Option<StageId>,
    input_position: Option<crate::messaging::upstream_subscription::StageInputPosition>,
    scope: MiddlewareExecutionScope,
    flow_context: &FlowContext,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let Some(bound) = ctx.direct_fact_plan.bound_for(&envelope.event_type()) else {
        return Ok(false);
    };
    if ctx.direct_fact_continuation.is_some() {
        return Err("generated direct-fact continuation slot is already occupied".into());
    }
    let input_position = input_position.ok_or_else(|| {
        "generated direct-fact input has no deterministic stage input position".to_string()
    })?;
    let stage = ctx
        .stage_constants
        .clone()
        .ok_or_else(|| "generated direct-fact input has no stage writer id".to_string())?;
    let writer_id = stage.writer_id;

    run_before_handler_observers(
        &ctx.observers,
        ctx.flow_id,
        flow_context,
        scope,
        envelope.view(),
        input_position,
    );

    let admission = DirectFactAdmission::new(envelope.event_type().into(), bound);
    let effect_writer = ctx
        .backpressure_writer
        .clone()
        .with_direct_fact_admission(admission.clone());
    let handler = ctx
        .handler
        .as_ref()
        .expect("handler available before cleanup")
        .clone();
    let handler_heartbeat_state = ctx
        .heartbeat
        .as_ref()
        .map(|heartbeat| heartbeat.state.clone());
    let instrumentation = ctx.instrumentation.clone();
    let future_envelope = envelope.clone();
    let error_envelope = envelope.clone();
    let lineage = ctx.lineage_policy;
    let error_flow_context = Arc::clone(&ctx.flow_context);
    let event = envelope.authored();
    let event_id = event.id;
    let effect_context = EffectInvocationContext {
        stage,
        input_seq: input_position,
        parent: future_envelope,
        backpressure_writer: effect_writer,
        emit_enabled: true,
        effect_boundary: None,
    };
    let instrumentation_for_future = instrumentation.clone();
    let future = Box::pin(async move {
        process_with_instrumentation(&instrumentation_for_future, || async move {
            let _processing = handler_heartbeat_state.as_ref().map(|state| {
                HeartbeatProcessingGuard::new(state.clone(), upstream_stage, event_id)
            });
            match handler.process(event, Some(effect_context), scope).await {
                Ok(outputs) => {
                    if let Some(state) = &handler_heartbeat_state {
                        state.record_last_consumed(event_id);
                    }
                    Ok(outputs)
                }
                Err(error) if error.is_fatal() => {
                    Err(Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
                }
                Err(error) => {
                    let error_event = processing_failed(
                        writer_id,
                        &error_flow_context,
                        error_envelope.view(),
                        &error,
                        lineage,
                    );
                    if let Some(state) = &handler_heartbeat_state {
                        state.record_last_consumed(event_id);
                    }
                    Ok(vec![error_event])
                }
            }
        })
        .await
    });

    let poll_state = if scope == MiddlewareExecutionScope::LiveHandler {
        DirectFactPollState::FreshUnpolled
    } else {
        DirectFactPollState::DrivingReconstruction
    };
    ctx.direct_fact_continuation = Some(DirectFactContinuation::new(
        DirectFactContinuationStart {
            envelope: envelope.clone(),
            upstream_stage,
            input_position: Some(input_position),
            scope,
            admission,
            poll_state,
        },
        future,
    ));
    Ok(true)
}

async fn close_and_track<
    H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
>(
    sup: &mut TransformSupervisor<H>,
    continuation: &DirectFactContinuation,
) -> Result<(), String> {
    let committed = continuation.admission.close()?;
    if let Some(subscription) = sup.subscription.as_mut() {
        for _ in 0..committed {
            subscription.track_output_event();
        }
    }
    Ok(())
}

fn acknowledge<H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static>(
    ctx: &TransformResources<H>,
    upstream: Option<StageId>,
) {
    let Some(upstream) = upstream else {
        return;
    };
    if let Some(reader) = ctx.backpressure_readers.get(&upstream) {
        reader.ack_consumed(1);
    } else {
        tracing::warn!(
            stage_name = %ctx.stage_name,
            upstream = ?upstream,
            "Generated continuation acknowledgement skipped: missing reader handle"
        );
    }
}

async fn hold<H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static>(
    sup: &mut TransformSupervisor<H>,
    continuation: DirectFactContinuation,
) -> Result<EventLoopDirective<TransformEvent<H>>, Box<dyn std::error::Error + Send + Sync>> {
    close_and_track(sup, &continuation).await?;
    Ok(EventLoopDirective::Transition(
        TransformEvent::RecordingEnded,
    ))
}

async fn fail<H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static>(
    sup: &mut TransformSupervisor<H>,
    ctx: &mut TransformResources<H>,
    continuation: DirectFactContinuation,
    held: Option<HeldInput>,
    fatal: StageFatal,
) -> Result<EventLoopDirective<TransformEvent<H>>, Box<dyn std::error::Error + Send + Sync>> {
    close_and_track(sup, &continuation).await?;
    if let Some(held) = held {
        held.fail(&ctx.instrumentation);
    }
    let writer_id = ctx
        .writer_id
        .ok_or_else(|| "fatal generated input has no stage writer id".to_string())?;
    record_stage_fatal(
        &fatal,
        StageFatalCommit {
            error_journal: &ctx.error_journal,
            writer_id,
            stage_id: ctx.stage_id,
            stage_key: &ctx.stage_name,
            input_position: continuation.input_position,
            parent: Some(&continuation.envelope),
            lineage: ctx.lineage_policy,
        },
    )
    .await?;
    acknowledge(ctx, continuation.upstream_stage);
    if let Some(heartbeat) = &ctx.heartbeat {
        heartbeat
            .state
            .record_last_consumed(continuation.envelope.envelope.provenance.event.id);
    }
    Ok(EventLoopDirective::Transition(TransformEvent::Error(
        fatal.detail,
    )))
}

async fn finish_success<
    H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
>(
    sup: &mut TransformSupervisor<H>,
    ctx: &mut TransformResources<H>,
    continuation: DirectFactContinuation,
    flow_context: &FlowContext,
    transformed_events: Vec<ChainEvent>,
) -> Result<EventLoopDirective<TransformEvent<H>>, Box<dyn std::error::Error + Send + Sync>> {
    let input_position = continuation
        .input_position
        .ok_or("generated direct-fact continuation has no deterministic stage input position")?;
    run_after_handler_observers(
        &ctx.observers,
        ctx.flow_id,
        flow_context,
        continuation.scope,
        continuation.envelope.view(),
        input_position,
        transformed_events.as_slice(),
    );

    let held = HeldInput::new(continuation.started, work_status(&transformed_events));
    let mut pending = VecDeque::<PendingOutput>::new();
    for event in transformed_events {
        let is_error_row = matches!(event.processing.status, ProcessingStatus::Error { .. });
        if event.consumes_data_credit() && !is_error_row {
            return fail(
                sup,
                ctx,
                continuation,
                Some(held),
                direct_fatal(
                    StageFatalCode::Protocol,
                    StageFatalReason::ProtocolInputIntegrity,
                    format!(
                        "generated direct handler returned Data '{}' outside its affine lease",
                        event.event_type()
                    ),
                ),
            )
            .await;
        }
        if is_framework_middleware_observability_event(&event) {
            if let Err(error) = commit_framework_observability_events(
                vec![event],
                FrameworkObservabilityCommit {
                    flow_context,
                    data_journal: &ctx.data_journal,

                    instrumentation: Some(&ctx.instrumentation),
                    heartbeat_state: ctx.heartbeat.as_ref().map(|heartbeat| &heartbeat.state),
                    backpressure_writer: &ctx.backpressure_writer,
                    parent: Some(&continuation.envelope),
                    observer_scope: continuation.scope,
                },
            )
            .await
            {
                return fail(
                    sup,
                    ctx,
                    continuation,
                    Some(held),
                    direct_fatal(
                        StageFatalCode::Journal,
                        StageFatalReason::JournalFailure,
                        format!("generated observability commit failed: {error}"),
                    ),
                )
                .await;
            }
            continue;
        }
        if let ProcessingStatus::Error { kind, .. } = &event.processing.status {
            ctx.instrumentation
                .record_error(kind.clone().unwrap_or(ErrorKind::Unknown));
        }
        let event = error_row_in_scope(event, continuation.scope);
        if route_to_error_journal(&event) {
            if let Err(error) = crate::supervised_base::publication::append(
                &ctx.error_journal,
                event,
                AppendOptions::from_record(Some(&continuation.envelope))?,
            )
            .await
            {
                return fail(
                    sup,
                    ctx,
                    continuation,
                    Some(held),
                    direct_fatal(
                        StageFatalCode::Journal,
                        StageFatalReason::JournalFailure,
                        format!("generated error-journal append failed: {error}"),
                    ),
                )
                .await;
            }
        } else {
            pending.push_back(PendingOutput {
                causal: crate::supervised_base::publication::capture(),
                event,
                scope: continuation.scope,
                held: None,
            });
        }
    }
    match pending.back_mut() {
        Some(last) => last.held = Some(held),
        None => held.release(&ctx.instrumentation),
    }

    while let Some(output) = pending.pop_front() {
        match drain_one_pending(DrainRequest {
            pending: output,
            flow_context,
            stage_id: sup.stage_id,
            heartbeat_state: ctx.heartbeat.as_ref().map(|heartbeat| &heartbeat.state),
            data_journal: &ctx.data_journal,
            pending_parent: Some(&continuation.envelope),
            instrumentation: &ctx.instrumentation,
            backpressure_writer: &ctx.backpressure_writer,
            backpressure_pulse: &mut ctx.backpressure_pulse,
            backpressure_stall: &mut ctx.backpressure_stall,
            output_contract: Some(&ctx.output_contract),
            pending_outputs: &mut pending,
        })
        .await
        {
            Ok(DrainOutcome::Committed { was_data: false }) => {}
            Ok(DrainOutcome::Committed { was_data: true }) => {
                unreachable!("generated returned Data was rejected before the pending drain")
            }
            Ok(DrainOutcome::BackedOff) => {
                unreachable!("non-Data generated output cannot be blocked by backpressure")
            }
            Err(error) => {
                let held = pending.iter_mut().find_map(|output| output.held.take());
                return fail(
                    sup,
                    ctx,
                    continuation,
                    held,
                    direct_fatal(
                        StageFatalCode::Journal,
                        StageFatalReason::JournalFailure,
                        format!("generated non-Data output commit failed: {error}"),
                    ),
                )
                .await;
            }
        }
    }

    close_and_track(sup, &continuation).await?;
    if let Some(heartbeat) = &ctx.heartbeat {
        heartbeat
            .state
            .record_last_consumed(continuation.envelope.envelope.provenance.event.id);
    }
    acknowledge(ctx, continuation.upstream_stage);
    Ok(EventLoopDirective::Continue)
}

/// Drive the one occupied generated slot. Both Running and Draining call this
/// before polling another subscription event.
pub(super) async fn service<
    H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
>(
    sup: &mut TransformSupervisor<H>,
    ctx: &mut TransformResources<H>,
    flow_context: &FlowContext,
) -> Result<EventLoopDirective<TransformEvent<H>>, Box<dyn std::error::Error + Send + Sync>> {
    let mut continuation = ctx
        .direct_fact_continuation
        .take()
        .expect("service is called only for an occupied generated continuation");
    crate::supervised_base::publication::with_snapshot(continuation.causal.clone(), Box::pin(async {
    if continuation.admission.event_type().as_str() != continuation.envelope.event_type() {
        let observed = continuation.envelope.event_type();
        let expected = continuation.admission.event_type().as_str().to_string();
        let held = HeldInput::new(continuation.started, WorkStatus::Error);
        return fail(
            sup,
            ctx,
            continuation,
            Some(held),
            direct_fatal(
                StageFatalCode::Configuration,
                StageFatalReason::ConfigurationInvariant,
                format!(
                    "generated direct-fact plan/input mismatch: expected '{expected}', observed '{observed}'"
                ),
            ),
        )
        .await;
    }

    loop {
        match continuation.poll_state {
            DirectFactPollState::FreshUnpolled | DirectFactPollState::ResumeAtLiveBarrier => {
                let acquisition = acquire_direct_fact_lease(DirectFactLeaseRequest {
                    writer: &ctx.backpressure_writer,
                    bound: continuation.admission.bound(),
                    stage_id: ctx.stage_id,
                    flow_context,
                    data_journal: &ctx.data_journal,
                    instrumentation: &ctx.instrumentation,
                    backpressure_pulse: &mut ctx.backpressure_pulse,
                    backpressure_stall: &mut ctx.backpressure_stall,
                    heartbeat_state: ctx.heartbeat.as_ref().map(|heartbeat| &heartbeat.state),
                })
                .await;
                let lease = match acquisition {
                    Ok(Some(lease)) => lease,
                    Ok(None) => {
                        ctx.direct_fact_continuation = Some(continuation);
                        return Ok(EventLoopDirective::Continue);
                    }
                    Err(error) => {
                        let message = error.to_string();
                        let (code, reason) = if message.contains("OBZENFLOW_BACKPRESSURE_DISABLED")
                        {
                            (
                                StageFatalCode::Configuration,
                                StageFatalReason::ConfigurationInvariant,
                            )
                        } else if message.contains("backpressure.stalled") {
                            (
                                StageFatalCode::Resource,
                                StageFatalReason::ResourceExhaustion,
                            )
                        } else {
                            (
                                StageFatalCode::Coordination,
                                StageFatalReason::CoordinationFailure,
                            )
                        };
                        let held = HeldInput::new(continuation.started, WorkStatus::Error);
                        return fail(
                            sup,
                            ctx,
                            continuation,
                            Some(held),
                            direct_fatal(code, reason, message),
                        )
                        .await;
                    }
                };
                if let Err(message) = continuation.admission.grant(lease) {
                    let held = HeldInput::new(continuation.started, WorkStatus::Error);
                    return fail(
                        sup,
                        ctx,
                        continuation,
                        Some(held),
                        direct_fatal(
                            StageFatalCode::Coordination,
                            StageFatalReason::CoordinationFailure,
                            message,
                        ),
                    )
                    .await;
                }
                continuation.poll_state = DirectFactPollState::LiveLeased;
            }
            DirectFactPollState::DrivingReconstruction | DirectFactPollState::LiveLeased => {
                match continuation.poll_once().await {
                    Poll::Ready(Ok(events)) => {
                        return finish_success(sup, ctx, continuation, flow_context, events).await;
                    }
                    Poll::Ready(Err(error)) => {
                        if error
                            .downcast_ref::<HandlerError>()
                            .is_some_and(HandlerError::is_held)
                        {
                            return hold(sup, continuation).await;
                        }
                        let fatal = error
                            .downcast_ref::<HandlerError>()
                            .and_then(HandlerError::as_fatal)
                            .cloned()
                            .unwrap_or_else(|| {
                                direct_fatal(
                                    StageFatalCode::Coordination,
                                    StageFatalReason::CoordinationFailure,
                                    format!("generated handler future failed: {error}"),
                                )
                            });
                        let held = HeldInput::new(continuation.started, WorkStatus::Error);
                        return fail(sup, ctx, continuation, Some(held), fatal).await;
                    }
                    Poll::Pending => {
                        if continuation.admission.is_requested() {
                            continuation.poll_state = DirectFactPollState::ResumeAtLiveBarrier;
                            continue;
                        }
                        continuation.wait_one_ready_chunk().await;
                        ctx.direct_fact_continuation = Some(continuation);
                        return Ok(EventLoopDirective::Continue);
                    }
                }
            }
        }
    }
    })).await
}
