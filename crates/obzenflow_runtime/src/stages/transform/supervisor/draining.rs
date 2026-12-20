// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Draining state event loop for the transform supervisor

use crate::effects::EffectInvocationContext;
use crate::messaging::PollResult;
use crate::metrics::instrumentation::{process_input_with_instrumentation, work_status, HeldInput};
use crate::stages::common::handlers::transform::traits::UnifiedTransformHandler;
use crate::stages::common::heartbeat::HeartbeatProcessingGuard;
use crate::stages::common::supervision::backpressure_drain::{
    drain_one_pending, DrainOutcome, DrainRequest,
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
use crate::supervised_base::EventLoopDirective;
use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::event::status::processing_status::{ErrorKind, ProcessingStatus};
use obzenflow_core::journal::AppendOptions;
use obzenflow_core::metrics::WorkStatus;
use obzenflow_core::WriterId;
use obzenflow_fsm::StateVariant;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use super::TransformSupervisor;
use crate::stages::transform::fsm::{TransformEvent, TransformResources, TransformState};

/// Dispatch a single event-loop iteration for the Draining state.
pub(super) async fn dispatch_draining<
    H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
>(
    sup: &mut TransformSupervisor<H>,
    state: &TransformState<H>,
    ctx: &mut TransformResources<H>,
) -> Result<EventLoopDirective<TransformEvent<H>>, Box<dyn std::error::Error + Send + Sync>> {
    if let Some(heartbeat) = &ctx.heartbeat {
        heartbeat.state.mark_draining();
    }

    let flow_context = Arc::clone(&ctx.flow_context);

    if sup.subscription.is_none() {
        sup.subscription = ctx.subscription.take();
    }

    dispatch_draining_inner(sup, state, ctx, &flow_context).await
}

async fn dispatch_draining_inner<
    H: UnifiedTransformHandler + Clone + std::fmt::Debug + Send + Sync + 'static,
>(
    sup: &mut TransformSupervisor<H>,
    state: &TransformState<H>,
    ctx: &mut TransformResources<H>,
    flow_context: &FlowContext,
) -> Result<EventLoopDirective<TransformEvent<H>>, Box<dyn std::error::Error + Send + Sync>> {
    if sup.subscription.is_some() {
        while let Some(pending) = ctx.pending_outputs.pop_front() {
            match drain_one_pending(DrainRequest {
                pending,
                flow_context,
                stage_id: sup.stage_id,
                heartbeat_state: ctx.heartbeat.as_ref().map(|h| &h.state),
                data_journal: &ctx.data_journal,
                pending_parent: ctx.pending_parent.as_ref(),
                instrumentation: &ctx.instrumentation,
                backpressure_writer: &ctx.backpressure_writer,
                backpressure_pulse: &mut ctx.backpressure_pulse,
                backpressure_stall: &mut ctx.backpressure_stall,
                output_contract: Some(&ctx.output_contract),
                pending_outputs: &mut ctx.pending_outputs,
            })
            .await?
            {
                DrainOutcome::Committed { was_data } => {
                    if was_data {
                        if let Some(subscription) = sup.subscription.as_mut() {
                            subscription.track_output_event();
                        }
                    }
                }
                DrainOutcome::BackedOff => return Ok(EventLoopDirective::Continue),
            }
        }

        if let Some(upstream) = ctx.pending_ack_upstream.take() {
            if let Some(reader) = ctx.backpressure_readers.get(&upstream) {
                reader.ack_consumed(1);
            }
        }
        ctx.pending_parent = None;
    }

    if ctx.direct_fact_continuation.is_some() {
        return super::direct_fact_continuation::service(sup, ctx, flow_context).await;
    }

    if sup.subscription.is_none() {
        return Ok(EventLoopDirective::Transition(
            TransformEvent::DrainComplete,
        ));
    };

    if ctx
        .sink_batch
        .as_ref()
        .is_some_and(super::sink_batch::SinkBatch::expired)
    {
        super::sink_batch::flush(ctx, flow_context).await?;
    }

    let poll_result = {
        let subscription = sup
            .subscription
            .as_mut()
            .expect("subscription presence checked above");
        subscription
            .poll_next_with_state(state.variant_name(), Some(&mut ctx.contract_state[..]))
            .await
    };

    match poll_result {
        PollResult::Event(mut envelope) => {
            tracing::trace!(
                stage_name = %ctx.stage_name,
                event_type = %envelope.event_type(),
                is_eof = envelope.is_eof(),
                "transform: draining received event from subscription"
            );

            let upstream_stage = sup
                .subscription
                .as_ref()
                .and_then(|subscription| subscription.last_delivered_upstream_stage());
            ctx.instrumentation.record_consumed(
                &envelope,
                upstream_stage.expect("delivered event must identify its upstream stage"),
            );

            let stage_input_position = sup
                .subscription
                .as_ref()
                .and_then(|subscription| subscription.last_delivered_stage_input_position());

            if let (Some(heartbeat), Some(upstream)) = (&ctx.heartbeat, upstream_stage) {
                if envelope.consumes_data_credit() {
                    heartbeat
                        .state
                        .record_data_read(upstream, envelope.envelope.provenance.event.id);
                }
            }

            if !envelope.consumes_data_credit() || envelope.is_control() {
                super::sink_batch::flush(ctx, flow_context).await?;
            }

            let suppress_event = sup
                .check_cycle_guard_data_event(
                    ctx,
                    &mut envelope,
                    upstream_stage,
                    "Failed to write cycle guard error event during drain",
                )
                .await?;

            if suppress_event {
                return Ok(EventLoopDirective::Continue);
            }

            if envelope.is_control() {
                tracing::debug!(
                    stage_name = %ctx.stage_name,
                    event_type = envelope.event_type(),
                    "Forwarding control event during draining"
                );

                // Do not forward EOF again during draining; it is forwarded after drain completes.
                if !envelope.is_eof() {
                    sup.forward_control_event_guarded(&envelope, &ctx.stage_name)
                        .await?;
                }

                return Ok(EventLoopDirective::Continue);
            }

            // Process data events (or pass through error-marked events).
            let observer_input_position = stage_input_position
                .ok_or("transform delivered data input without StageInputPosition during drain")?;
            // Generation None: drain follows the stage frontier (FLOWIP-120n).
            let scope =
                ctx.runtime_execution
                    .dispatch_scope(ctx.stage_id, stage_input_position, None);
            if ctx.sink_batch.is_some() {
                if let Some(event) = super::sink_batch::enqueue(
                    ctx,
                    flow_context,
                    envelope,
                    observer_input_position,
                    upstream_stage,
                    None,
                )
                .await?
                {
                    return Ok(EventLoopDirective::Transition(event));
                }
                return Ok(EventLoopDirective::Continue);
            }
            if super::direct_fact_continuation::start_if_eligible(
                ctx,
                &envelope,
                upstream_stage,
                stage_input_position,
                scope,
                flow_context,
            )
            .await?
            {
                return super::direct_fact_continuation::service(sup, ctx, flow_context).await;
            }

            let envelope_clone = envelope.clone();
            let handler = ctx
                .handler
                .as_ref()
                .expect("handler available before cleanup");
            let heartbeat_state = ctx.heartbeat.as_ref().map(|h| h.state.clone());
            let handler_heartbeat_state = heartbeat_state.clone();
            let effect_context = stage_input_position.and_then(|input_seq| {
                ctx.stage_constants
                    .clone()
                    .map(|stage| EffectInvocationContext {
                        stage,
                        input_seq,
                        parent: envelope_clone.clone(),
                        backpressure_writer: ctx.backpressure_writer.clone(),
                        emit_enabled: true,
                        effect_boundary: None,
                    })
            });

            run_before_handler_observers(
                &ctx.observers,
                ctx.flow_id,
                flow_context,
                scope,
                envelope.view(),
                observer_input_position,
            );
            let writer_id = WriterId::from(ctx.stage_id);
            let lineage = ctx.lineage_policy;
            let error_flow_context = flow_context;
            let start = Instant::now();
            let transformed_result = process_input_with_instrumentation(
                &ctx.instrumentation,
                flow_context.stage_type,
                || async move {
                    let event = envelope_clone.authored();
                    let event_id = event.id;

                    let _processing = handler_heartbeat_state.as_ref().map(|state| {
                        HeartbeatProcessingGuard::new(state.clone(), upstream_stage, event_id)
                    });

                    match handler.process(event, effect_context, scope).await {
                        Ok(outputs) => {
                            if let Some(state) = &handler_heartbeat_state {
                                state.record_last_consumed(event_id);
                            }
                            Ok(outputs)
                        }
                        Err(err) => {
                            if err.is_fatal() {
                                return Err(
                                    Box::new(err) as Box<dyn std::error::Error + Send + Sync>
                                );
                            }
                            let error_event = processing_failed(
                                writer_id,
                                error_flow_context,
                                envelope_clone.view(),
                                &err,
                                lineage,
                            );
                            if let Some(state) = &handler_heartbeat_state {
                                state.record_last_consumed(event_id);
                            }
                            Ok(vec![error_event])
                        }
                    }
                },
            )
            .await;
            let transformed_events = match transformed_result {
                Ok(events) => events,
                Err(error) => {
                    if let Some(handler_error) =
                        error.downcast_ref::<crate::stages::common::handler_error::HandlerError>()
                    {
                        if handler_error.is_held() {
                            return Ok(EventLoopDirective::Transition(
                                TransformEvent::RecordingEnded,
                            ));
                        }
                        if let Some(fatal) = handler_error.as_fatal() {
                            HeldInput::new(start, WorkStatus::Error).release(&ctx.instrumentation);
                            let writer_id = ctx.writer_id.ok_or_else(|| {
                                "fatal transform drain input has no stage writer id".to_string()
                            })?;
                            record_stage_fatal(
                                fatal,
                                StageFatalCommit {
                                    error_journal: &ctx.error_journal,
                                    writer_id,
                                    stage_id: ctx.stage_id,
                                    stage_key: &ctx.stage_name,
                                    input_position: stage_input_position,
                                    parent: Some(&envelope),
                                    lineage: ctx.lineage_policy,
                                },
                            )
                            .await?;
                            if let Some(upstream) = upstream_stage {
                                if let Some(reader) = ctx.backpressure_readers.get(&upstream) {
                                    reader.ack_consumed(1);
                                }
                            }
                            if let Some(state) = &heartbeat_state {
                                state.record_last_consumed(envelope.envelope.provenance.event.id);
                            }
                            return Ok(EventLoopDirective::Transition(TransformEvent::Error(
                                fatal.detail.clone(),
                            )));
                        }
                    }
                    HeldInput::new(start, WorkStatus::Error).release(&ctx.instrumentation);
                    return Err(error);
                }
            };
            let held = HeldInput::new(start, work_status(&transformed_events));
            run_after_handler_observers(
                &ctx.observers,
                ctx.flow_id,
                flow_context,
                scope,
                envelope.view(),
                observer_input_position,
                transformed_events.as_slice(),
            );
            // Error-journal events are written immediately; stage-journal outputs are gated by backpressure.
            let mut outputs = std::collections::VecDeque::<
                crate::stages::common::supervision::backpressure_drain::PendingOutput,
            >::new();
            for event in transformed_events {
                if is_framework_middleware_observability_event(&event) {
                    commit_framework_observability_events(
                        vec![event],
                        FrameworkObservabilityCommit {
                            flow_context,
                            data_journal: &ctx.data_journal,

                            instrumentation: Some(&ctx.instrumentation),
                            heartbeat_state: ctx
                                .heartbeat
                                .as_ref()
                                .map(|heartbeat| &heartbeat.state),
                            backpressure_writer: &ctx.backpressure_writer,
                            parent: Some(&envelope),
                            observer_scope: scope,
                        },
                    )
                    .await
                    .map_err(|e| format!("Failed to commit framework observability event: {e}"))?;
                    continue;
                }

                if let ProcessingStatus::Error { kind, .. } = &event.processing.status {
                    let k = kind.clone().unwrap_or(ErrorKind::Unknown);
                    ctx.instrumentation.record_error(k);
                }
                let event = error_row_in_scope(event, scope);

                if route_to_error_journal(&event) {
                    tracing::info!(
                        stage_name = %ctx.stage_name,
                        event_id = %event.id,
                        "Writing error event to error journal during drain"
                    );
                    crate::supervised_base::publication::append(
                        &ctx.error_journal,
                        event,
                        AppendOptions::from_record(Some(&envelope))?,
                    )
                    .await
                    .map_err(|e| format!("Failed to write error event during drain: {e}"))?;
                } else {
                    outputs.push_back(
                        crate::stages::common::supervision::backpressure_drain::PendingOutput {
                            causal: crate::supervised_base::publication::capture(),
                            event,
                            scope,
                            held: None,
                        },
                    );
                }
            }
            match outputs.back_mut() {
                Some(last) => last.held = Some(held),
                None => held.release(&ctx.instrumentation),
            }

            while let Some(event) = outputs.pop_front() {
                match drain_one_pending(DrainRequest {
                    pending: event,
                    flow_context,
                    stage_id: sup.stage_id,
                    heartbeat_state: ctx.heartbeat.as_ref().map(|h| &h.state),
                    data_journal: &ctx.data_journal,
                    pending_parent: Some(&envelope),
                    instrumentation: &ctx.instrumentation,
                    backpressure_writer: &ctx.backpressure_writer,
                    backpressure_pulse: &mut ctx.backpressure_pulse,
                    backpressure_stall: &mut ctx.backpressure_stall,
                    output_contract: Some(&ctx.output_contract),
                    pending_outputs: &mut outputs,
                })
                .await?
                {
                    DrainOutcome::Committed { was_data } => {
                        if was_data {
                            if let Some(subscription) = sup.subscription.as_mut() {
                                subscription.track_output_event();
                            }
                        }
                    }
                    DrainOutcome::BackedOff => {
                        ctx.pending_parent = Some(envelope.clone());
                        ctx.pending_ack_upstream = upstream_stage;
                        ctx.pending_outputs = outputs;
                        break;
                    }
                }
            }

            if ctx.pending_outputs.is_empty() {
                if let Some(upstream) = upstream_stage {
                    if let Some(reader) = ctx.backpressure_readers.get(&upstream) {
                        reader.ack_consumed(1);
                    }
                }
            }

            Ok(EventLoopDirective::Continue)
        }
        PollResult::CursorAdvanced {
            upstream,
            completed_data_rows,
        } => {
            crate::backpressure::complete_filtered_data_rows(
                &ctx.backpressure_readers,
                upstream,
                completed_data_rows,
            );
            ctx.instrumentation
                .event_loops_with_work_total
                .fetch_add(1, Ordering::Relaxed);
            Ok(EventLoopDirective::Continue)
        }
        PollResult::NoEvents => {
            super::sink_batch::flush(ctx, flow_context).await?;
            if let Some(subscription) = sup.subscription.as_mut() {
                subscription
                    .check_contracts(&mut ctx.contract_state[..])
                    .await
                    .into_result()?;
            }

            tracing::info!(stage_name = %ctx.stage_name, "{} queue drained", ctx.stage_label());
            let drained = if ctx
                .cycle_guard_config
                .as_ref()
                .is_some_and(|cfg| cfg.is_entry_point)
            {
                TransformEvent::CycleDrained
            } else {
                TransformEvent::DrainComplete
            };
            Ok(EventLoopDirective::Transition(drained))
        }
        PollResult::Error(e) => {
            tracing::error!(
                stage_name = %ctx.stage_name,
                error = ?e,
                "Error during draining"
            );
            Ok(EventLoopDirective::Transition(TransformEvent::Error(
                format!("Drain error: {e}"),
            )))
        }
    }
}
