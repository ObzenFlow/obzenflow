// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Backpressure-aware pending output drain loop
//!
//! `drain_one_pending()` handles the full bypass-pulse / reserve-or-requeue /
//! commit-and-reset cycle for a single pending output event. Supervisors call
//! this in a `while let` loop to flush their `pending_outputs` queue.

use crate::messaging::DeliveredRecord;
use crate::stages::common::backpressure_activity_pulse::BackpressureActivityPulse;
use crate::stages::common::control_strategies::{CreditWaker, WakeOn};
use crate::stages::common::supervision::suspension::suspend_until;
use obzenflow_core::event::payloads::execution_payload::{BackpressureFact, ExecutionPayload};
use obzenflow_core::event::payloads::flow_control_payload::{EofKind, FlowControlPayload};
use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::event::ChainPayload;
use obzenflow_core::journal::AppendOptions;

use obzenflow_core::event::ChainEventFactory;
use obzenflow_core::journal::Journal;
use obzenflow_core::{ChainEvent, StageId, WriterId};
use std::collections::VecDeque;
use std::sync::Arc;

use crate::backpressure::{
    BackpressureWriter, DirectFactLease, LimitingEdgeDetail, StallEpisode, StallVerdict,
};
use crate::feed_plan::OutcomeContract;
use crate::metrics::instrumentation::{HeldInput, StageInstrumentation};
use crate::stages::common::heartbeat::{HeartbeatState, PolicyWait, PolicyWaitGuard};
use crate::stages::common::supervision::output_committer::{CommitOptions, OutputCommitter};

/// Outcome of attempting to drain a single pending event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainOutcome {
    /// The event was successfully written to the journal.
    Committed {
        /// `true` if the written event was a data event (caller should call
        /// `subscription.track_output_event()`).
        was_data: bool,
    },
    /// Backpressure prevented writing; one chunk of the credit wait ran and
    /// the event is back at the front of the queue. The caller returns early
    /// so the loop re-enters dispatch_state (queued control is observed).
    BackedOff,
}

pub(crate) const CONTROL_RESPONSIVENESS_CAP: std::time::Duration =
    std::time::Duration::from_millis(250);

/// Outcome of a single drain attempt without waiting.
///
/// This is used by supervisors that need to integrate the credit wait into a
/// larger `tokio::select!` (for example, async source supervisors that must
/// remain responsive to external control events while blocked).
#[derive(Debug, Clone)]
pub(crate) enum DrainAttempt {
    /// The event was successfully written to the journal.
    Committed {
        /// `true` if the written event was a data event (caller should call
        /// `subscription.track_output_event()`).
        was_data: bool,
    },
    /// Backpressure prevented writing; the event has been pushed back to the
    /// front of the queue. The caller owns one chunked credit wait:
    /// `suspend_until(&WakeOn::Notify(waker), Some(bound))`, where `bound` is
    /// already clamped to the remaining stall budget and the control cap.
    BackedOff {
        bound: std::time::Duration,
        waker: CreditWaker,
    },
}

/// Attempt to drain a single pending output event through the backpressure
/// gate, writing it to the data journal if credit is available.
///
/// The caller supplies all the context fields individually so that this helper
/// does not require a reference to the full FSM context. This avoids borrow
/// conflicts when the subscription is held separately.
/// A backpressure-deferred output carrying the execution scope frozen at the
/// moment it was produced (FLOWIP-120r). A late flush after a resume handoff
/// then stays scoped as it was produced rather than re-judged at drain time.
#[derive(Debug, Clone)]
pub(crate) struct PendingOutput {
    pub(crate) causal: obzenflow_core::event::CausalFrontier,
    pub(crate) event: ChainEvent,
    pub(crate) scope: obzenflow_core::MiddlewareExecutionScope,
    pub(crate) held: Option<HeldInput>,
}

pub(crate) struct DrainRequest<'a> {
    pub pending: PendingOutput,
    pub flow_context: &'a FlowContext,
    pub stage_id: StageId,
    pub heartbeat_state: Option<&'a Arc<HeartbeatState>>,
    pub data_journal: &'a Arc<dyn Journal<ChainEvent>>,
    pub pending_parent: Option<&'a DeliveredRecord<ChainPayload>>,
    pub instrumentation: &'a Arc<StageInstrumentation>,
    pub backpressure_writer: &'a BackpressureWriter,
    pub backpressure_pulse: &'a mut BackpressureActivityPulse,
    pub backpressure_stall: &'a mut StallEpisode,
    pub output_contract: Option<&'a OutcomeContract>,
    pub pending_outputs: &'a mut VecDeque<PendingOutput>,
}

pub(crate) async fn drain_one_pending(
    request: DrainRequest<'_>,
) -> Result<DrainOutcome, Box<dyn std::error::Error + Send + Sync>> {
    let DrainRequest {
        pending,
        flow_context,
        stage_id,
        heartbeat_state,
        data_journal,
        pending_parent,
        instrumentation,
        backpressure_writer,
        backpressure_pulse,
        backpressure_stall,
        output_contract,
        pending_outputs,
    } = request;
    match drain_one_pending_resolve(DrainRequest {
        pending,
        flow_context,
        stage_id,
        heartbeat_state,
        data_journal,
        pending_parent,
        instrumentation,
        backpressure_writer,
        backpressure_pulse: &mut *backpressure_pulse,
        backpressure_stall: &mut *backpressure_stall,
        output_contract,
        pending_outputs: &mut *pending_outputs,
    })
    .await?
    {
        DrainAttempt::Committed { was_data } => Ok(DrainOutcome::Committed { was_data }),
        DrainAttempt::BackedOff { bound, waker } => {
            let credit = heartbeat_state
                .map(|state| PolicyWaitGuard::new(state.clone(), PolicyWait::Credit));
            let wait_started = tokio::time::Instant::now();
            suspend_until(&WakeOn::Notify(waker), Some(bound)).await;
            let measured = wait_started.elapsed();
            drop(credit);
            backpressure_writer.record_wait(measured);
            emit_blocked_pulse(
                measured,
                instrumentation,
                backpressure_writer,
                backpressure_pulse,
            )
            .await;
            Ok(DrainOutcome::BackedOff)
        }
    }
}

/// Acquire one generated continuation's complete physical-row budget, or run
/// one bounded credit-wait chunk and return `None`.
pub(crate) struct DirectFactLeaseRequest<'a> {
    pub writer: &'a BackpressureWriter,
    pub bound: std::num::NonZeroU64,
    pub stage_id: StageId,
    pub flow_context: &'a FlowContext,
    pub data_journal: &'a Arc<dyn Journal<ChainEvent>>,
    pub instrumentation: &'a Arc<StageInstrumentation>,
    pub backpressure_pulse: &'a mut BackpressureActivityPulse,
    pub backpressure_stall: &'a mut StallEpisode,
    pub heartbeat_state: Option<&'a Arc<HeartbeatState>>,
}

pub(crate) async fn acquire_direct_fact_lease(
    request: DirectFactLeaseRequest<'_>,
) -> Result<Option<DirectFactLease>, Box<dyn std::error::Error + Send + Sync>> {
    let DirectFactLeaseRequest {
        writer,
        bound,
        stage_id,
        flow_context,
        data_journal,
        instrumentation,
        backpressure_pulse,
        backpressure_stall,
        heartbeat_state,
    } = request;
    match DirectFactLease::try_acquire(writer, bound) {
        Ok(Some(lease)) => {
            backpressure_stall.end();
            Ok(Some(lease))
        }
        Err(message) => Err(message.into()),
        Ok(None) => {
            let verdict = writer
                .look(backpressure_stall, bound.get(), tokio::time::Instant::now())
                .ok_or_else(|| {
                    "generated direct-fact admission was blocked without an enforced edge"
                        .to_string()
                })?;
            let wait_bound = match verdict {
                StallVerdict::Stalled {
                    edge: detail,
                    elapsed,
                } => {
                    emit_stalled_fact(
                        stage_id,
                        flow_context,
                        &detail,
                        elapsed,
                        data_journal,
                        instrumentation,
                    )
                    .await;
                    emit_poison_eof(stage_id, flow_context, data_journal, instrumentation).await;
                    return Err(format!(
                        "backpressure.stalled: generated direct-fact admission for {} rows on \
                         edge {stage_id}|>{} exceeded its stall ceiling ({} ms elapsed, timeout \
                         {} ms, window {}, in flight {})",
                        bound,
                        detail.downstream,
                        elapsed.as_millis(),
                        detail.stall_timeout.as_millis(),
                        detail.window,
                        detail.in_flight,
                    )
                    .into());
                }
                StallVerdict::Wait { bound, .. } => bound.min(CONTROL_RESPONSIVENESS_CAP),
            };
            let waker = writer
                .credit_waker()
                .ok_or_else(|| "generated direct-fact admission has no credit waker".to_string())?;
            let credit = heartbeat_state
                .map(|state| PolicyWaitGuard::new(state.clone(), PolicyWait::Credit));
            let wait_started = tokio::time::Instant::now();
            suspend_until(&WakeOn::Notify(waker), Some(wait_bound)).await;
            let measured = wait_started.elapsed();
            drop(credit);
            writer.record_wait(measured);
            emit_blocked_pulse(measured, instrumentation, writer, backpressure_pulse).await;
            Ok(None)
        }
    }
}

fn input_hold(
    pending: &mut PendingOutput,
    queued: &mut VecDeque<PendingOutput>,
) -> Option<HeldInput> {
    pending
        .held
        .take()
        .or_else(|| queued.iter_mut().find_map(|output| output.held.take()))
}

/// Attempt to drain a single pending output event through the backpressure
/// gate, writing it to the data journal if credit is available.
///
/// Unlike `drain_one_pending`, this function never waits. If backpressure
/// blocks the write, it returns `DrainAttempt::BackedOff { bound, waker }`
/// and the caller owns the chunked wait (for example inside a
/// `tokio::select!` that stays responsive to external events).
pub(crate) async fn drain_one_pending_resolve(
    request: DrainRequest<'_>,
) -> Result<DrainAttempt, Box<dyn std::error::Error + Send + Sync>> {
    let DrainRequest {
        pending,
        flow_context,
        stage_id,
        heartbeat_state,
        data_journal,
        pending_parent,
        instrumentation,
        backpressure_writer,
        backpressure_pulse,
        backpressure_stall,
        output_contract,
        pending_outputs,
    } = request;
    let frontier = pending.causal.clone();
    crate::supervised_base::publication::with_snapshot(frontier, async move {
        let mut pending = pending;
        let is_data = pending.event.consumes_data_credit();
        // The envelope author identifies a locally authored terminal. Inspecting
        // the payload writer here would let conflicting producer evidence bypass
        // the fail-closed validation in `commit_authored_terminal`.
        let requires_terminal_frontier_seal = pending.event.writer_id == WriterId::from(stage_id)
            && matches!(
                &pending.event.payload,
                ChainPayload::FlowControl(FlowControlPayload::Eof { .. })
            );

        let committer = OutputCommitter {
            data_journal,
            flow_context: Some(flow_context),

            instrumentation: Some(instrumentation),
            heartbeat_state,
            output_contract,
            backpressure_writer: None,
            observer_scope: pending.scope,
            recovery_unit: None,
        };

        if is_data {
            if let Err(error) = committer.validate_prebuilt(
                &pending.event,
                CommitOptions {
                    count_output: true,
                    validate_output_contract: true,
                },
            ) {
                if let Some(held) = input_hold(&mut pending, pending_outputs) {
                    held.fail(instrumentation);
                }
                return Err(error);
            }

            // Reconstruction never blocks (FLOWIP-115e): a reconstruction-scoped
            // output reserves in track mode, so the accounting stays true for the
            // resume handoff while no wait, ceiling, stall fact, or pulse exists
            // on this path. The scope is the one frozen at production time.
            if pending.scope.is_deterministic_replay() {
                let reservation = backpressure_writer.reserve_reconstructed(1);
                committer
                    .commit_reserved_prebuilt(
                        pending.event,
                        pending_parent,
                        CommitOptions {
                            count_output: true,
                            validate_output_contract: false,
                        },
                        reservation,
                    )
                    .await?;
                backpressure_stall.end();
                return Ok(DrainAttempt::Committed { was_data: true });
            }

            // Debug-only: emit activity pulses even when bypass is enabled, so
            // operators can see what *would* have blocked (FLOWIP-086k).
            emit_bypass_pulse_if_needed(instrumentation, backpressure_writer, backpressure_pulse)
                .await;

            let Some(reservation) = backpressure_writer.reserve(1) else {
                let verdict = backpressure_writer
                    .look(backpressure_stall, 1, tokio::time::Instant::now())
                    .expect("a blocked writer has enforced downstream edges");
                if matches!(verdict, StallVerdict::Stalled { .. }) {
                    if let Some(held) = input_hold(&mut pending, pending_outputs) {
                        held.fail(instrumentation);
                    }
                }
                pending_outputs.push_front(pending);
                let bound = match verdict {
                    StallVerdict::Stalled {
                        edge: detail,
                        elapsed,
                    } => {
                        emit_stalled_fact(
                            stage_id,
                            flow_context,
                            &detail,
                            elapsed,
                            data_journal,
                            instrumentation,
                        )
                        .await;
                        emit_poison_eof(stage_id, flow_context, data_journal, instrumentation)
                            .await;
                        return Err(format!(
                            "backpressure.stalled: edge {stage_id}|>{} exceeded its stall ceiling \
                     ({} ms elapsed, timeout {} ms, window {}, in flight {})",
                            detail.downstream,
                            elapsed.as_millis(),
                            detail.stall_timeout.as_millis(),
                            detail.window,
                            detail.in_flight,
                        )
                        .into());
                    }
                    StallVerdict::Wait { bound, .. } => bound.min(CONTROL_RESPONSIVENESS_CAP),
                };
                let waker = backpressure_writer
                    .credit_waker()
                    .expect("a blocked writer has backpressure state");
                return Ok(DrainAttempt::BackedOff { bound, waker });
            };

            if let Some(held) = pending.held.take() {
                held.release(instrumentation);
            }
            committer
                .commit_reserved_prebuilt(
                    pending.event,
                    pending_parent,
                    CommitOptions {
                        count_output: true,
                        validate_output_contract: false,
                    },
                    reservation,
                )
                .await?;

            backpressure_stall.end();

            Ok(DrainAttempt::Committed { was_data: true })
        } else {
            if let Some(held) = pending.held.take() {
                held.release(instrumentation);
            }
            // Non-data events bypass credit gating.
            if requires_terminal_frontier_seal {
                committer
                    .commit_authored_terminal(pending.event, pending_parent)
                    .await
                    .map_err(|e| format!("Failed to write pending terminal output: {e}"))?;
            } else {
                committer
                    .commit_prebuilt(
                        pending.event,
                        pending_parent,
                        CommitOptions {
                            count_output: false,
                            validate_output_contract: false,
                        },
                    )
                    .await
                    .map_err(|e| format!("Failed to write pending output: {e}"))?;
            }

            Ok(DrainAttempt::Committed { was_data: false })
        }
    })
    .await
}

/// Emit a bypass-mode activity pulse when credit would have been zero.
async fn emit_bypass_pulse_if_needed(
    instrumentation: &Arc<StageInstrumentation>,
    backpressure_writer: &BackpressureWriter,
    backpressure_pulse: &mut BackpressureActivityPulse,
) {
    if !BackpressureWriter::is_bypass_enabled() {
        return;
    }

    let Some((min_credit, limiting)) = backpressure_writer.min_downstream_credit_detail() else {
        return;
    };

    if min_credit >= 1 {
        return;
    }

    backpressure_pulse.record_delay(std::time::Duration::ZERO, Some(min_credit), Some(limiting));

    if let Some(pulse) = backpressure_pulse.maybe_emit() {
        instrumentation.observe(pulse);
    }
}

async fn emit_stalled_fact(
    stage_id: StageId,
    flow_context: &FlowContext,
    detail: &LimitingEdgeDetail,
    elapsed: std::time::Duration,
    data_journal: &Arc<dyn Journal<ChainEvent>>,
    instrumentation: &Arc<StageInstrumentation>,
) {
    let event = ChainEventFactory::execution_event(
        WriterId::from(stage_id),
        ExecutionPayload::Backpressure(BackpressureFact::Stalled {
            upstream: stage_id,
            downstream: detail.downstream,
            window: detail.window,
            stall_timeout_ms: detail.stall_timeout.as_millis().min(u64::MAX as u128) as u64,
            elapsed_ms: elapsed.as_millis().min(u64::MAX as u128) as u64,
            in_flight: detail.in_flight,
        }),
    )
    .with_flow_context(flow_context.clone());
    let event = instrumentation.capture_accounting().attach_to(event);

    if let Err(e) = crate::supervised_base::publication::append(
        data_journal,
        event,
        AppendOptions::default()
            .with_capture(instrumentation.journal_capture(None, vec![(0, false)])),
    )
    .await
    {
        tracing::warn!(
            journal_error = %e,
            "Failed to append backpressure.stalled fact"
        );
    }
}

/// Pass the existing Jonestown poison pill downstream before the stage fails.
async fn emit_poison_eof(
    stage_id: StageId,
    flow_context: &FlowContext,
    data_journal: &Arc<dyn Journal<ChainEvent>>,
    instrumentation: &Arc<StageInstrumentation>,
) {
    let writer_id = WriterId::from(stage_id);
    let runtime_context = instrumentation.snapshot();
    let (authored_writer_seq, writer_seq_by_event_type, authored_last_event_id) =
        instrumentation.authored_data_frontier();

    let mut event = ChainEventFactory::eof_event_with_kind(writer_id, EofKind::Poison);
    if let ChainPayload::FlowControl(FlowControlPayload::Eof {
        writer_id: ref mut eof_writer,
        writer_seq,
        writer_seq_by_event_type: eof_writer_seq_by_event_type,
        writer_seq_by_event_type_complete,
        last_event_id,
        ..
    }) = &mut event.payload
    {
        *eof_writer = Some(writer_id);
        *writer_seq = Some(authored_writer_seq);
        *eof_writer_seq_by_event_type = writer_seq_by_event_type.clone();
        *writer_seq_by_event_type_complete = true;
        *last_event_id = authored_last_event_id;
    }

    event.flow_context = flow_context.clone();
    event.runtime = Some(runtime_context);
    if let Err(e) =
        super::output_committer::commit_control_output(data_journal, instrumentation, event).await
    {
        tracing::warn!(
            journal_error = %e,
            "Failed to append backpressure poison EOF"
        );
    }
}

pub(crate) async fn emit_blocked_pulse(
    measured: std::time::Duration,
    instrumentation: &Arc<StageInstrumentation>,
    backpressure_writer: &BackpressureWriter,
    backpressure_pulse: &mut BackpressureActivityPulse,
) {
    if let Some((min_credit, limiting)) = backpressure_writer.min_downstream_credit_detail() {
        backpressure_pulse.record_delay(measured, Some(min_credit), Some(limiting));
    } else {
        backpressure_pulse.record_delay(measured, None, None);
    }

    if let Some(pulse) = backpressure_pulse.maybe_emit() {
        instrumentation.observe(pulse);
    }
}
