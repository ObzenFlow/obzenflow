// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::{TransformEvent, TransformResources};
use crate::effects::EffectInvocationContext;
use crate::messaging::{upstream_subscription::StageInputPosition, DeliveredRecord};
use crate::metrics::instrumentation::HeldInput;
use crate::stages::common::handler_error::StageFatal;
use crate::stages::common::handlers::transform::traits::UnifiedTransformHandler;
use crate::stages::common::heartbeat::HeartbeatProcessingGuard;
use crate::stages::common::supervision::error_routing::{error_row_in_scope, processing_failed};
use crate::stages::common::supervision::stage_fatal::{record_stage_fatal, StageFatalCommit};
use crate::stages::observer::dispatch::{
    run_after_handler_observers, run_before_handler_observers,
};
use obzenflow_core::event::{provenance::FlowContext, ChainPayload};
use obzenflow_core::journal::AppendOptions;
use obzenflow_core::metrics::WorkStatus;
use obzenflow_core::{StageId, WriterId};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::Instant;

type DispatchError = Box<dyn std::error::Error + Send + Sync>;

struct Input {
    parent: DeliveredRecord<ChainPayload>,
    position: StageInputPosition,
    upstream: Option<StageId>,
    generation: Option<obzenflow_core::ReaderGeneration>,
}

pub(crate) struct SinkBatch {
    size: usize,
    max_wait: Duration,
    opened: Option<Instant>,
    inputs: Vec<Input>,
    group: Option<Box<dyn crate::effects::OpenSinkBatch>>,
}

impl SinkBatch {
    pub(crate) fn new(size: usize, max_wait: Duration) -> Self {
        Self {
            size,
            max_wait,
            opened: None,
            inputs: Vec::new(),
            group: None,
        }
    }

    pub(super) fn idle_wait(&self) -> Duration {
        self.opened.map_or(Duration::ZERO, |instant| {
            self.max_wait.saturating_sub(instant.elapsed())
        })
    }

    pub(super) fn expired(&self) -> bool {
        self.closes_before(Duration::ZERO)
    }

    fn closes_before(&self, admission_wait: Duration) -> bool {
        let remaining = self.idle_wait();
        self.opened.is_some()
            && ((!self.max_wait.is_zero() && remaining.is_zero()) || admission_wait > remaining)
    }
}

pub(super) async fn enqueue<H: UnifiedTransformHandler>(
    ctx: &mut TransformResources<H>,
    flow: &FlowContext,
    parent: DeliveredRecord<ChainPayload>,
    position: StageInputPosition,
    upstream: Option<StageId>,
    generation: Option<obzenflow_core::ReaderGeneration>,
) -> Result<Option<TransformEvent<H>>, DispatchError> {
    if ctx.sink_batch.as_ref().is_some_and(|batch| {
        batch
            .group
            .as_ref()
            .is_some_and(|group| batch.closes_before(group.admission_wait()))
    }) {
        flush(ctx, flow).await?;
    }
    let scope = ctx
        .runtime_execution
        .dispatch_scope(ctx.stage_id, Some(position), generation);
    run_before_handler_observers(
        &ctx.observers,
        ctx.flow_id,
        flow,
        scope,
        parent.view(),
        position,
    );
    let batch = ctx.sink_batch.as_mut().expect("configured sink group");
    batch.opened.get_or_insert_with(Instant::now);
    if batch.group.is_none() {
        batch.group = ctx
            .handler
            .as_ref()
            .and_then(|handler| handler.open_sink_batch());
    }
    let stage = ctx
        .stage_constants
        .clone()
        .ok_or("sink group has no effect context")?;
    let input = EffectInvocationContext {
        stage,
        input_seq: position,
        parent: parent.clone(),
        backpressure_writer: ctx.backpressure_writer.clone(),
        emit_enabled: true,
        effect_boundary: None,
    };
    let admission = {
        let _processing = ctx.heartbeat.as_ref().map(|heartbeat| {
            HeartbeatProcessingGuard::new(heartbeat.state.clone(), upstream, parent.view().id)
        });
        batch
            .group
            .as_mut()
            .ok_or("sink group has no handler")?
            .admit(input)
            .await
    };
    let probe = match admission {
        Ok(close) => close,
        Err(error) => {
            if error.is_held() {
                flush(ctx, flow).await?;
                return Ok(Some(TransformEvent::RecordingEnded));
            }
            if let Some(fatal) = error.as_fatal() {
                record_fatal(ctx, fatal, position, &parent).await?;
            }
            return Err(error.into());
        }
    };
    batch.inputs.push(Input {
        parent,
        position,
        upstream,
        generation,
    });
    if let Some(reader) = upstream.and_then(|id| ctx.backpressure_readers.get(&id)) {
        reader.ack_consumed(1);
    }
    if probe || batch.inputs.len() >= batch.size || batch.expired() {
        flush(ctx, flow).await?;
    }
    Ok(None)
}

pub(super) async fn flush<H: UnifiedTransformHandler>(
    ctx: &mut TransformResources<H>,
    flow: &FlowContext,
) -> Result<(), DispatchError> {
    let Some(batch) = &mut ctx.sink_batch else {
        return Ok(());
    };
    if batch.inputs.is_empty() {
        return Ok(());
    }
    let inputs = std::mem::take(&mut batch.inputs);
    batch.opened = None;
    let group = batch.group.take().ok_or("sink group has no handler")?;
    ctx.instrumentation
        .events_processed_total
        .fetch_add(inputs.len() as u64, Ordering::Relaxed);
    let results = {
        let first = &inputs[0];
        let _processing = ctx.heartbeat.as_ref().map(|heartbeat| {
            HeartbeatProcessingGuard::new(
                heartbeat.state.clone(),
                first.upstream,
                first.parent.view().id,
            )
        });
        ctx.instrumentation.invocation_started();
        let start = std::time::Instant::now();
        let results = group.finish().await;
        let status = match &results {
            Ok(results) if results.len() == inputs.len() && results.iter().any(Result::is_ok) => {
                WorkStatus::Success
            }
            _ => WorkStatus::Error,
        };
        HeldInput::new(start, status).release(&ctx.instrumentation);
        results
    };
    let results = match results {
        Ok(results) => results,
        Err((index, error)) => {
            if let Some(fatal) = error.as_fatal() {
                let input = &inputs[index];
                record_fatal(ctx, fatal, input.position, &input.parent).await?;
            }
            return Err(error.into());
        }
    };
    if results.len() != inputs.len() {
        return Err("sink group failed to account for every input".into());
    }
    for (input, result) in inputs.into_iter().zip(results) {
        let parent = &input.parent;
        let scope = ctx.runtime_execution.dispatch_scope(
            ctx.stage_id,
            Some(input.position),
            input.generation,
        );
        let mut outputs = Vec::new();
        if let Err(error) = result {
            if let Some(fatal) = error.as_fatal() {
                record_fatal(ctx, fatal, input.position, parent).await?;
                return Err(error.into());
            }
            ctx.instrumentation.record_error(error.kind());
            outputs.push(processing_failed(
                WriterId::from(ctx.stage_id),
                flow,
                parent.view(),
                &error,
                ctx.lineage_policy,
            ));
        }
        run_after_handler_observers(
            &ctx.observers,
            ctx.flow_id,
            flow,
            scope,
            parent.view(),
            input.position,
            &outputs,
        );
        for event in outputs {
            crate::supervised_base::publication::append(
                &ctx.error_journal,
                error_row_in_scope(event, scope),
                AppendOptions::from_record(Some(parent))?,
            )
            .await?;
        }
        if let Some(heartbeat) = &ctx.heartbeat {
            heartbeat.state.record_last_consumed(parent.view().id);
        }
    }
    Ok(())
}

async fn record_fatal<H: UnifiedTransformHandler>(
    ctx: &TransformResources<H>,
    fatal: &StageFatal,
    position: StageInputPosition,
    parent: &DeliveredRecord<ChainPayload>,
) -> Result<(), DispatchError> {
    record_stage_fatal(
        fatal,
        StageFatalCommit {
            error_journal: &ctx.error_journal,
            writer_id: ctx.stage_id.into(),
            stage_id: ctx.stage_id,
            stage_key: &ctx.stage_name,
            input_position: Some(position),
            parent: Some(parent),
            lineage: ctx.lineage_policy,
        },
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn outlasting_admission_closes_group() {
        let mut queued = SinkBatch::new(64, Duration::ZERO);
        let tick = Duration::from_millis(1);
        assert!(!queued.closes_before(tick));
        queued.opened = Some(Instant::now());
        assert!(!queued.closes_before(Duration::ZERO));
        assert!(queued.closes_before(tick));

        let mut timed = SinkBatch::new(64, Duration::from_millis(200));
        timed.opened = Some(Instant::now());
        tokio::time::advance(Duration::from_millis(150)).await;
        let remaining = Duration::from_millis(50);
        assert!(!timed.closes_before(remaining));
        assert!(timed.closes_before(remaining + tick));
        tokio::time::advance(remaining).await;
        assert!(timed.expired());
    }
}
