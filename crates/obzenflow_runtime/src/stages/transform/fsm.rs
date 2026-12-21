// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Transform stage FSM types and state machine definition
//!
//! Transforms process events from upstream stages and emit transformed events.
//! They start processing immediately without waiting for a start signal.

use crate::messaging::DeliveredRecord;
use crate::stages::common::supervision::flow_context_factory::make_flow_context;
use crate::stages::observer::StageLifecyclePhase;
use obzenflow_core::event::payloads::flow_control_payload::{
    EofCause, EofKind, FlowControlPayload,
};
use obzenflow_core::event::payloads::supervisor_transition::{
    SupervisorEventName, SupervisorStateName,
};
use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::event::{ChainEventFactory, ChainPayload};
use obzenflow_core::journal::Journal;
use obzenflow_core::{ChainEvent, FlowId, StageId, WriterId};
use obzenflow_fsm::{EventVariant, FsmAction, FsmContext, StateVariant};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use crate::backpressure::{
    BackpressureReader, BackpressureRegistry, BackpressureWriter, DirectFactAdmission,
};
use crate::effects::{
    CurrentRunHistory, EffectDeclaration, EffectHistory, EffectPortRegistry, StageConstants,
};
use crate::feed_plan::OutcomeContract;
use crate::messaging::upstream_subscription::{ContractConfig, ContractsWiring, ReaderProgress};
use crate::messaging::UpstreamSubscription;
use crate::metrics::instrumentation::StageInstrumentation;
use crate::pipeline::config::CycleGuardConfig;
use crate::stages::common::control_strategies::SignalGate;
use crate::stages::common::handlers::transform::traits::UnifiedTransformHandler;
use crate::stages::common::heartbeat::HeartbeatHandle;
use crate::stages::common::supervision::lifecycle_actions;
use crate::stages::observer::dispatch::run_stage_lifecycle_observers;
use crate::stages::resources_builder::{BoundSubscriptionFactory, DirectFactPlan};

pub(crate) type TransformHandlerFutureResult =
    Result<Vec<ChainEvent>, Box<dyn std::error::Error + Send + Sync>>;

pub(crate) type SealedGeneratedFuture =
    Pin<Box<dyn Future<Output = TransformHandlerFutureResult> + Send + 'static>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirectFactPollState {
    FreshUnpolled,
    DrivingReconstruction,
    ResumeAtLiveBarrier,
    LiveLeased,
}

#[derive(Debug)]
struct ContinuationWake {
    ready: AtomicBool,
    notify: tokio::sync::Notify,
}

impl ContinuationWake {
    fn new() -> Self {
        Self {
            ready: AtomicBool::new(true),
            notify: tokio::sync::Notify::new(),
        }
    }

    fn prepare_poll(&self) {
        self.ready.store(false, Ordering::Release);
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    async fn wait_one_chunk(&self) {
        if self.is_ready() {
            return;
        }
        tokio::select! {
            biased;
            _ = self.notify.notified() => {}
            _ = tokio::time::sleep(
                crate::stages::common::supervision::backpressure_drain::CONTROL_RESPONSIVENESS_CAP
            ) => {}
        }
    }
}

impl futures::task::ArcWake for ContinuationWake {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.ready.store(true, Ordering::Release);
        arc_self.notify.notify_one();
    }
}

/// One supervisor-owned generated handler invocation suspended across event
/// loop iterations. It is never serialised and never accepts another input.
pub(crate) struct DirectFactContinuation {
    pub causal: obzenflow_core::event::CausalFrontier,
    pub envelope: DeliveredRecord<ChainPayload>,
    pub upstream_stage: Option<StageId>,
    pub input_position: Option<crate::messaging::upstream_subscription::StageInputPosition>,
    pub scope: obzenflow_core::MiddlewareExecutionScope,
    pub admission: DirectFactAdmission,
    pub poll_state: DirectFactPollState,
    pub started: Instant,
    future: Mutex<Option<SealedGeneratedFuture>>,
    poll_runner: Mutex<Option<tokio::task::JoinHandle<()>>>,
    poll_request: Arc<tokio::sync::Notify>,
    poll_complete: Arc<tokio::sync::Notify>,
    poll_result: Arc<Mutex<Option<Poll<TransformHandlerFutureResult>>>>,
    wake: Arc<ContinuationWake>,
}

pub(crate) struct DirectFactContinuationStart {
    pub envelope: DeliveredRecord<ChainPayload>,
    pub upstream_stage: Option<StageId>,
    pub input_position: Option<crate::messaging::upstream_subscription::StageInputPosition>,
    pub scope: obzenflow_core::MiddlewareExecutionScope,
    pub admission: DirectFactAdmission,
    pub poll_state: DirectFactPollState,
}

impl std::fmt::Debug for DirectFactContinuation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DirectFactContinuation")
            .field("event_id", &self.envelope.envelope.provenance.event.id)
            .field("input_position", &self.input_position)
            .field("scope", &self.scope)
            .field("poll_state", &self.poll_state)
            .finish_non_exhaustive()
    }
}

impl DirectFactContinuation {
    pub(crate) fn new(start: DirectFactContinuationStart, future: SealedGeneratedFuture) -> Self {
        let DirectFactContinuationStart {
            envelope,
            upstream_stage,
            input_position,
            scope,
            admission,
            poll_state,
        } = start;
        Self {
            causal: crate::supervised_base::publication::capture(),
            envelope,
            upstream_stage,
            input_position,
            scope,
            admission,
            poll_state,
            started: Instant::now(),
            future: Mutex::new(Some(future)),
            poll_runner: Mutex::new(None),
            poll_request: Arc::new(tokio::sync::Notify::new()),
            poll_complete: Arc::new(tokio::sync::Notify::new()),
            poll_result: Arc::new(Mutex::new(None)),
            wake: Arc::new(ContinuationWake::new()),
        }
    }

    fn ensure_poll_runner(&self) {
        let mut runner = self
            .poll_runner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if runner.is_some() {
            return;
        }
        let mut future = self
            .future
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .expect("generated continuation future starts exactly once");
        let request = self.poll_request.clone();
        let complete = self.poll_complete.clone();
        let result = self.poll_result.clone();
        let wake = self.wake.clone();
        let owner = crate::supervised_base::publication::PublicationScope::current();
        let causal = self.causal.clone();
        let work = async move {
            loop {
                request.notified().await;
                wake.prepare_poll();
                let waker = futures::task::waker(wake.clone());
                let mut cx = Context::from_waker(&waker);
                let polled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    future.as_mut().poll(&mut cx)
                }))
                .unwrap_or_else(|_| {
                    Poll::Ready(Err(std::io::Error::other(
                        "generated handler future panicked",
                    )
                    .into()))
                });
                let finished = polled.is_ready();
                *result
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(polled);
                complete.notify_one();
                if finished {
                    return;
                }
            }
        };
        *runner = Some(tokio::spawn(async move {
            let work = crate::supervised_base::publication::with_snapshot(causal, work);
            if let Some(owner) = owner {
                owner.enter(work).await
            } else {
                work.await
            }
        }));
    }

    /// Request exactly one poll from the supervisor-owned stack trampoline.
    ///
    /// The generated future sees only `ContinuationWake`, so Tokio cannot
    /// advance it independently. The helper task exists solely to keep the
    /// large erased handler future off the already-deep FSM dispatch stack.
    pub(crate) async fn poll_once(&self) -> Poll<TransformHandlerFutureResult> {
        self.ensure_poll_runner();
        debug_assert!(
            self.poll_result
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_none(),
            "a generated continuation cannot request overlapping polls"
        );
        self.poll_request.notify_one();
        self.poll_complete.notified().await;
        self.poll_result
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .expect("poll runner publishes one result for each request")
    }

    pub(crate) async fn wait_one_ready_chunk(&self) {
        self.wake.wait_one_chunk().await;
    }
}

impl Drop for DirectFactContinuation {
    fn drop(&mut self) {
        if let Some(runner) = self
            .poll_runner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
        {
            runner.abort();
        }
    }
}

#[cfg(test)]
mod direct_fact_continuation_tests {
    use super::*;
    use crate::backpressure::{
        BackpressurePlan, BackpressureRegistry, DirectFactAdmission, DirectFactLease,
    };
    use crate::id_conversions::StageIdExt;
    use obzenflow_core::event::JournalWriterId;
    use obzenflow_core::{EventType, JournalRecord};
    use obzenflow_topology::TopologyBuilder;
    use std::num::NonZeroU64;
    use std::time::Duration;

    fn enforced_writer() -> (
        crate::backpressure::BackpressureRegistry,
        StageId,
        StageId,
        crate::backpressure::BackpressureWriter,
    ) {
        let mut topology = TopologyBuilder::new();
        let upstream = topology.add_stage(Some("generated".to_string()));
        let downstream = topology.add_stage(Some("collector".to_string()));
        let topology = topology.build_unchecked().expect("fixture topology");
        let upstream = StageId::from_topology_id(upstream);
        let downstream = StageId::from_topology_id(downstream);
        let plan = BackpressurePlan::disabled().with_edge_enforced(
            upstream,
            downstream,
            NonZeroU64::new(3).expect("non-zero window"),
            Duration::from_secs(1),
        );
        let registry = BackpressureRegistry::new(&topology, &plan);
        let writer = registry.writer(upstream);
        (registry, upstream, downstream, writer)
    }

    #[tokio::test]
    async fn panicking_generated_future_reports_failure_instead_of_hanging_supervision() {
        let event = ChainEventFactory::data_event(
            WriterId::from(StageId::new()),
            "test.generated_input",
            std::num::NonZeroU32::MIN,
            serde_json::json!({}),
        );
        let envelope = JournalRecord::new(JournalWriterId::new(), event);
        let continuation = DirectFactContinuation::new(
            DirectFactContinuationStart {
                envelope: envelope.into(),
                upstream_stage: None,
                input_position: None,
                scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
                admission: DirectFactAdmission::new(
                    EventType::from("test.generated_input"),
                    NonZeroU64::new(3).expect("non-zero test bound"),
                ),
                poll_state: DirectFactPollState::LiveLeased,
            },
            Box::pin(async {
                panic!("fixture panic");
            }),
        );

        let Poll::Ready(Err(error)) = continuation.poll_once().await else {
            panic!("a panicking continuation must become a ready handler failure");
        };
        assert!(error.to_string().contains("future panicked"));
    }

    #[tokio::test]
    async fn dropping_parked_or_active_continuations_releases_unused_live_capacity() {
        for poll_before_drop in [false, true] {
            let (registry, upstream, downstream, writer) = enforced_writer();
            let admission = DirectFactAdmission::new(
                EventType::from("test.generated_input"),
                NonZeroU64::new(3).expect("non-zero test bound"),
            );
            admission
                .grant(
                    DirectFactLease::try_acquire(
                        &writer,
                        NonZeroU64::new(3).expect("non-zero test bound"),
                    )
                    .expect("lease calculation succeeds")
                    .expect("three credits are available"),
                )
                .expect("live lease is granted");
            assert_eq!(registry.edge_in_flight(upstream, downstream), Some(3));

            let event = ChainEventFactory::data_event(
                WriterId::from(StageId::new()),
                "test.generated_input",
                std::num::NonZeroU32::MIN,
                serde_json::json!({}),
            );
            let envelope = JournalRecord::new(JournalWriterId::new(), event);
            let continuation = DirectFactContinuation::new(
                DirectFactContinuationStart {
                    envelope: envelope.into(),
                    upstream_stage: None,
                    input_position: None,
                    scope: obzenflow_core::MiddlewareExecutionScope::LiveHandler,
                    admission,
                    poll_state: DirectFactPollState::LiveLeased,
                },
                Box::pin(std::future::pending()),
            );
            if poll_before_drop {
                let mut poll = Box::pin(continuation.poll_once());
                assert!(
                    futures::poll!(poll.as_mut()).is_pending(),
                    "fixture future remains active"
                );
            }
            drop(continuation);
            tokio::task::yield_now().await;

            assert_eq!(
                registry.edge_in_flight(upstream, downstream),
                Some(0),
                "dropping a {} continuation releases its unused affine reservation",
                if poll_before_drop { "polled" } else { "parked" }
            );
        }
    }
}

// ============================================================================
// FSM States
// ============================================================================

/// FSM states for transform stages
#[derive(Serialize, Deserialize, StateVariant)]
pub enum TransformState<H> {
    /// Initial state - transform has been created but not initialized
    Created,

    Initializing,
    Starting,
    Finalizing,
    Failing(String),
    Cancelling(String),
    Cancelled(String),

    /// Resources allocated, ready to start processing
    Initialized,

    /// Actively processing events from upstream stages
    Running,

    /// Received EOF, finishing processing remaining events
    Draining,

    /// Cycle entry point that has written its EOF and reads each input from
    /// inside its cycle to its end
    ClosingCycle,

    /// All events processed, EOF forwarded downstream
    Drained,

    /// In a rebuild, a call of the stage reached the end of its recording. The
    /// stage writes its truncated end and releases its inputs.
    Holding,

    /// In a rebuild, the stage holds an input whose call has no recorded outcome.
    /// It wrote a truncated end and waits for the pipeline to cancel it.
    Held,

    /// Unrecoverable error occurred
    Failed(String),

    #[serde(skip)]
    _Phantom(PhantomData<H>),
}

// Manual implementations that don't require H to implement these traits
impl<H> Clone for TransformState<H> {
    fn clone(&self) -> Self {
        match self {
            Self::Created => Self::Created,
            Self::Initializing => Self::Initializing,
            Self::Starting => Self::Starting,
            Self::Finalizing => Self::Finalizing,
            Self::Failing(cause) => Self::Failing(cause.clone()),
            Self::Cancelling(cause) => Self::Cancelling(cause.clone()),
            Self::Cancelled(cause) => Self::Cancelled(cause.clone()),

            Self::Initialized => Self::Initialized,
            Self::Running => Self::Running,
            Self::Draining => Self::Draining,
            Self::ClosingCycle => Self::ClosingCycle,
            Self::Drained => Self::Drained,
            Self::Holding => Self::Holding,
            Self::Held => Self::Held,
            Self::Failed(msg) => Self::Failed(msg.clone()),
            Self::_Phantom(_) => Self::_Phantom(PhantomData),
        }
    }
}

impl<H> std::fmt::Debug for TransformState<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Created => write!(f, "Created"),
            Self::Initializing => write!(f, "Initializing"),
            Self::Starting => write!(f, "Starting"),
            Self::Finalizing => write!(f, "Finalizing"),
            Self::Failing(cause) => write!(f, "Failing({cause:?})"),
            Self::Cancelling(cause) => write!(f, "Cancelling({cause:?})"),
            Self::Cancelled(cause) => write!(f, "Cancelled({cause:?})"),

            Self::Initialized => write!(f, "Initialized"),
            Self::Running => write!(f, "Running"),
            Self::Draining => write!(f, "Draining"),
            Self::ClosingCycle => write!(f, "ClosingCycle"),
            Self::Drained => write!(f, "Drained"),
            Self::Holding => write!(f, "Holding"),
            Self::Held => write!(f, "Held"),
            Self::Failed(msg) => write!(f, "Failed({msg:?})"),
            Self::_Phantom(_) => write!(f, "_Phantom"),
        }
    }
}

impl<H: Send + Sync> PartialEq for TransformState<H> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (TransformState::Created, TransformState::Created) => true,
            (Self::Initializing, Self::Initializing) => true,
            (Self::Starting, Self::Starting) => true,
            (Self::Finalizing, Self::Finalizing) => true,
            (Self::Failing(a), Self::Failing(b)) => a == b,
            (Self::Cancelling(a), Self::Cancelling(b)) => a == b,
            (Self::Cancelled(a), Self::Cancelled(b)) => a == b,

            (TransformState::Initialized, TransformState::Initialized) => true,
            (TransformState::Running, TransformState::Running) => true,
            (TransformState::Draining, TransformState::Draining) => true,
            (TransformState::ClosingCycle, TransformState::ClosingCycle) => true,
            (TransformState::Drained, TransformState::Drained) => true,
            (TransformState::Holding, TransformState::Holding) => true,
            (TransformState::Held, TransformState::Held) => true,
            (TransformState::Failed(a), TransformState::Failed(b)) => a == b,
            _ => false,
        }
    }
}

impl<H> TransformState<H> {
    pub(crate) fn failure(cause: String) -> Self {
        use crate::stages::common::stage_handle::{
            FORCE_SHUTDOWN_MESSAGE, STOP_REASON_TIMEOUT, STOP_REASON_USER_STOP,
        };
        match cause.as_str() {
            FORCE_SHUTDOWN_MESSAGE | STOP_REASON_USER_STOP | STOP_REASON_TIMEOUT => {
                Self::Cancelling(cause)
            }
            _ => Self::Failing(cause),
        }
    }

    pub(crate) fn lifecycle_phase(&self) -> crate::stages::common::stage_lifecycle::LifecyclePhase {
        use crate::stages::common::stage_lifecycle::LifecyclePhase as Phase;
        match self {
            Self::Initializing => Phase::Initializing,
            Self::Initialized => Phase::Initialized,
            Self::Running | Self::Holding => Phase::Active,
            Self::Held => Phase::Held,
            Self::Finalizing => Phase::Finalizing,
            Self::Failing(cause) => Phase::Failing(cause.clone()),
            Self::Cancelling(reason) => Phase::Cancelling(reason.clone()),
            Self::Drained => Phase::Completed,
            Self::Failed(cause) => Phase::Failed(cause.clone()),
            Self::Cancelled(reason) => Phase::Cancelled(reason.clone()),
            _ => Phase::Other,
        }
    }
}

// ============================================================================
// FSM Events
// ============================================================================

/// Events that can trigger transform state transitions
#[derive(EventVariant)]
pub enum TransformEvent<H> {
    /// Initialize the transform
    Initialize,
    InitializationCompleted,
    ActivationCompleted,
    FinalizationCompleted,
    TerminationSettled,

    /// Ready to start processing (transforms start immediately)
    Ready,

    /// Received EOF from upstream
    ReceivedEOF,

    /// Begin draining process
    BeginDrain,

    /// Draining complete
    DrainComplete,

    /// A cycle entry point finished draining its own work
    CycleDrained,

    /// Every input from inside the cycle reached its end
    CycleClosed,

    /// In a rebuild, a call of the stage has no recorded outcome.
    RecordingEnded,

    /// The held stage wrote its truncated end and released its inputs.
    HoldSettled,

    /// Unrecoverable error occurred
    Error(String),

    #[doc(hidden)]
    _Phantom(PhantomData<H>),
}

impl<H> From<&TransformState<H>> for SupervisorStateName {
    fn from(state: &TransformState<H>) -> Self {
        match state {
            TransformState::Created => Self::Created,
            TransformState::Initializing => Self::Initializing,
            TransformState::Starting => Self::Starting,
            TransformState::Finalizing => Self::Finalizing,
            TransformState::Failing(_) => Self::Failing,
            TransformState::Cancelling(_) => Self::Cancelling,
            TransformState::Cancelled(_) => Self::Cancelled,
            TransformState::Initialized => Self::Initialized,
            TransformState::Running => Self::Running,
            TransformState::Draining => Self::Draining,
            TransformState::ClosingCycle => Self::ClosingCycle,
            TransformState::Drained => Self::Drained,
            TransformState::Holding => Self::Holding,
            TransformState::Held => Self::Held,
            TransformState::Failed(_) => Self::Failed,
            TransformState::_Phantom(_) => unreachable!(),
        }
    }
}

impl<H> From<&TransformEvent<H>> for SupervisorEventName {
    fn from(event: &TransformEvent<H>) -> Self {
        match event {
            TransformEvent::Initialize => Self::Initialize,
            TransformEvent::InitializationCompleted => Self::InitializationCompleted,
            TransformEvent::ActivationCompleted => Self::ActivationCompleted,
            TransformEvent::FinalizationCompleted => Self::FinalizationCompleted,
            TransformEvent::TerminationSettled => Self::TerminationSettled,
            TransformEvent::Ready => Self::Ready,
            TransformEvent::ReceivedEOF => Self::ReceivedEof,
            TransformEvent::BeginDrain => Self::BeginDrain,
            TransformEvent::DrainComplete => Self::DrainComplete,
            TransformEvent::CycleDrained => Self::CycleDrained,
            TransformEvent::CycleClosed => Self::CycleClosed,
            TransformEvent::RecordingEnded => Self::RecordingEnded,
            TransformEvent::HoldSettled => Self::HoldSettled,
            TransformEvent::Error(_) => Self::Error,
            TransformEvent::_Phantom(_) => unreachable!(),
        }
    }
}

// Manual implementations for TransformEvent
impl<H> Clone for TransformEvent<H> {
    fn clone(&self) -> Self {
        match self {
            Self::Initialize => Self::Initialize,
            Self::InitializationCompleted => Self::InitializationCompleted,
            Self::ActivationCompleted => Self::ActivationCompleted,
            Self::FinalizationCompleted => Self::FinalizationCompleted,
            Self::TerminationSettled => Self::TerminationSettled,

            Self::Ready => Self::Ready,
            Self::ReceivedEOF => Self::ReceivedEOF,
            Self::BeginDrain => Self::BeginDrain,
            Self::DrainComplete => Self::DrainComplete,
            Self::CycleDrained => Self::CycleDrained,
            Self::CycleClosed => Self::CycleClosed,
            Self::RecordingEnded => Self::RecordingEnded,
            Self::HoldSettled => Self::HoldSettled,
            Self::Error(msg) => Self::Error(msg.clone()),
            Self::_Phantom(_) => Self::_Phantom(PhantomData),
        }
    }
}

impl<H> std::fmt::Debug for TransformEvent<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Initialize => write!(f, "Initialize"),
            Self::InitializationCompleted => write!(f, "InitializationCompleted"),
            Self::ActivationCompleted => write!(f, "ActivationCompleted"),
            Self::FinalizationCompleted => write!(f, "FinalizationCompleted"),
            Self::TerminationSettled => write!(f, "TerminationSettled"),

            Self::Ready => write!(f, "Ready"),
            Self::ReceivedEOF => write!(f, "ReceivedEOF"),
            Self::BeginDrain => write!(f, "BeginDrain"),
            Self::DrainComplete => write!(f, "DrainComplete"),
            Self::CycleDrained => write!(f, "CycleDrained"),
            Self::CycleClosed => write!(f, "CycleClosed"),
            Self::RecordingEnded => write!(f, "RecordingEnded"),
            Self::HoldSettled => write!(f, "HoldSettled"),
            Self::Error(msg) => write!(f, "Error({msg:?})"),
            Self::_Phantom(_) => write!(f, "_Phantom"),
        }
    }
}

impl<H: Send + Sync + 'static> crate::supervised_base::with_external_events::ExternalControlEvent
    for TransformEvent<H>
{
    fn discard_details(
        &self,
    ) -> (
        obzenflow_core::event::CommandDiscardDisposition,
        Option<String>,
    ) {
        crate::stages::common::stage_handle::discarded_control_details(match self {
            Self::Error(message) => Some(message.as_str()),
            Self::InitializationCompleted
            | Self::ActivationCompleted
            | Self::FinalizationCompleted
            | Self::TerminationSettled
            | Self::HoldSettled => None,
            Self::Initialize
            | Self::Ready
            | Self::ReceivedEOF
            | Self::BeginDrain
            | Self::DrainComplete
            | Self::CycleDrained
            | Self::CycleClosed
            | Self::RecordingEnded => None,
            Self::_Phantom(_) => unreachable!("PhantomData variant"),
        })
    }
}

// ============================================================================
// FSM Actions
// ============================================================================

/// Actions that transform FSM transitions can emit
pub(crate) enum TransformAction<H> {
    Host(crate::supervised_base::handler_supervised::SupervisorAction<TransformEvent<H>>),
    /// Allocate resources (writer ID, subscriptions)
    AllocateResources,

    /// Publish running event to journal
    PublishRunning,

    /// Forward EOF event downstream
    ForwardEOF,

    /// Drain the handler after the upstream subscription queue has been drained.
    DrainHandler,

    /// Send completion event to journal
    SendCompletion,

    /// Send failure event to journal with metrics
    SendFailure {
        message: String,
    },

    TruncateEnd,

    ReleaseInputs,

    /// Clean up all resources
    Cleanup,

    #[doc(hidden)]
    _Phantom(PhantomData<H>),
}

// Manual implementations for TransformAction
impl<H> Clone for TransformAction<H> {
    fn clone(&self) -> Self {
        match self {
            Self::Host(action) => Self::Host(action.clone()),

            Self::AllocateResources => Self::AllocateResources,
            Self::PublishRunning => Self::PublishRunning,
            Self::ForwardEOF => Self::ForwardEOF,
            Self::DrainHandler => Self::DrainHandler,
            Self::SendCompletion => Self::SendCompletion,
            Self::SendFailure { message } => Self::SendFailure {
                message: message.clone(),
            },
            Self::TruncateEnd => Self::TruncateEnd,
            Self::ReleaseInputs => Self::ReleaseInputs,
            Self::Cleanup => Self::Cleanup,
            Self::_Phantom(_) => Self::_Phantom(PhantomData),
        }
    }
}

impl<H> std::fmt::Debug for TransformAction<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Host(action) => action.fmt(f),

            Self::AllocateResources => write!(f, "AllocateResources"),
            Self::PublishRunning => write!(f, "PublishRunning"),
            Self::ForwardEOF => write!(f, "ForwardEOF"),
            Self::DrainHandler => write!(f, "DrainHandler"),
            Self::SendCompletion => write!(f, "SendCompletion"),
            Self::SendFailure { message } => write!(f, "SendFailure({message:?})"),
            Self::TruncateEnd => write!(f, "TruncateEnd"),
            Self::ReleaseInputs => write!(f, "ReleaseInputs"),
            Self::Cleanup => write!(f, "Cleanup"),
            Self::_Phantom(_) => write!(f, "_Phantom"),
        }
    }
}

// ============================================================================
// FSM Context
// ============================================================================

/// Context for transform handlers - contains everything actions need
pub(crate) struct TransformResources<H: UnifiedTransformHandler> {
    pub(crate) sink_batch: Option<super::supervisor::sink_batch::SinkBatch>,
    /// The handler instance (owned - allows `drain(&mut self)` without locks)
    pub handler: Option<H>,

    /// This transform's stage ID
    pub stage_id: obzenflow_core::StageId,

    /// Human-readable stage name for logging
    pub stage_name: String,

    /// Runtime observer bundle attached to this stage.
    pub observers: crate::stages::observer::StageObserverBundle,

    /// Flow name for flow context
    pub flow_name: String,

    /// Flow ID from pipeline
    pub flow_id: FlowId,

    /// Data journal for writing chain events
    pub data_journal: Arc<dyn Journal<ChainEvent>>,

    /// Stage-local effect history loaded from replay archive.
    pub effect_history: Option<Arc<EffectHistory>>,

    pub current_run_history: CurrentRunHistory,

    /// Runtime execution strategy (FLOWIP-120r).
    pub runtime_execution: crate::execution::RuntimeExecution,

    /// Flow-scoped typed ports available to replay-safe effects.
    pub effect_ports: EffectPortRegistry,

    /// Descriptor-owned effect declarations for replay-safe effect invocation.
    pub effect_declarations: Vec<EffectDeclaration>,

    /// Exact generated-input direct-fact admission bounds.
    pub direct_fact_plan: DirectFactPlan,

    /// At most one generated map/finalize invocation may be parked or active.
    pub(crate) direct_fact_continuation: Option<DirectFactContinuation>,

    /// Error journal for writing error events (FLOWIP-082e)
    pub error_journal: Arc<dyn Journal<ChainEvent>>,

    /// System journal for writing lifecycle events

    /// Writer ID for this transform (initialized during setup)
    pub writer_id: Option<WriterId>,

    /// FLOWIP-010 §7: build-resolved lineage policy from stage resources.
    pub lineage_policy: obzenflow_core::config::LineagePolicy,

    /// Subscription to upstream events
    pub subscription: Option<UpstreamSubscription<ChainEvent>>,

    /// FSM-owned contract state for each upstream reader (aligned with subscription readers)
    pub contract_state: Vec<ReaderProgress>,

    /// Last supervisor-driven contract check instant (FLOWIP-080r).
    pub(crate) last_contract_check: Option<tokio::time::Instant>,

    /// Control event handling strategy
    pub control_strategy: Arc<dyn SignalGate>,

    /// Durable per-stage signal-strategy scratch (FLOWIP-115c): owned by
    /// runtime so a strategy can accumulate state across signals.
    pub processing_context: crate::stages::common::control_strategies::ProcessingContext,

    /// EOF event to forward when draining completes
    pub buffered_eof: Option<ChainEvent>,

    /// Worst-wins join over the inputs' terminal EOF kinds (FLOWIP-095k).
    pub terminal_eof_kind: Option<EofKind>,

    pub terminal_eof_cause: EofCause,

    /// Stage instrumentation for metrics tracking
    pub instrumentation: Arc<StageInstrumentation>,

    /// Bound subscription factory for this stage's upstreams
    pub upstream_subscription_factory: BoundSubscriptionFactory,

    /// Backpressure writer handle for this stage's journal (FLOWIP-086k).
    pub backpressure_writer: BackpressureWriter,

    pub output_contract: OutcomeContract,

    /// Backpressure readers keyed by upstream stage ID (FLOWIP-086k).
    pub backpressure_readers: HashMap<StageId, BackpressureReader>,

    /// Pending data outputs blocked on downstream credits (Phase 1: bounded to one input).
    pub(crate) pending_outputs:
        VecDeque<crate::stages::common::supervision::backpressure_drain::PendingOutput>,

    /// Parent envelope for pending outputs (input that produced them).
    pub(crate) pending_parent: Option<DeliveredRecord<ChainPayload>>,

    /// Upstream stage awaiting a consumption ack once pending outputs are drained.
    pub(crate) pending_ack_upstream: Option<StageId>,

    /// Backpressure activity pulse accumulator (Hz UI animation driver).

    /// Start of the current backpressure stall episode; anchored at the
    /// first credit miss, cleared on successful reserve (FLOWIP-115e).
    pub(crate) backpressure_stall: crate::backpressure::StallEpisode,

    /// Flow-scoped backpressure registry (FLOWIP-051n quiescence predicate).
    pub(crate) backpressure_registry: Arc<BackpressureRegistry>,

    /// Cycle guard configuration for this stage (FLOWIP-051l, FLOWIP-051n).
    pub(crate) cycle_guard_config: Option<CycleGuardConfig>,

    /// External EOFs received by SCC entry points, keyed by upstream stage id (FLOWIP-051n).
    pub(crate) external_eofs_received: HashSet<StageId>,

    /// Whether a Drain terminal intent has been received at the SCC entry point (FLOWIP-051n).
    pub(crate) drain_received: bool,

    /// Buffered terminal envelope (EOF or Drain) held by SCC entry points until quiescence (FLOWIP-051n).
    pub(crate) buffered_terminal_envelope: Option<DeliveredRecord<ChainPayload>>,

    /// Optional per-stage heartbeat task (FLOWIP-063e).
    pub(crate) heartbeat: Option<HeartbeatHandle>,

    pub(crate) catch_up: crate::stages::common::supervision::catch_up::CatchUpHandle,

    pub(crate) stage_constants: Option<Arc<StageConstants>>,

    pub(crate) flow_context: Arc<FlowContext>,
}

impl<H: UnifiedTransformHandler> TransformResources<H> {
    pub(crate) fn stage_label(&self) -> &'static str {
        match self.flow_context.stage_type {
            obzenflow_core::event::context::StageType::Sink => "Sink",
            _ => "Transform",
        }
    }
}

pub(crate) struct TransformContext<H: UnifiedTransformHandler> {
    pub(crate) resources: Option<TransformResources<H>>,
    pub(crate) instrumentation: Arc<StageInstrumentation>,
}

impl<H: UnifiedTransformHandler> TransformContext<H> {
    pub(crate) fn new(resources: TransformResources<H>) -> Self {
        Self {
            instrumentation: resources.instrumentation.clone(),
            resources: Some(resources),
        }
    }
    pub(crate) fn resources_mut(
        &mut self,
    ) -> Result<&mut TransformResources<H>, obzenflow_fsm::FsmError> {
        self.resources.as_mut().ok_or_else(|| {
            obzenflow_fsm::FsmError::HandlerError(
                "transform resources belong to a pending operation".into(),
            )
        })
    }
}
impl<H: UnifiedTransformHandler + 'static> FsmContext for TransformContext<H> {}

// ============================================================================
// FSM Action Implementation
// ============================================================================

#[async_trait::async_trait]
impl<H: UnifiedTransformHandler + Send + Sync + 'static> FsmAction for TransformAction<H> {
    type Context = TransformContext<H>;

    async fn execute(&self, ctx: &mut Self::Context) -> Result<(), obzenflow_fsm::FsmError> {
        self.execute_resources(ctx.resources_mut()?).await
    }
}

impl<H: UnifiedTransformHandler + Send + Sync + 'static> TransformAction<H> {
    pub(crate) async fn execute_resources(
        &self,
        ctx: &mut TransformResources<H>,
    ) -> Result<(), obzenflow_fsm::FsmError> {
        match self {
            TransformAction::Host(_) => Err(obzenflow_fsm::FsmError::HandlerError(
                "host action requires the supervised runner".into(),
            )),

            TransformAction::AllocateResources => {
                // Create WriterId from our StageId
                let writer_id = WriterId::from(ctx.stage_id);
                ctx.writer_id = Some(writer_id);

                // Initialize FSM-owned contract state for each upstream reader
                let upstream_ids = ctx.upstream_subscription_factory.upstream_stage_ids();
                ctx.contract_state = upstream_ids.into_iter().map(ReaderProgress::new).collect();

                // Build subscription from bound factory (with contracts)
                let subscription = ctx
                    .upstream_subscription_factory
                    .build_with_contracts(ContractsWiring {
                        writer_id,
                        contract_journal: ctx.data_journal.clone(),
                        config: ContractConfig::default(),
                        reader_stage: Some(ctx.stage_id),
                        cycle_guard_config: ctx.cycle_guard_config.clone(),
                    })
                    .await
                    .map_err(|e| {
                        obzenflow_fsm::FsmError::HandlerError(format!(
                            "Failed to create subscription: {e}"
                        ))
                    })?
                    .with_contract_flow_context(make_flow_context(
                        &ctx.flow_name,
                        &ctx.flow_id.to_string(),
                        &ctx.stage_name,
                        ctx.stage_id,
                        ctx.flow_context.stage_type,
                    ))
                    .with_contract_measurements(ctx.instrumentation.clone());

                ctx.subscription = Some(subscription);

                // archive-io: recorded effect history is genuine I/O, not a phase decision (FLOWIP-120r).
                let recorded_history = ctx.runtime_execution.archive_for_io();
                if let Some(archive) = recorded_history {
                    let stage = obzenflow_core::StageKey::from(ctx.stage_name.clone());
                    let handler = ctx.handler.as_ref().ok_or_else(|| {
                        obzenflow_fsm::FsmError::HandlerError(format!(
                            "transform '{}' has no handler to load its effect history",
                            ctx.stage_name
                        ))
                    })?;
                    let history =
                        EffectHistory::load(archive, &stage, handler.effect_history_scan())
                            .await
                            .map_err(|e| {
                                obzenflow_fsm::FsmError::HandlerError(format!(
                                    "Failed to load effect history for '{}': {e}",
                                    ctx.stage_name
                                ))
                            })?;
                    let history = Arc::new(history);
                    ctx.catch_up.install_history(history.clone()).await;
                    ctx.effect_history = Some(history);
                }

                let stage_logic_version = ctx
                    .handler
                    .as_ref()
                    .ok_or_else(|| {
                        obzenflow_fsm::FsmError::HandlerError(format!(
                            "transform '{}' has no handler to declare its logic version",
                            ctx.stage_name
                        ))
                    })?
                    .stage_logic_version()
                    .to_string();
                let heartbeat_state = ctx.heartbeat.as_ref().map(|h| h.state.clone());
                ctx.stage_constants = Some(Arc::new(StageConstants {
                    flow_id: ctx.flow_id,
                    stage_id: ctx.stage_id,
                    stage_key: ctx.stage_name.clone(),
                    writer_id,
                    stage_logic_version,
                    data_journal: ctx.data_journal.clone(),
                    flow_context: Some(FlowContext::clone(&ctx.flow_context)),
                    observers: Some(ctx.observers.clone()),
                    instrumentation: Some(ctx.instrumentation.clone()),
                    heartbeat_state: heartbeat_state.clone(),
                    effect_history: ctx.effect_history.clone(),
                    current_run_history: ctx.current_run_history.clone(),
                    runtime_execution: ctx.runtime_execution.clone(),
                    effect_ports: ctx.effect_ports.clone(),
                    effect_declarations: ctx.effect_declarations.clone(),
                    output_contract: ctx.output_contract.clone(),
                    input_holds: crate::effects::InputHolds::new(
                        ctx.backpressure_readers.values().cloned(),
                        heartbeat_state,
                    ),
                    lineage: ctx.lineage_policy,
                    catch_up: Some(ctx.catch_up.clone()),
                }));

                tracing::info!(
                    stage_name = %ctx.stage_name,
                    upstream_count = ctx.upstream_subscription_factory.upstream_stage_ids().len(),
                    "{} allocated resources and created subscription",
                    ctx.stage_label()
                );
                Ok(())
            }

            TransformAction::PublishRunning => {
                lifecycle_actions::publish_running(
                    &ctx.data_journal,
                    crate::stages::common::supervision::flow_context_factory::make_flow_context(
                        &ctx.flow_name,
                        &ctx.flow_id.to_string(),
                        &ctx.stage_name,
                        ctx.stage_id,
                        ctx.flow_context.stage_type,
                    ),
                )
                .await?;
                let scope = ctx.runtime_execution.stage_scope(ctx.stage_id);
                run_stage_lifecycle_observers(
                    &ctx.observers,
                    scope,
                    StageLifecyclePhase::Running,
                    || {
                        (
                            ctx.flow_id,
                            FlowContext {
                                flow_name: ctx.flow_name.clone(),
                                flow_id: ctx.flow_id.to_string(),
                                stage_name: ctx.stage_name.clone(),
                                stage_id: ctx.stage_id,
                                stage_type: ctx.flow_context.stage_type,
                            },
                        )
                    },
                );
                Ok(())
            }

            TransformAction::DrainHandler => {
                let handler = ctx
                    .handler
                    .as_mut()
                    .expect("handler available before cleanup");
                handler.drain().await.map_err(|e| {
                    obzenflow_fsm::FsmError::HandlerError(format!(
                        "Failed to drain transform handler: {e:?}"
                    ))
                })?;
                Ok(())
            }

            TransformAction::ForwardEOF => {
                let writer_id = ctx.writer_id.ok_or_else(|| {
                    obzenflow_fsm::FsmError::HandlerError(
                        "No writer ID available to forward EOF".to_string(),
                    )
                })?;

                // Preserve causal metadata from the buffered EOF (if any) but
                // always emit an EOF authored by this stage with this stage's
                // own committed Data frontier.
                let buffered = ctx.buffered_eof.take();
                // FLOWIP-095k: the authored kind is the worst-wins join over the
                // inputs' terminal kinds; Natural covers the drain-terminated
                // path where no EOF was received.
                let eof_kind = ctx.terminal_eof_kind.unwrap_or(EofKind::Natural);
                let mut upstream_vector_clock = None;
                let runtime_context = ctx.instrumentation.snapshot();
                let (authored_writer_seq, writer_seq_by_event_type, authored_last_event_id) =
                    ctx.instrumentation.authored_data_frontier();

                if let Some(buffered_event) = buffered {
                    if let ChainPayload::FlowControl(FlowControlPayload::Eof {
                        writer_seq: _,
                        vector_clock,
                        ..
                    }) = buffered_event.payload.clone()
                    {
                        upstream_vector_clock = vector_clock;
                        // We intentionally ignore the upstream writer_seq and
                        // last_event_id and advertise our own position below.
                    }
                }

                let mut eof_event = ChainEventFactory::eof_event_with_kind(writer_id, eof_kind);

                if let ChainPayload::FlowControl(FlowControlPayload::Eof {
                    writer_id: ref mut eof_writer,
                    cause,
                    writer_seq,
                    writer_seq_by_event_type: eof_writer_seq_by_event_type,
                    writer_seq_by_event_type_complete,
                    vector_clock,
                    last_event_id,
                    ..
                }) = &mut eof_event.payload
                {
                    *eof_writer = Some(writer_id);
                    *cause = ctx.terminal_eof_cause;
                    *writer_seq = Some(authored_writer_seq);
                    *eof_writer_seq_by_event_type = writer_seq_by_event_type.clone();
                    *writer_seq_by_event_type_complete = true;
                    if let Some(vc) = upstream_vector_clock {
                        *vector_clock = Some(vc);
                    }
                    *last_event_id = authored_last_event_id;
                }

                // Attach flow/runtime context for downstream contract tracking
                eof_event.flow_context = FlowContext {
                    flow_name: ctx.flow_name.clone(),
                    flow_id: ctx.flow_id.to_string(),
                    stage_name: ctx.stage_name.clone(),
                    stage_id: ctx.stage_id,
                    stage_type: ctx.flow_context.stage_type,
                };
                eof_event.runtime = Some(runtime_context);

                crate::stages::common::supervision::output_committer::commit_control_output(
                    &ctx.data_journal,
                    &ctx.instrumentation,
                    eof_event,
                )
                .await
                .map_err(|e| {
                    obzenflow_fsm::FsmError::HandlerError(format!("Failed to forward EOF: {e}"))
                })?;

                tracing::info!(
                    stage_name = %ctx.stage_name,
                    "{} forwarded EOF downstream",
                    ctx.stage_label()
                );
                Ok(())
            }

            TransformAction::SendCompletion => {
                if let Some(heartbeat) = &ctx.heartbeat {
                    heartbeat.state.mark_completed();
                }

                lifecycle_actions::send_completion(
                    &ctx.data_journal,
                    crate::stages::common::supervision::flow_context_factory::make_flow_context(
                        &ctx.flow_name,
                        &ctx.flow_id.to_string(),
                        &ctx.stage_name,
                        ctx.stage_id,
                        ctx.flow_context.stage_type,
                    ),
                    ctx.instrumentation.as_ref(),
                )
                .await?;
                let scope = ctx.runtime_execution.stage_scope(ctx.stage_id);
                run_stage_lifecycle_observers(
                    &ctx.observers,
                    scope,
                    StageLifecyclePhase::Completed,
                    || {
                        (
                            ctx.flow_id,
                            FlowContext {
                                flow_name: ctx.flow_name.clone(),
                                flow_id: ctx.flow_id.to_string(),
                                stage_name: ctx.stage_name.clone(),
                                stage_id: ctx.stage_id,
                                stage_type: ctx.flow_context.stage_type,
                            },
                        )
                    },
                );
                Ok(())
            }

            TransformAction::SendFailure { message } => {
                lifecycle_actions::send_failure(
                    &ctx.data_journal,
                    crate::stages::common::supervision::flow_context_factory::make_flow_context(
                        &ctx.flow_name,
                        &ctx.flow_id.to_string(),
                        &ctx.stage_name,
                        ctx.stage_id,
                        ctx.flow_context.stage_type,
                    ),
                    message,
                    &ctx.instrumentation,
                    None,
                )
                .await?;
                let scope = ctx.runtime_execution.stage_scope(ctx.stage_id);
                run_stage_lifecycle_observers(
                    &ctx.observers,
                    scope,
                    StageLifecyclePhase::Failed,
                    || {
                        (
                            ctx.flow_id,
                            FlowContext {
                                flow_name: ctx.flow_name.clone(),
                                flow_id: ctx.flow_id.to_string(),
                                stage_name: ctx.stage_name.clone(),
                                stage_id: ctx.stage_id,
                                stage_type: ctx.flow_context.stage_type,
                            },
                        )
                    },
                );
                Ok(())
            }

            TransformAction::TruncateEnd => {
                ctx.terminal_eof_kind = Some(
                    ctx.terminal_eof_kind
                        .unwrap_or(EofKind::Natural)
                        .worst(EofKind::Truncated),
                );
                tracing::info!(
                    stage_name = %ctx.stage_name,
                    "The stage {} holds an input whose call has no recorded outcome",
                    ctx.stage_label()
                );
                Ok(())
            }

            TransformAction::ReleaseInputs => {
                for reader in ctx.backpressure_readers.values() {
                    reader.release();
                }
                Ok(())
            }

            TransformAction::Cleanup => {
                ctx.handler.take();
                ctx.subscription.take();
                if let Some(heartbeat) = ctx.heartbeat.take() {
                    heartbeat.cancel();
                }

                lifecycle_actions::cleanup_best_effort(
                    ctx.stage_label(),
                    &ctx.stage_name,
                    || async { Ok::<(), ()>(()) },
                )
                .await;
                Ok(())
            }

            TransformAction::_Phantom(_) => unreachable!("PhantomData variant"),
        }
    }
}
