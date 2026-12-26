// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! FSM phases and the owner results which advance them.

use crate::pipeline::termination::ExecutionOutcome;
use crate::pipeline::{FlowStopMode, PipelineControl, PipelineState};
use crate::stages::common::stage_handle::{StageAck, StageExit, StageFailure};
use obzenflow_core::event::payloads::supervisor_transition::{
    SupervisorEventName, SupervisorStateName,
};
use obzenflow_fsm::{EventVariant, StateVariant};

#[derive(Clone, Debug, PartialEq, StateVariant)]
pub(crate) enum PipelineFsmState {
    Created,
    Registering,
    InitializingStages,
    StartingConsumers,
    PublishingReady,
    ReadyForRun,
    PublishingStart,
    StartingSources,
    PublishingRunning,
    Running,
    Draining,
    CancellingChildren,
    FailingChildren { cause: String },
    PublishingTerminal,
    FinalizingMetrics,
    PublishingFinalMarker,
    Finished { outcome: ExecutionOutcome },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PublicationStep {
    Ready,
    Start,
    Running,
    Terminal,
    Stop,
    /// Evidence no transition waits on.
    Evidence,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum PipelineDeadline {
    GracefulStop,
    StageCleanup,
    Metrics,
}

#[derive(Clone, Debug, EventVariant)]
pub(crate) enum PipelineFsmEvent {
    Bootstrap,
    RegistrationCompleted,
    Start,
    GracefulStop {
        timeout: std::time::Duration,
    },
    Cancel,
    Abort {
        reason: String,
    },
    ChildAcknowledged(StageAck),
    ChildFailed(StageFailure),
    ChildExited(StageExit),
    ChildHeld(StageAck),
    ChildCaughtUp(StageAck),
    /// A stage of a resumed run crossed into the resume generation.
    StagesCrossed,
    RecordingEnded,
    MetricsReady(crate::stages::common::stage_lifecycle::MilestoneAck),
    MetricsExited(crate::stages::common::stage_lifecycle::LifecycleExit),
    ReadyPublished,
    StartPublished,
    RunningPublished,
    TerminalPublished,
    FinalizationCompleted {
        error: Option<String>,
    },
    GracefulStopExpired,
    StageCleanupExpired,
    MetricsExpired,
    /// The outstanding set for this phase is empty. The FSM checks it again.
    PhaseSatisfied,
    OperationalFailure {
        message: String,
    },
    ObservationEnded,
}

impl From<&PipelineFsmState> for SupervisorStateName {
    fn from(state: &PipelineFsmState) -> Self {
        match state {
            PipelineFsmState::Created => Self::Created,
            PipelineFsmState::Registering => Self::Registering,
            PipelineFsmState::InitializingStages => Self::InitializingStages,
            PipelineFsmState::StartingConsumers => Self::StartingConsumers,
            PipelineFsmState::PublishingReady => Self::PublishingReady,
            PipelineFsmState::ReadyForRun => Self::ReadyForRun,
            PipelineFsmState::PublishingStart => Self::PublishingStart,
            PipelineFsmState::StartingSources => Self::StartingSources,
            PipelineFsmState::PublishingRunning => Self::PublishingRunning,
            PipelineFsmState::Running => Self::Running,
            PipelineFsmState::Draining => Self::Draining,
            PipelineFsmState::CancellingChildren => Self::CancellingChildren,
            PipelineFsmState::FailingChildren { .. } => Self::FailingChildren,
            PipelineFsmState::PublishingTerminal => Self::PublishingTerminal,
            PipelineFsmState::FinalizingMetrics => Self::FinalizingMetrics,
            PipelineFsmState::PublishingFinalMarker => Self::PublishingFinalMarker,
            PipelineFsmState::Finished { .. } => Self::Finished,
        }
    }
}

impl From<&PipelineFsmEvent> for SupervisorEventName {
    fn from(event: &PipelineFsmEvent) -> Self {
        match event {
            PipelineFsmEvent::Bootstrap => Self::Bootstrap,
            PipelineFsmEvent::RegistrationCompleted => Self::RegistrationCompleted,
            PipelineFsmEvent::Start => Self::Start,
            PipelineFsmEvent::GracefulStop { .. } => Self::GracefulStop,
            PipelineFsmEvent::Cancel => Self::Cancel,
            PipelineFsmEvent::Abort { .. } => Self::Abort,
            PipelineFsmEvent::ChildAcknowledged(_) => Self::ChildAcknowledged,
            PipelineFsmEvent::ChildFailed(_) => Self::ChildFailed,
            PipelineFsmEvent::ChildExited(_) => Self::ChildExited,
            PipelineFsmEvent::ChildHeld(_) => Self::ChildHeld,
            PipelineFsmEvent::ChildCaughtUp(_) => Self::ChildCaughtUp,
            PipelineFsmEvent::StagesCrossed => Self::StagesCrossed,
            PipelineFsmEvent::RecordingEnded => Self::RecordingEnded,
            PipelineFsmEvent::MetricsReady(_) => Self::MetricsReady,
            PipelineFsmEvent::MetricsExited(_) => Self::MetricsExited,
            PipelineFsmEvent::ReadyPublished => Self::ReadyPublished,
            PipelineFsmEvent::StartPublished => Self::StartPublished,
            PipelineFsmEvent::RunningPublished => Self::RunningPublished,
            PipelineFsmEvent::TerminalPublished => Self::TerminalPublished,
            PipelineFsmEvent::FinalizationCompleted { .. } => Self::FinalizationCompleted,
            PipelineFsmEvent::GracefulStopExpired => Self::GracefulStopExpired,
            PipelineFsmEvent::StageCleanupExpired => Self::StageCleanupExpired,
            PipelineFsmEvent::MetricsExpired => Self::MetricsExpired,
            PipelineFsmEvent::PhaseSatisfied => Self::PhaseSatisfied,
            PipelineFsmEvent::OperationalFailure { .. } => Self::OperationalFailure,
            PipelineFsmEvent::ObservationEnded => Self::ObservationEnded,
        }
    }
}

impl From<PipelineControl> for PipelineFsmEvent {
    fn from(control: PipelineControl) -> Self {
        match control {
            PipelineControl::Start => Self::Start,
            PipelineControl::Stop {
                mode: FlowStopMode::Graceful { timeout },
            } => Self::GracefulStop { timeout },
            PipelineControl::Stop {
                mode: FlowStopMode::Cancel,
            } => Self::Cancel,
            PipelineControl::Abort { reason } => Self::Abort { reason },
        }
    }
}
impl From<PipelineDeadline> for PipelineFsmEvent {
    fn from(deadline: PipelineDeadline) -> Self {
        match deadline {
            PipelineDeadline::GracefulStop => Self::GracefulStopExpired,
            PipelineDeadline::StageCleanup => Self::StageCleanupExpired,
            PipelineDeadline::Metrics => Self::MetricsExpired,
        }
    }
}
impl PipelineFsmState {
    pub(crate) fn public_state(&self) -> PipelineState {
        match self {
            Self::Created => PipelineState::Created,
            Self::Registering => PipelineState::Registering,
            Self::InitializingStages => PipelineState::InitializingStages,
            Self::StartingConsumers => PipelineState::StartingConsumers,
            Self::PublishingReady => PipelineState::PublishingReady,
            Self::ReadyForRun => PipelineState::ReadyForRun,
            Self::PublishingStart => PipelineState::PublishingStart,
            Self::StartingSources => PipelineState::StartingSources,
            Self::PublishingRunning => PipelineState::PublishingRunning,
            Self::Running => PipelineState::Running,
            Self::Draining => PipelineState::Draining,
            Self::CancellingChildren => PipelineState::CancellingChildren,
            Self::PublishingTerminal => PipelineState::PublishingTerminal,
            Self::FinalizingMetrics => PipelineState::FinalizingMetrics,
            Self::PublishingFinalMarker => PipelineState::PublishingFinalMarker,
            Self::FailingChildren { cause } => PipelineState::FailingChildren {
                cause: cause.clone(),
            },
            Self::Finished {
                outcome: ExecutionOutcome::Completed | ExecutionOutcome::NotStarted,
            } => PipelineState::Drained,
            Self::Finished {
                outcome: ExecutionOutcome::Cancelled { reason },
            } => PipelineState::Cancelled {
                reason: reason.clone(),
            },
            Self::Finished {
                outcome: ExecutionOutcome::Failed(failure),
            } => PipelineState::Failed {
                reason: failure.reason.clone(),
                failure_cause: failure.cause.clone(),
            },
        }
    }
}
