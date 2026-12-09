// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! `execution` gives the runtime a strategy for each run mode.
//!
//! At startup, [`RuntimeExecution`] selects a strategy from the operator's
//! [`RuntimeMode`]. [`Live`](RuntimeMode::Live) processes new work.
//! [`Replay`](RuntimeMode::Replay) reconstructs the recording and drains at its
//! end. [`Resume`](RuntimeMode::Resume) catches up to the recorded position
//! for each stage, then continues live. [`Rebuild`](RuntimeMode::Rebuild)
//! reconstructs the recording and writes again only to the destinations of the
//! sink stages that the operator selects.

use crate::metrics::observations::ObservationRegistry;
use obzenflow_core::event::observability::ObservationRecorder;
use obzenflow_core::{FlowId, WriterId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use obzenflow_core::journal::archive_actions::{ArchiveOverrides, ReplayVerb};
use obzenflow_core::journal::ArchiveStatus;
use obzenflow_core::{MiddlewareExecutionScope, ReaderGeneration, StageId};

use crate::messaging::upstream_subscription::{AfterRecord, StageInputPosition};
use obzenflow_core::journal::archive::ReplayArchive;

/// The operator's run verb. This is the only input that picks a strategy.
///
/// Distinct from the presentation `obzenflow_infra::RunMode`, which is a
/// banner-and-footer surface and is never read for a runtime decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeMode {
    /// No replay verb: do live work, reconstruct nothing.
    Live,
    /// `Replay` reconstructs a bounded recording and drains at its end.
    Replay,
    /// `Resume` resumes a recorded run from the last fact that it committed. The
    /// new run catches up on the recording and then continues with live work.
    Resume,
    /// `Rebuild` reconstructs a recording and writes again only to the
    /// destinations of the sink stages in `stages`.
    Rebuild { stages: Vec<StageId> },
}

impl RuntimeMode {
    /// `selected` returns the mode that the run verb `verb` and the opened archive
    /// `archive` select. A rebuild names the sink stages that `rebuild_stages`
    /// returns. When a verb has no opened archive, `selected` returns that verb as
    /// the error.
    pub fn selected(
        verb: Option<ReplayVerb>,
        archive: Option<&Arc<dyn ReplayArchive>>,
        rebuild_stages: impl FnOnce() -> Vec<StageId>,
    ) -> Result<Self, ReplayVerb> {
        match (archive, verb) {
            (None, Some(verb)) => Err(verb),
            (None, None) => Ok(Self::Live),
            (Some(_), Some(ReplayVerb::Resume)) => Ok(Self::Resume),
            (Some(_), Some(ReplayVerb::Rebuild)) => Ok(Self::Rebuild {
                stages: rebuild_stages(),
            }),
            (Some(_), Some(ReplayVerb::Replay) | None) => Ok(Self::Replay),
        }
    }
}

/// A positioned point of execution: a stage plus the merged delivery rank of
/// the input being processed. The position is the canonical-merge output rank
/// (FLOWIP-095d), unique and deterministic per stage, so there is no per-input
/// key to disambiguate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExecutionPosition {
    pub stage_id: StageId,
    pub position: StageInputPosition,
    /// The delivered event's generation (FLOWIP-120n), read from the
    /// subscription at delivery. `None` where delivery carries no generation
    /// (the effect context, per F7, and pre-resume call sites). `Live` and
    /// `Replay` ignore it.
    pub generation: Option<ReaderGeneration>,
}

/// Where a caller's execution position comes from, resolved once by
/// [`RuntimeExecution::handler_scope_for`] before it dispatches to the
/// strategy. Data and cause-carrying flow control are positioned; genuinely
/// position-less work falls back to the stage-level answer.
#[derive(Debug, Clone, Copy)]
pub enum ExecutionPositionSource {
    /// A data delivery, carrying its own merged rank.
    Data {
        stage_id: StageId,
        position: StageInputPosition,
        /// The delivered event's generation (FLOWIP-120n); `None` outside
        /// resume-aware call sites.
        generation: Option<ReaderGeneration>,
    },
    /// A flow-control signal (EOF, drain, progress); it inherits the position
    /// of the data that caused it when there is one.
    FlowControl {
        stage_id: StageId,
        cause: Option<ExecutionPosition>,
    },
    /// Stage startup or teardown: no causing data, answered at stage level.
    StageLifecycle { stage_id: StageId },
}

/// Whether a source is reconstructing recorded input or polling live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceExecutionPhase {
    Live,
    Replaying,
}

/// Whether a stage's heartbeat task should run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatExecutionPolicy {
    Active,
    Suppressed,
    /// Resume catch-up: spawn the task but emit nothing until the stage's
    /// frontier crosses to live (FLOWIP-120n). The runner re-queries per tick.
    DormantUntilLive,
}

/// What a cursor without any recorded attempt means at a position
/// (FLOWIP-134i B13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnrecordedEffect {
    /// Live work: perform the effect.
    Execute,
    /// The recording claims this position, so the gap is corruption.
    Corrupt,
    /// The recording ends here; a replay stops and only a resume continues.
    RecordingEnded,
}

/// `RecordedSuccess` tells what the effect runtime does at a position with a
/// call whose recorded outcome is a success.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedSuccess {
    /// The runtime returns the recorded outcome to the stage and does not call the
    /// system.
    Reproduce,
    /// The runtime calls the system again and compares the request and the reply
    /// with the recorded call.
    Execute,
}

/// `EndOfRecording` tells what a stage does when a call of the stage reaches the
/// end of its recording.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndOfRecording {
    /// The stage stops with a stage fatal.
    Stop,
    /// The stage holds its input, writes a truncated end and waits for the
    /// pipeline to cancel it.
    Hold,
}

/// `ReproducedTransition` tells what the metrics supervisor does with a breaker
/// transition fact or a limiter mode fact that the run reproduces.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReproducedTransition {
    /// The supervisor skips the fact, so the state starts from the seed of the process.
    #[default]
    Skip,
    /// The supervisor folds the fact, so the state is the state that the recording records.
    Keep,
}

/// `InputEndCheck` tells which recorded actions the input of a stage must reach
/// before the input ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputEndCheck {
    /// The run gives the stage no recorded actions to reach.
    Unchecked,
    /// The input must reach each settled action of the stage.
    Settled,
}

/// `BindingSource` tells where a stage takes the configured values that enter
/// the identity of its calls, such as the model of an AI stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindingSource {
    /// Each call takes the value that the archive recorded.
    Recorded,
    /// A call with history keeps the value that the archive recorded, and a new
    /// call takes the value of the configuration.
    Kept,
    /// Each call takes the value of the configuration.
    Configured,
}

/// `StageRecording` tells whether a stage's recording continues past a cursor
/// that holds no recorded attempt, or ended before that cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageRecording {
    Continues,
    Ended,
}

/// Whether descriptor materialisation requires every declared effect port to
/// be registered. A replay never executes an effect, so it deliberately
/// permits an empty registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectPortRegistrationPolicy {
    Required,
    OptionalStrictReplay,
}

/// One implementation per run mode. These impls are the only place the
/// live / replay / resume behaviours differ. Every method is `&self`: the
/// trait is read-only. Consumers call it; they never match on a mode.
///
/// FLOWIP-120n adds a `Resume` impl whose state evolves during the run; that
/// state lives behind interior mutability and is mutated through a separate
/// `ResumeControl` handle, so this query trait stays read-only.
pub trait ExecutionStrategy: std::fmt::Debug + Send + Sync {
    /// Middleware execution scope for positioned work.
    fn scope_at(&self, at: ExecutionPosition) -> MiddlewareExecutionScope;
    /// Middleware execution scope for position-less work (lifecycle, causeless
    /// flow control).
    fn stage_scope(&self, stage: StageId) -> MiddlewareExecutionScope;
    /// Middleware execution scope for a position-less occurrence that still
    /// carries an in-band reader generation (for example a delivered control
    /// signal). Implementations that do not distinguish generations inherit
    /// their stage-level answer.
    fn scope_for_generation(
        &self,
        stage: StageId,
        _generation: ReaderGeneration,
    ) -> MiddlewareExecutionScope {
        self.stage_scope(stage)
    }
    /// `missing_outcome` tells what a cursor without a recorded attempt means at
    /// this position. `recording` tells whether the recording of the stage
    /// continues past the cursor.
    fn missing_outcome(&self, at: ExecutionPosition, recording: StageRecording)
        -> UnrecordedEffect;
    /// `recorded_success` tells what the effect runtime does at this position with
    /// a call whose recorded outcome is a success.
    fn recorded_success(&self, _at: ExecutionPosition) -> RecordedSuccess {
        RecordedSuccess::Reproduce
    }
    /// `end_of_recording` tells what a stage does when a call of the stage reaches
    /// the end of its recording.
    fn end_of_recording(&self, _stage: StageId) -> EndOfRecording {
        EndOfRecording::Stop
    }
    /// `input_end_check` tells which recorded actions the input of a stage must
    /// reach before the input ends.
    fn input_end_check(&self, _stage: StageId) -> InputEndCheck {
        InputEndCheck::Unchecked
    }
    /// `after_recorded_fan_in` tells what a recorded fan-in does after it follows
    /// each archived row.
    fn after_recorded_fan_in(&self) -> AfterRecord {
        AfterRecord::Record
    }
    /// `binding_source` tells where the stages take the configured values that
    /// enter the identity of their calls.
    fn binding_source(&self) -> BindingSource {
        BindingSource::Configured
    }
    /// Whether a durable Start without a terminal authorizes a new
    /// at-least-once attempt; otherwise the recording ends there.
    fn in_doubt_authorizes_attempt(&self) -> bool;
    /// Whether effect-port recipes must exist at materialisation.
    fn effect_port_registration_policy(&self) -> EffectPortRegistrationPolicy;
    /// Whether a source is reconstructing or polling live.
    fn source_phase_for(&self, stage: StageId) -> SourceExecutionPhase;
    /// Whether a stage's heartbeat task should run.
    fn heartbeat_policy_for(&self, stage: StageId) -> HeartbeatExecutionPolicy;
    /// `reproduced_transition` tells what the metrics supervisor does with a breaker
    /// transition fact or a limiter mode fact that the run reproduces.
    fn reproduced_transition(&self) -> ReproducedTransition {
        ReproducedTransition::Skip
    }
}

/// Live execution: reconstruct nothing.
#[derive(Debug)]
struct Live;

impl ExecutionStrategy for Live {
    fn scope_at(&self, _at: ExecutionPosition) -> MiddlewareExecutionScope {
        MiddlewareExecutionScope::LiveHandler
    }
    fn stage_scope(&self, _stage: StageId) -> MiddlewareExecutionScope {
        MiddlewareExecutionScope::LiveHandler
    }
    fn missing_outcome(
        &self,
        _at: ExecutionPosition,
        _recording: StageRecording,
    ) -> UnrecordedEffect {
        UnrecordedEffect::Execute
    }
    fn in_doubt_authorizes_attempt(&self) -> bool {
        true
    }
    fn effect_port_registration_policy(&self) -> EffectPortRegistrationPolicy {
        EffectPortRegistrationPolicy::Required
    }
    fn source_phase_for(&self, _stage: StageId) -> SourceExecutionPhase {
        SourceExecutionPhase::Live
    }
    fn heartbeat_policy_for(&self, _stage: StageId) -> HeartbeatExecutionPolicy {
        HeartbeatExecutionPolicy::Active
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordingEnd {
    Sealed,
    PerStage,
    AnyMiss,
}

impl RecordingEnd {
    fn of(status: ArchiveStatus, overrides: ArchiveOverrides) -> Self {
        match status {
            ArchiveStatus::Completed => Self::Sealed,
            ArchiveStatus::Cancelled => Self::PerStage,
            ArchiveStatus::Failed | ArchiveStatus::NotStarted | ArchiveStatus::Unknown => {
                if overrides.allow_incomplete_archive {
                    Self::AnyMiss
                } else {
                    Self::Sealed
                }
            }
        }
    }

    fn of_archive(archive: &dyn ReplayArchive) -> Self {
        Self::of(
            archive.archive_status(),
            ArchiveOverrides {
                allow_incomplete_archive: archive.allow_incomplete_archive(),
            },
        )
    }
}

#[derive(Debug)]
struct Replay {
    recording_end: RecordingEnd,
}

impl ExecutionStrategy for Replay {
    fn scope_at(&self, _at: ExecutionPosition) -> MiddlewareExecutionScope {
        MiddlewareExecutionScope::StrictReplayHandler
    }
    fn stage_scope(&self, _stage: StageId) -> MiddlewareExecutionScope {
        MiddlewareExecutionScope::StrictReplayHandler
    }
    fn missing_outcome(
        &self,
        _at: ExecutionPosition,
        recording: StageRecording,
    ) -> UnrecordedEffect {
        match (self.recording_end, recording) {
            (RecordingEnd::Sealed, _) | (RecordingEnd::PerStage, StageRecording::Continues) => {
                UnrecordedEffect::Corrupt
            }
            (RecordingEnd::PerStage, StageRecording::Ended) | (RecordingEnd::AnyMiss, _) => {
                UnrecordedEffect::RecordingEnded
            }
        }
    }
    fn after_recorded_fan_in(&self) -> AfterRecord {
        AfterRecord::Canonical
    }
    fn binding_source(&self) -> BindingSource {
        BindingSource::Recorded
    }
    fn in_doubt_authorizes_attempt(&self) -> bool {
        false
    }
    fn effect_port_registration_policy(&self) -> EffectPortRegistrationPolicy {
        EffectPortRegistrationPolicy::OptionalStrictReplay
    }
    fn reproduced_transition(&self) -> ReproducedTransition {
        ReproducedTransition::Keep
    }
    fn source_phase_for(&self, _stage: StageId) -> SourceExecutionPhase {
        SourceExecutionPhase::Replaying
    }
    fn heartbeat_policy_for(&self, _stage: StageId) -> HeartbeatExecutionPolicy {
        HeartbeatExecutionPolicy::Suppressed
    }
}

#[derive(Debug)]
struct Rebuild {
    named: std::collections::HashSet<StageId>,
}

impl ExecutionStrategy for Rebuild {
    fn scope_at(&self, _at: ExecutionPosition) -> MiddlewareExecutionScope {
        MiddlewareExecutionScope::StrictReplayHandler
    }
    fn stage_scope(&self, _stage: StageId) -> MiddlewareExecutionScope {
        MiddlewareExecutionScope::StrictReplayHandler
    }
    fn missing_outcome(
        &self,
        _at: ExecutionPosition,
        _recording: StageRecording,
    ) -> UnrecordedEffect {
        UnrecordedEffect::RecordingEnded
    }
    fn recorded_success(&self, at: ExecutionPosition) -> RecordedSuccess {
        if self.named.contains(&at.stage_id) {
            RecordedSuccess::Execute
        } else {
            RecordedSuccess::Reproduce
        }
    }
    fn end_of_recording(&self, _stage: StageId) -> EndOfRecording {
        EndOfRecording::Hold
    }
    fn input_end_check(&self, stage: StageId) -> InputEndCheck {
        if self.named.contains(&stage) {
            InputEndCheck::Settled
        } else {
            InputEndCheck::Unchecked
        }
    }
    fn after_recorded_fan_in(&self) -> AfterRecord {
        AfterRecord::Canonical
    }
    fn binding_source(&self) -> BindingSource {
        BindingSource::Recorded
    }
    fn in_doubt_authorizes_attempt(&self) -> bool {
        false
    }
    fn effect_port_registration_policy(&self) -> EffectPortRegistrationPolicy {
        EffectPortRegistrationPolicy::Required
    }
    fn reproduced_transition(&self) -> ReproducedTransition {
        ReproducedTransition::Keep
    }
    fn source_phase_for(&self, _stage: StageId) -> SourceExecutionPhase {
        SourceExecutionPhase::Replaying
    }
    fn heartbeat_policy_for(&self, _stage: StageId) -> HeartbeatExecutionPolicy {
        HeartbeatExecutionPolicy::Suppressed
    }
}

/// `ResumeState` is the state of a resume run. The `Resume` strategy reads it, and the
/// [`ResumeControl`] handle writes it.
///
/// The per-stage frontier generation starts at 0 (recorded) and advances to
/// the announced value when the stage's catch-up watermark is delivered; a
/// stage is live once its frontier reaches `resume_generation`.
#[derive(Debug)]
pub struct ResumeState {
    resume_generation: ReaderGeneration,
    frontier_by_stage: Mutex<HashMap<StageId, ReaderGeneration>>,
    /// Told whenever a stage crosses into the resume generation, so the
    /// pipeline supervisor can record reconstruction completion (FLOWIP-134i B6).
    crossings: Mutex<Option<tokio::sync::mpsc::UnboundedSender<()>>>,
}

impl ResumeState {
    fn new(resume_generation: ReaderGeneration) -> Self {
        Self {
            resume_generation,
            frontier_by_stage: Mutex::new(HashMap::new()),
            crossings: Mutex::new(None),
        }
    }

    fn frontier(&self, stage: StageId) -> ReaderGeneration {
        self.frontier_by_stage
            .lock()
            .expect("resume frontier lock poisoned")
            .get(&stage)
            .copied()
            .unwrap_or_default()
    }

    fn stage_is_live(&self, stage: StageId) -> bool {
        self.frontier(stage) >= self.resume_generation
    }
}

/// Write handle for resume state. Supervisors record a stage's generation
/// boundary through this when the merge delivers its catch-up watermark, and
/// replaying sources register their admitted continuation.
#[derive(Debug, Clone)]
pub struct ResumeControl(Arc<ResumeState>);

impl ResumeControl {
    /// The generation this resume run enters (max recorded + 1).
    pub fn resume_generation(&self) -> ReaderGeneration {
        self.0.resume_generation
    }

    /// Advance a stage's frontier to `generation`. Monotonic: a stale write
    /// never regresses the frontier.
    pub fn record_generation_boundary(&self, stage: StageId, generation: ReaderGeneration) {
        let crossed = {
            let mut frontier = self
                .0
                .frontier_by_stage
                .lock()
                .expect("resume frontier lock poisoned");
            let entry = frontier.entry(stage).or_default();
            let crossed =
                *entry < self.0.resume_generation && generation >= self.0.resume_generation;
            if generation > *entry {
                *entry = generation;
            }
            crossed
        };
        if crossed {
            let mut observer = self
                .0
                .crossings
                .lock()
                .expect("resume crossings lock poisoned");
            // A closed receiver means the run's pipeline has finished.
            if observer
                .as_ref()
                .is_some_and(|sender| sender.send(()).is_err())
            {
                *observer = None;
            }
        }
    }

    /// Whether a stage crossed into the resume generation.
    pub fn stage_is_live(&self, stage: StageId) -> bool {
        self.0.stage_is_live(stage)
    }

    /// Tell `observer` whenever a stage crosses into the resume generation.
    pub fn observe_crossings(&self, observer: tokio::sync::mpsc::UnboundedSender<()>) {
        *self
            .0
            .crossings
            .lock()
            .expect("resume crossings lock poisoned") = Some(observer);
    }
}

/// Catch-up reconstruction that continues live from the recorded high-water
/// mark (FLOWIP-120n). Reconstruction scope is `ResumeHandler`, the lenient
/// mode: the common resume input is a `Cancelled` SIGINT archive whose tail
/// may be torn.
///
/// Until FLOWIP-120n's dispatch carries a per-event generation, both scope
/// queries answer from the per-stage frontier; the per-event comparison lands
/// with the generation field on [`ExecutionPosition`].
#[derive(Debug)]
struct Resume {
    state: Arc<ResumeState>,
}

impl ExecutionStrategy for Resume {
    fn binding_source(&self) -> BindingSource {
        BindingSource::Kept
    }
    fn scope_at(&self, at: ExecutionPosition) -> MiddlewareExecutionScope {
        if self.state.stage_is_live(at.stage_id) {
            return MiddlewareExecutionScope::LiveHandler;
        }
        match at.generation {
            Some(generation) if generation >= self.state.resume_generation => {
                MiddlewareExecutionScope::LiveHandler
            }
            Some(_) => MiddlewareExecutionScope::ResumeHandler,
            None => self.stage_scope(at.stage_id),
        }
    }
    fn stage_scope(&self, stage: StageId) -> MiddlewareExecutionScope {
        if self.state.stage_is_live(stage) {
            MiddlewareExecutionScope::LiveHandler
        } else {
            MiddlewareExecutionScope::ResumeHandler
        }
    }

    fn scope_for_generation(
        &self,
        _stage: StageId,
        generation: ReaderGeneration,
    ) -> MiddlewareExecutionScope {
        if generation >= self.state.resume_generation {
            MiddlewareExecutionScope::LiveHandler
        } else {
            MiddlewareExecutionScope::ResumeHandler
        }
    }
    fn missing_outcome(
        &self,
        _at: ExecutionPosition,
        _recording: StageRecording,
    ) -> UnrecordedEffect {
        UnrecordedEffect::Execute
    }
    fn in_doubt_authorizes_attempt(&self) -> bool {
        true
    }
    fn effect_port_registration_policy(&self) -> EffectPortRegistrationPolicy {
        EffectPortRegistrationPolicy::Required
    }
    fn source_phase_for(&self, stage: StageId) -> SourceExecutionPhase {
        if self.state.stage_is_live(stage) {
            SourceExecutionPhase::Live
        } else {
            SourceExecutionPhase::Replaying
        }
    }
    fn heartbeat_policy_for(&self, stage: StageId) -> HeartbeatExecutionPolicy {
        if self.state.stage_is_live(stage) {
            HeartbeatExecutionPolicy::Active
        } else {
            HeartbeatExecutionPolicy::DormantUntilLive
        }
    }
}

/// `SourceExecutionPhases` gives read-only access to the current execution phase of each
/// source stage.
#[derive(Clone, Debug)]
pub struct SourceExecutionPhases(Arc<dyn ExecutionStrategy>);

impl SourceExecutionPhases {
    /// `phase_for` returns the current execution phase of the source stage, `Replaying`
    /// or `Live`.
    pub fn phase_for(&self, stage: StageId) -> SourceExecutionPhase {
        self.0.source_phase_for(stage)
    }
}

/// The runtime-owned execution authority. Holds the chosen strategy and the
/// archive as an I/O resource, and forwards every replay-versus-live query to
/// the strategy. This is the callers' surface; the strategy itself never sees
/// an [`ExecutionPositionSource`].
#[derive(Clone)]
pub struct RuntimeExecution {
    strategy: Arc<dyn ExecutionStrategy>,
    archive: Option<Arc<dyn ReplayArchive>>,
    effect_cursors: Arc<crate::effects::EffectCursorCoordinator>,
    observations: Arc<ObservationRegistry>,
    /// Present only under `RuntimeMode::Resume` (FLOWIP-120n).
    resume: Option<ResumeControl>,
}

impl std::fmt::Debug for RuntimeExecution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeExecution")
            .field("strategy", &self.strategy)
            .field(
                "archive",
                &self.archive.as_ref().map(|a| a.archive_flow_id()),
            )
            .finish()
    }
}

impl RuntimeExecution {
    pub fn observations(&self) -> &Arc<ObservationRegistry> {
        &self.observations
    }

    /// `new` is the one point that selects a strategy. The verb selects the
    /// strategy. For a replay, the status and the override of the archive set
    /// where the recording ends.
    pub fn new(mode: RuntimeMode, archive: Option<Arc<dyn ReplayArchive>>) -> Self {
        let mut resume = None;
        let strategy: Arc<dyn ExecutionStrategy> = match mode {
            RuntimeMode::Live => Arc::new(Live),
            RuntimeMode::Replay => {
                let recording_end = archive
                    .as_deref()
                    .map_or(RecordingEnd::Sealed, RecordingEnd::of_archive);
                Arc::new(Replay { recording_end })
            }
            RuntimeMode::Resume => {
                let archive_ref = archive.as_deref().expect(
                    "A resume has an archive, because the config layer refuses a resume \
                         without one.",
                );
                let resume_generation =
                    ReaderGeneration(archive_ref.max_recorded_generation().0 + 1);
                let state = Arc::new(ResumeState::new(resume_generation));
                resume = Some(ResumeControl(Arc::clone(&state)));
                Arc::new(Resume { state })
            }
            RuntimeMode::Rebuild { stages } => Arc::new(Rebuild {
                named: stages.into_iter().collect(),
            }),
        };
        Self {
            strategy,
            archive,
            effect_cursors: Arc::new(crate::effects::EffectCursorCoordinator::default()),
            observations: Arc::new(ObservationRegistry::default()),
            resume,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn resume_for_test(resume_generation: ReaderGeneration) -> Self {
        let state = Arc::new(ResumeState::new(resume_generation));
        Self {
            strategy: Arc::new(Resume {
                state: Arc::clone(&state),
            }),
            archive: None,
            effect_cursors: Arc::new(crate::effects::EffectCursorCoordinator::default()),
            observations: Arc::new(ObservationRegistry::default()),
            resume: Some(ResumeControl(state)),
        }
    }

    pub(crate) fn reproduced_transition(&self) -> ReproducedTransition {
        self.strategy.reproduced_transition()
    }

    /// The resume write handle; `None` outside `RuntimeMode::Resume`.
    /// Host samples describe this execution, so a strict replay never creates
    /// them. Resume host sampling belongs to the newly activated run scope.
    pub fn host_observations_allowed(&self) -> bool {
        self.strategy.effect_port_registration_policy()
            != EffectPortRegistrationPolicy::OptionalStrictReplay
    }

    pub fn observation_recorder(
        &self,
        flow_id: FlowId,
        observer: WriterId,
    ) -> Arc<dyn ObservationRecorder> {
        let scope = crate::metrics::observations::scope(self, flow_id);
        self.observations.activate_scope(scope);
        Arc::new(
            self.observations
                .capture_owner(scope, observer, self.clone()),
        )
    }

    pub fn resume_control(&self) -> Option<&ResumeControl> {
        self.resume.as_ref()
    }

    /// Migration bridge from the legacy `EffectRuntimeMode`, for unit tests
    /// that still construct contexts from an explicit mode. Removed together
    /// with `EffectRuntimeMode` in the final 120r step.
    #[cfg(test)]
    pub(crate) fn from_effect_runtime_mode(
        mode: crate::effects::EffectRuntimeMode,
        archive: Option<Arc<dyn ReplayArchive>>,
    ) -> Self {
        use crate::effects::EffectRuntimeMode;
        let mut resume = None;
        let strategy: Arc<dyn ExecutionStrategy> = match mode {
            EffectRuntimeMode::Live => Arc::new(Live),
            EffectRuntimeMode::ReplayStrict => Arc::new(Replay {
                recording_end: RecordingEnd::Sealed,
            }),
            EffectRuntimeMode::ReplayIncomplete => Arc::new(Replay {
                recording_end: RecordingEnd::AnyMiss,
            }),
            // Catch-up with no registered effect mark: every miss is live.
            EffectRuntimeMode::Resume => {
                let state = Arc::new(ResumeState::new(ReaderGeneration(1)));
                resume = Some(ResumeControl(Arc::clone(&state)));
                Arc::new(Resume { state })
            }
        };
        Self {
            strategy,
            archive,
            effect_cursors: Arc::new(crate::effects::EffectCursorCoordinator::default()),
            observations: Arc::new(ObservationRegistry::default()),
            resume,
        }
    }

    /// The archive object, for I/O and audit only: source readers,
    /// effect-history load, metadata, replay-lifecycle facts. Never a
    /// live-versus-replay predicate; the strategy methods answer that.
    pub fn archive_for_io(&self) -> Option<&Arc<dyn ReplayArchive>> {
        self.archive.as_ref()
    }

    /// Resolve a loose position source to a scope, mode-independently, then
    /// dispatch to the strategy's positioned or position-less answer.
    pub fn handler_scope_for(&self, source: ExecutionPositionSource) -> MiddlewareExecutionScope {
        match source {
            ExecutionPositionSource::Data {
                stage_id,
                position,
                generation,
            } => self.strategy.scope_at(ExecutionPosition {
                stage_id,
                position,
                generation,
            }),
            ExecutionPositionSource::FlowControl { stage_id, cause } => match cause {
                Some(at) => self.strategy.scope_at(at),
                None => self.strategy.stage_scope(stage_id),
            },
            ExecutionPositionSource::StageLifecycle { stage_id } => {
                self.strategy.stage_scope(stage_id)
            }
        }
    }

    /// Scope for a dispatch that may carry a delivered position or only an
    /// in-band reader generation. Positioned work is judged at its full
    /// coordinate; a position-less signal with a generation is judged at that
    /// generation; only a wholly position-less occurrence falls back to the
    /// stage-level answer.
    pub fn dispatch_scope(
        &self,
        stage_id: StageId,
        position: Option<StageInputPosition>,
        generation: Option<ReaderGeneration>,
    ) -> MiddlewareExecutionScope {
        match (position, generation) {
            (Some(p), generation) => self.scope_at(ExecutionPosition {
                stage_id,
                position: p,
                generation,
            }),
            (None, Some(generation)) => self.strategy.scope_for_generation(stage_id, generation),
            (None, None) => self.stage_scope(stage_id),
        }
    }

    /// Whether positioned work at `at` is reconstructing recorded history.
    pub fn is_reconstructing(&self, at: ExecutionPosition) -> bool {
        self.strategy.scope_at(at).is_deterministic_replay()
    }

    /// Middleware execution scope for positioned work.
    pub fn scope_at(&self, at: ExecutionPosition) -> MiddlewareExecutionScope {
        self.strategy.scope_at(at)
    }

    /// Middleware execution scope for position-less work.
    pub fn stage_scope(&self, stage: StageId) -> MiddlewareExecutionScope {
        self.strategy.stage_scope(stage)
    }

    /// `missing_outcome` tells what a cursor without a recorded attempt means at
    /// this position. `recording` tells whether the recording of the stage
    /// continues past the cursor.
    pub fn missing_outcome(
        &self,
        at: ExecutionPosition,
        recording: StageRecording,
    ) -> UnrecordedEffect {
        self.strategy.missing_outcome(at, recording)
    }

    /// `recorded_success` tells what the effect runtime does at this position with
    /// a call whose recorded outcome is a success.
    pub fn recorded_success(&self, at: ExecutionPosition) -> RecordedSuccess {
        self.strategy.recorded_success(at)
    }

    /// `end_of_recording` tells what a stage does when a call of the stage reaches
    /// the end of its recording.
    pub fn end_of_recording(&self, stage: StageId) -> EndOfRecording {
        self.strategy.end_of_recording(stage)
    }

    /// `input_end_check` tells which recorded actions the input of a stage must
    /// reach before the input ends.
    pub fn input_end_check(&self, stage: StageId) -> InputEndCheck {
        self.strategy.input_end_check(stage)
    }

    /// `after_recorded_fan_in` tells what a recorded fan-in does after it follows
    /// each archived row.
    pub fn after_recorded_fan_in(&self) -> AfterRecord {
        self.strategy.after_recorded_fan_in()
    }

    /// `binding_source` tells where the stages take the configured values that
    /// enter the identity of their calls.
    pub fn binding_source(&self) -> BindingSource {
        self.strategy.binding_source()
    }

    /// Whether an in-doubt attempt authorizes a new at-least-once attempt.
    pub fn in_doubt_authorizes_attempt(&self) -> bool {
        self.strategy.in_doubt_authorizes_attempt()
    }

    pub fn effect_port_registration_policy(&self) -> EffectPortRegistrationPolicy {
        self.strategy.effect_port_registration_policy()
    }

    pub(crate) fn effect_cursor_coordinator(
        &self,
    ) -> &Arc<crate::effects::EffectCursorCoordinator> {
        &self.effect_cursors
    }

    /// Whether a source is reconstructing or polling live.
    pub fn source_phase_for(&self, stage: StageId) -> SourceExecutionPhase {
        self.strategy.source_phase_for(stage)
    }

    pub fn source_phases(&self) -> SourceExecutionPhases {
        SourceExecutionPhases(Arc::clone(&self.strategy))
    }

    /// Whether a stage's heartbeat task should run.
    pub fn heartbeat_policy_for(&self, stage: StageId) -> HeartbeatExecutionPolicy {
        self.strategy.heartbeat_policy_for(stage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use obzenflow_core::MiddlewareExecutionScope as Scope;

    const RECORDINGS: [StageRecording; 2] = [StageRecording::Continues, StageRecording::Ended];
    const PLAIN: ArchiveOverrides = ArchiveOverrides {
        allow_incomplete_archive: false,
    };
    const FLAGGED: ArchiveOverrides = ArchiveOverrides {
        allow_incomplete_archive: true,
    };

    fn at() -> ExecutionPosition {
        ExecutionPosition {
            stage_id: StageId::new(),
            position: StageInputPosition(0),
            generation: None,
        }
    }

    fn replay(status: ArchiveStatus, overrides: ArchiveOverrides) -> Replay {
        Replay {
            recording_end: RecordingEnd::of(status, overrides),
        }
    }

    #[test]
    fn live_strategy_answers() {
        let s = Live;
        assert_eq!(s.scope_at(at()), Scope::LiveHandler);
        assert_eq!(s.stage_scope(StageId::new()), Scope::LiveHandler);
        for recording in RECORDINGS {
            assert_eq!(
                s.missing_outcome(at(), recording),
                UnrecordedEffect::Execute
            );
        }
        assert!(s.in_doubt_authorizes_attempt());
        assert_eq!(
            s.source_phase_for(StageId::new()),
            SourceExecutionPhase::Live
        );
        assert_eq!(
            s.heartbeat_policy_for(StageId::new()),
            HeartbeatExecutionPolicy::Active
        );
        assert!(!s.scope_at(at()).is_deterministic_replay());
    }

    #[test]
    fn replay_sealed_strategy_answers() {
        for strict in [
            replay(ArchiveStatus::Completed, PLAIN),
            replay(ArchiveStatus::Completed, FLAGGED),
            replay(ArchiveStatus::Failed, PLAIN),
            replay(ArchiveStatus::NotStarted, PLAIN),
            replay(ArchiveStatus::Unknown, PLAIN),
        ] {
            for recording in RECORDINGS {
                assert_eq!(
                    strict.missing_outcome(at(), recording),
                    UnrecordedEffect::Corrupt
                );
            }
        }
        let s = replay(ArchiveStatus::Completed, PLAIN);
        assert_eq!(s.scope_at(at()), Scope::StrictReplayHandler);
        assert_eq!(s.stage_scope(StageId::new()), Scope::StrictReplayHandler);
        assert!(!s.in_doubt_authorizes_attempt());
        assert_eq!(
            s.effect_port_registration_policy(),
            EffectPortRegistrationPolicy::OptionalStrictReplay
        );
        assert_eq!(
            s.source_phase_for(StageId::new()),
            SourceExecutionPhase::Replaying
        );
        assert_eq!(
            s.heartbeat_policy_for(StageId::new()),
            HeartbeatExecutionPolicy::Suppressed
        );
        assert!(s.scope_at(at()).is_deterministic_replay());
    }

    #[test]
    fn replay_incomplete_strategy_never_executes() {
        for status in [
            ArchiveStatus::Failed,
            ArchiveStatus::NotStarted,
            ArchiveStatus::Unknown,
        ] {
            let s = replay(status, FLAGGED);
            assert_eq!(s.scope_at(at()), Scope::StrictReplayHandler);
            assert_eq!(s.stage_scope(StageId::new()), Scope::StrictReplayHandler);
            for recording in RECORDINGS {
                assert_eq!(
                    s.missing_outcome(at(), recording),
                    UnrecordedEffect::RecordingEnded
                );
            }
            assert!(!s.in_doubt_authorizes_attempt());
            assert_eq!(
                s.effect_port_registration_policy(),
                EffectPortRegistrationPolicy::OptionalStrictReplay
            );
        }
    }

    #[test]
    fn cancelled_miss_past_recording_ends_replay() {
        for overrides in [PLAIN, FLAGGED] {
            assert_eq!(
                replay(ArchiveStatus::Cancelled, overrides)
                    .missing_outcome(at(), StageRecording::Ended),
                UnrecordedEffect::RecordingEnded
            );
        }
    }

    #[test]
    fn cancelled_miss_inside_recording_returns_corrupt() {
        for overrides in [PLAIN, FLAGGED] {
            assert_eq!(
                replay(ArchiveStatus::Cancelled, overrides)
                    .missing_outcome(at(), StageRecording::Continues),
                UnrecordedEffect::Corrupt
            );
        }
    }

    #[test]
    fn resume_strategy_answers_track_the_frontier() {
        let state = Arc::new(ResumeState::new(ReaderGeneration(1)));
        let control = ResumeControl(Arc::clone(&state));
        let s = Resume {
            state: Arc::clone(&state),
        };
        let stage = StageId::new();
        let positioned = ExecutionPosition {
            stage_id: stage,
            position: StageInputPosition(3),
            generation: None,
        };

        // Catch-up: reconstruction scope, replaying source, dormant heartbeat,
        // lenient effect miss.
        assert_eq!(s.scope_at(positioned), Scope::ResumeHandler);
        assert_eq!(s.stage_scope(stage), Scope::ResumeHandler);
        assert!(s.scope_at(positioned).is_deterministic_replay());
        assert_eq!(
            s.missing_outcome(positioned, StageRecording::Ended),
            UnrecordedEffect::Execute
        );
        assert!(s.in_doubt_authorizes_attempt());
        assert_eq!(s.source_phase_for(stage), SourceExecutionPhase::Replaying);
        assert_eq!(
            s.heartbeat_policy_for(stage),
            HeartbeatExecutionPolicy::DormantUntilLive
        );

        // Crossing the boundary flips every per-stage answer to live.
        control.record_generation_boundary(stage, ReaderGeneration(1));
        assert_eq!(s.scope_at(positioned), Scope::LiveHandler);
        assert_eq!(s.stage_scope(stage), Scope::LiveHandler);
        assert_eq!(s.source_phase_for(stage), SourceExecutionPhase::Live);
        assert_eq!(
            s.heartbeat_policy_for(stage),
            HeartbeatExecutionPolicy::Active
        );

        // The frontier is monotonic: a stale boundary never regresses it.
        control.record_generation_boundary(stage, ReaderGeneration(0));
        assert_eq!(s.stage_scope(stage), Scope::LiveHandler);

        // Other stages stay reconstruction-scoped: the flip is per stage.
        let other = StageId::new();
        assert_eq!(s.stage_scope(other), Scope::ResumeHandler);
    }

    #[test]
    fn resume_scope_at_reads_the_event_generation() {
        let state = Arc::new(ResumeState::new(ReaderGeneration(1)));
        let control = ResumeControl(Arc::clone(&state));
        let s = Resume {
            state: Arc::clone(&state),
        };
        let stage = StageId::new();
        let at = |generation: Option<ReaderGeneration>| ExecutionPosition {
            stage_id: stage,
            position: StageInputPosition(3),
            generation,
        };

        // Stage frontier still 0: a recorded-generation event reconstructs, a
        // live-generation event runs live, and a generation-less dispatch
        // falls back to the frontier.
        assert_eq!(
            s.scope_at(at(Some(ReaderGeneration(0)))),
            Scope::ResumeHandler
        );
        assert_eq!(
            s.scope_at(at(Some(ReaderGeneration(1)))),
            Scope::LiveHandler
        );
        assert_eq!(s.scope_at(at(None)), Scope::ResumeHandler);
        assert_eq!(
            s.scope_for_generation(stage, ReaderGeneration(0)),
            Scope::ResumeHandler
        );
        assert_eq!(
            s.scope_for_generation(stage, ReaderGeneration(1)),
            Scope::LiveHandler
        );

        control.record_generation_boundary(stage, ReaderGeneration(1));
        assert_eq!(s.scope_at(at(None)), Scope::LiveHandler);
        assert_eq!(
            s.scope_at(at(Some(ReaderGeneration(0)))),
            Scope::LiveHandler
        );
        assert_eq!(
            s.scope_for_generation(stage, ReaderGeneration(0)),
            Scope::ResumeHandler
        );
    }

    #[test]
    fn resume_leaves_an_effect_miss_to_the_archived_actions() {
        let state = Arc::new(ResumeState::new(ReaderGeneration(1)));
        let s = Resume {
            state: Arc::clone(&state),
        };
        let at = ExecutionPosition {
            stage_id: StageId::new(),
            position: StageInputPosition(1),
            generation: None,
        };
        for recording in RECORDINGS {
            assert_eq!(s.missing_outcome(at, recording), UnrecordedEffect::Execute);
        }
    }

    #[test]
    fn live_runtime_execution_is_never_reconstructing() {
        let exec = RuntimeExecution::new(RuntimeMode::Live, None);
        assert!(exec.archive_for_io().is_none());
        assert!(!exec.is_reconstructing(at()));
        assert_eq!(
            exec.heartbeat_policy_for(StageId::new()),
            HeartbeatExecutionPolicy::Active
        );
    }

    #[test]
    fn handler_scope_for_resolves_every_source() {
        let exec = RuntimeExecution::new(RuntimeMode::Live, None);
        let sid = StageId::new();
        let p = StageInputPosition(7);
        // Live answers LiveHandler for every source shape; the point of this
        // test is that resolution dispatches without panicking and a causeless
        // flow-control / lifecycle row falls back to the stage-level answer.
        assert_eq!(
            exec.handler_scope_for(ExecutionPositionSource::Data {
                stage_id: sid,
                position: p,
                generation: None
            }),
            Scope::LiveHandler
        );
        assert_eq!(
            exec.handler_scope_for(ExecutionPositionSource::FlowControl {
                stage_id: sid,
                cause: Some(ExecutionPosition {
                    stage_id: sid,
                    position: p,
                    generation: None
                })
            }),
            Scope::LiveHandler
        );
        assert_eq!(
            exec.handler_scope_for(ExecutionPositionSource::FlowControl {
                stage_id: sid,
                cause: None
            }),
            Scope::LiveHandler
        );
        assert_eq!(
            exec.handler_scope_for(ExecutionPositionSource::StageLifecycle { stage_id: sid }),
            Scope::LiveHandler
        );
    }

    #[test]
    fn rebuild_end_of_recording_returns_hold() {
        let (named, other) = (StageId::new(), StageId::new());
        let execution = RuntimeExecution::new(
            RuntimeMode::Rebuild {
                stages: vec![named],
            },
            None,
        );
        for stage in [named, other] {
            assert_eq!(execution.end_of_recording(stage), EndOfRecording::Hold);
        }
    }

    #[test]
    fn rebuild_recorded_fan_in_returns_canonical() {
        for execution in [
            RuntimeExecution::new(RuntimeMode::Replay, None),
            RuntimeExecution::new(
                RuntimeMode::Rebuild {
                    stages: vec![StageId::new()],
                },
                None,
            ),
        ] {
            assert_eq!(execution.after_recorded_fan_in(), AfterRecord::Canonical);
        }
    }

    #[test]
    fn resume_recorded_fan_in_returns_record() {
        for execution in [
            RuntimeExecution::new(RuntimeMode::Live, None),
            RuntimeExecution::resume_for_test(ReaderGeneration(1)),
        ] {
            assert_eq!(execution.after_recorded_fan_in(), AfterRecord::Record);
        }
    }

    #[test]
    fn replay_reproduced_transition_returns_keep() {
        for execution in [
            RuntimeExecution::new(RuntimeMode::Replay, None),
            RuntimeExecution::new(
                RuntimeMode::Rebuild {
                    stages: vec![StageId::new()],
                },
                None,
            ),
        ] {
            assert_eq!(
                execution.reproduced_transition(),
                ReproducedTransition::Keep
            );
        }
    }

    #[test]
    fn resume_reproduced_transition_returns_skip() {
        for execution in [
            RuntimeExecution::new(RuntimeMode::Live, None),
            RuntimeExecution::resume_for_test(ReaderGeneration(1)),
        ] {
            assert_eq!(
                execution.reproduced_transition(),
                ReproducedTransition::Skip
            );
        }
    }

    #[test]
    fn rebuild_binding_source_returns_recorded() {
        for execution in [
            RuntimeExecution::new(RuntimeMode::Replay, None),
            RuntimeExecution::new(
                RuntimeMode::Rebuild {
                    stages: vec![StageId::new()],
                },
                None,
            ),
        ] {
            assert_eq!(execution.binding_source(), BindingSource::Recorded);
        }
    }

    #[test]
    fn resume_binding_source_returns_kept() {
        assert_eq!(
            RuntimeExecution::resume_for_test(ReaderGeneration(1)).binding_source(),
            BindingSource::Kept
        );
    }

    #[test]
    fn live_binding_source_returns_configured() {
        assert_eq!(
            RuntimeExecution::new(RuntimeMode::Live, None).binding_source(),
            BindingSource::Configured
        );
    }

    #[test]
    fn mode_selection_without_archive_fails() {
        assert_eq!(
            RuntimeMode::selected(Some(ReplayVerb::Rebuild), None, Vec::new),
            Err(ReplayVerb::Rebuild)
        );
    }

    #[test]
    fn replay_end_of_recording_returns_stop() {
        let stage = StageId::new();
        for execution in [
            RuntimeExecution::new(RuntimeMode::Live, None),
            RuntimeExecution::new(RuntimeMode::Replay, None),
            RuntimeExecution::resume_for_test(ReaderGeneration(1)),
        ] {
            assert_eq!(execution.end_of_recording(stage), EndOfRecording::Stop);
        }
    }

    #[test]
    fn settled_check_requires_named_stage() {
        let (named, other) = (StageId::new(), StageId::new());
        let rebuild = RuntimeExecution::new(
            RuntimeMode::Rebuild {
                stages: vec![named],
            },
            None,
        );
        assert_eq!(rebuild.input_end_check(named), InputEndCheck::Settled);
        assert_eq!(rebuild.input_end_check(other), InputEndCheck::Unchecked);
        for execution in [
            RuntimeExecution::new(RuntimeMode::Live, None),
            RuntimeExecution::new(RuntimeMode::Replay, None),
            RuntimeExecution::resume_for_test(ReaderGeneration(1)),
        ] {
            assert_eq!(execution.input_end_check(named), InputEndCheck::Unchecked);
        }
    }
}
