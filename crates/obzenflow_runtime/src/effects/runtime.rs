// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

mod event_journal;
mod sink_group;
use super::boundary::{PhysicalCallLifecycle, PhysicalCallOutcome};
use super::history::{validate_affine_terminal_group, validate_invariant_settlement_evidence};
use super::*;
use crate::execution::{ExecutionPosition, RecordedSuccess, StageRecording, UnrecordedEffect};
use crate::stages::common::supervision::catch_up::{CatchUpDisposition, CatchUpEvent};
use obzenflow_core::event::payloads::effect_payload::{
    CallKind, CAPTURE_EFFECT_TYPE, SETTLEMENT_EFFECT_TYPE,
};
use obzenflow_core::metrics::ControlSurface;
use obzenflow_core::MiddlewareExecutionScope;
pub(super) use sink_group::SinkGroup;

/// Slot a guarded execution future fills with the real typed outcome, so
/// `perform` records from its own state rather than boundary-returned events.
type ExecutedOutcomeSlot<O> = Arc<Mutex<Option<(O, PreparedEffectSuccess)>>>;

/// Slot the guarded transactional future fills for settlement: the port's
/// result and the outcome committed through the handle, if any.
type TransactionalSettleSlot<O> =
    Arc<Mutex<Option<(Result<(), EffectError>, Option<PreparedEffectOutcome<O>>)>>>;

fn transactional_call_outcome<O>(
    port_result: &Result<(), EffectError>,
    settled: Option<&PreparedEffectOutcome<O>>,
) -> PhysicalCallOutcome {
    match settled {
        Some(PreparedEffectOutcome::Success { .. }) => PhysicalCallOutcome::Succeeded,
        Some(PreparedEffectOutcome::Failure { .. }) => PhysicalCallOutcome::Failed,
        None if port_result.is_err() => PhysicalCallOutcome::Failed,
        None => PhysicalCallOutcome::Succeeded,
    }
}

fn is_repeated_query_failure(error: &EffectError) -> bool {
    matches!(
        error.failure_detail(),
        Some(EffectFailureDetail::SourceRead(failure))
            if failure.continuation
                == obzenflow_core::event::payloads::execution_payload::SourcePollContinuation::Recoverable
    )
}

fn is_query_failure(error: &EffectError) -> bool {
    matches!(
        error.failure_detail(),
        Some(EffectFailureDetail::SourceRead(_))
    )
}

fn last_query_attempt(history: &EffectCursorHistory) -> Result<Option<EffectRecord>, EffectError> {
    let Some(rows) = history.progress_batches.values().next_back() else {
        return Ok(None);
    };
    for event in rows {
        if let Some(record) = effect_record_from_event(event)? {
            if record.is_query() {
                return Ok(Some(record));
            }
        }
    }
    Ok(None)
}

fn is_affine(guarantee: EffectGuarantee) -> bool {
    matches!(
        guarantee,
        EffectGuarantee::AtLeastOnce | EffectGuarantee::AtMostOnce
    )
}

fn success_observation_events(
    success: &PreparedEffectSuccess,
    writer_id: WriterId,
    parent: &ChainEvent,
    lineage: obzenflow_core::config::LineagePolicy,
) -> Vec<ChainEvent> {
    match success {
        PreparedEffectSuccess::DomainFacts(facts) => facts
            .iter()
            .map(|fact| fact.clone().into_derived_event(writer_id, parent, lineage))
            .collect(),
        PreparedEffectSuccess::RecordedReply(_) => Vec::new(),
    }
}

struct RecoveryAbandonment {
    cursor: EffectCursor,
    descriptor_hash: EffectDescriptorHash,
    descriptor: EffectDescriptor,
    highest_started_attempt: EffectAttemptOrdinal,
    causal_input_id: EventId,
    reason: EffectAbortReason,
    control_events: Vec<ChainEvent>,
}

struct AffineStart {
    cursor: EffectCursor,
    descriptor_hash: EffectDescriptorHash,
    descriptor: EffectDescriptor,
    causal_input_id: EventId,
    writer_id: WriterId,
    lineage: obzenflow_core::config::LineagePolicy,
    data_journal: Arc<dyn Journal<ChainEvent>>,
    flow_context: Option<FlowContext>,
    instrumentation: Option<Arc<StageInstrumentation>>,
    heartbeat_state: Option<Arc<HeartbeatState>>,
    backpressure_writer: BackpressureWriter,
    parent: crate::messaging::DeliveredRecord<obzenflow_core::event::ChainPayload>,
    causal: obzenflow_core::event::CausalFrontier,
}

impl AffineStart {
    fn new(
        core: &EffectsCore,
        effect: &PreparedLiveEffect,
        prior: &[EffectAttemptStarted],
    ) -> Self {
        Self {
            cursor: effect.cursor.clone(),
            descriptor_hash: effect.descriptor_hash.clone(),
            descriptor: effect.descriptor.clone(),
            causal_input_id: prior
                .first()
                .map_or(core.ctx.parent.view().id, |s| s.causal_input_id),
            writer_id: core.ctx.stage.writer_id,
            lineage: core.ctx.stage.lineage,
            data_journal: core.ctx.stage.data_journal.clone(),
            flow_context: core.ctx.stage.flow_context.clone(),
            instrumentation: core.ctx.stage.instrumentation.clone(),
            heartbeat_state: core.ctx.stage.heartbeat_state.clone(),
            backpressure_writer: core.ctx.backpressure_writer.clone(),
            parent: core.ctx.parent.clone(),
            causal: core.causal.clone(),
        }
    }

    fn event(&self, attempt: u32) -> Result<ChainEvent, EffectError> {
        let started = EffectAttemptStarted {
            cursor: self.cursor.clone(),
            descriptor_hash: self.descriptor_hash.clone(),
            effect_type: self.descriptor.effect_type.clone(),
            attempt: EffectAttemptOrdinal::new(attempt),
            outcome_group_id: effect_outcome_group_id(&self.cursor),
            causal_input_id: self.causal_input_id,
        };
        let mut event = build_effect_attempt_started_event(
            self.writer_id,
            &self.parent,
            started,
            self.descriptor.clone(),
            self.lineage,
        )?;
        event.replay_context = None;
        Ok(event)
    }

    async fn commit(&self, attempt: u32) -> Result<(), EffectError> {
        let event = self.event(attempt)?;
        let committer = OutputCommitter {
            data_journal: &self.data_journal,
            flow_context: self.flow_context.as_ref(),
            instrumentation: self.instrumentation.as_ref(),
            heartbeat_state: self.heartbeat_state.as_ref(),
            output_contract: None,
            backpressure_writer: Some(&self.backpressure_writer),
            observer_scope: MiddlewareExecutionScope::LiveEffectBoundary,
            recovery_unit: None,
        };
        crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            committer.commit_prebuilt_with_intent(
                event,
                Some(&self.parent),
                CommitOptions::default(),
                StageAppendIntent::NonDataStageFact,
            ),
        )
        .await
        .map_err(|error| EffectError::Journal(error.to_string()))?;
        Ok(())
    }
}

struct PreparedLiveEffect {
    identity: EffectIdentity,
    cursor: EffectCursor,
    descriptor_hash: EffectDescriptorHash,
    descriptor: EffectDescriptor,
    binding_context: EffectContext,
    committed_waits: u32,
    expected_reply: Option<ExpectedReply>,
}

#[derive(Debug, Clone, PartialEq)]
struct ExpectedReply(Vec<(Option<obzenflow_core::EventType>, Value)>);

impl ExpectedReply {
    fn recorded(records: &[&EffectRecord]) -> Self {
        Self(
            records
                .iter()
                .filter_map(|record| match &record.outcome {
                    EffectOutcomePayload::Succeeded { output } => Some((None, output.clone())),
                    EffectOutcomePayload::SucceededFact {
                        event_type, output, ..
                    } => Some((Some(event_type.clone()), output.clone())),
                    EffectOutcomePayload::Failed { .. } => None,
                })
                .collect(),
        )
    }

    fn matches(&self, success: &PreparedEffectSuccess) -> bool {
        match success {
            PreparedEffectSuccess::RecordedReply(output) => {
                matches!(self.0.as_slice(), [(None, recorded)] if recorded == output)
            }
            PreparedEffectSuccess::DomainFacts(facts) => {
                facts.len() == self.0.len()
                    && facts
                        .iter()
                        .zip(&self.0)
                        .all(|(fact, (event_type, output))| {
                            event_type.as_ref() == Some(&fact.event_type)
                                && fact
                                    .payload
                                    .contract_body()
                                    .is_ok_and(|body| &body == output)
                        })
            }
        }
    }
}

struct LiveCall {
    effect: PreparedLiveEffect,
    prior_attempts: Vec<EffectAttemptStarted>,
    guard: super::history::EffectCursorGuard,
}

enum SelectedCall<T> {
    Reproduced(T),
    Live(Box<LiveCall>),
}

fn split_invariant_control_events(
    cursor: &EffectCursor,
    attempt: EffectAttemptOrdinal,
    control_events: Vec<ChainEvent>,
) -> Result<(Vec<ChainEvent>, Vec<ChainEvent>), EffectError> {
    let (settlement_index, _) =
        validate_invariant_settlement_evidence(cursor, attempt, &control_events)?;

    let mut preterminal = control_events;
    let terminal = preterminal.split_off(settlement_index);
    Ok((preterminal, terminal))
}

fn restore_archived_effect_identity(
    rebuilt: &mut ChainEvent,
    archived: &ChainEvent,
) -> Result<(), EffectError> {
    if let (Some(rebuilt_provenance), Some(archived_provenance)) = (
        rebuilt.effect_provenance.as_mut(),
        archived.effect_provenance.as_ref(),
    ) {
        rebuilt_provenance
            .idempotency_key
            .clone_from(&archived_provenance.idempotency_key);
    }
    if rebuilt.id != archived.id
        || rebuilt.payload != archived.payload
        || rebuilt.effect_provenance != archived.effect_provenance
    {
        return Err(EffectError::EffectProvenanceMismatch(format!(
            "rematerialised effect event {} disagrees with its archived durable identity",
            archived.id
        )));
    }
    rebuilt.processing.event_time = archived.processing.event_time;
    rebuilt.correlation.clone_from(&archived.correlation);
    rebuilt
        .envelope
        .observability
        .clone_from(&archived.envelope.observability);
    Ok(())
}

fn restore_archived_terminal_identity(
    rebuilt: &mut ChainEvent,
    history: &EffectCursorHistory,
) -> Result<(), EffectError> {
    let archived = history
        .terminal_group_events
        .iter()
        .find(|event| event.id == rebuilt.id)
        .ok_or_else(|| {
            EffectError::EffectProvenanceMismatch(format!(
                "rematerialised terminal event {} is absent from its archived atomic group",
                rebuilt.id
            ))
        })?;
    restore_archived_effect_identity(rebuilt, archived)
}

#[derive(Debug, Clone)]
enum ReconstructionRefusal {
    DescriptorMismatch {
        cursor: EffectCursor,
        expected: EffectDescriptorHash,
        recorded: EffectDescriptorHash,
        drift: Option<Box<super::DescriptorDrift>>,
    },
    Unrecorded {
        cursor: EffectCursor,
    },
    Departed(super::ActionDeparture),
    HistoryShape(EffectError),
    UndecodableOutcome(EffectError),
}

#[derive(Debug, Clone, Copy)]
enum RecordedValue {
    Capture(&'static str),
    Settlement,
}

impl RecordedValue {
    fn name(self) -> &'static str {
        match self {
            Self::Capture(_) => "capture",
            Self::Settlement => "settlement",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActionPlan {
    Unchecked,
    Reproduce,
    Live,
}

#[derive(Clone, Copy)]
enum RowLineage<'a> {
    Live,
    Reproduced(Option<&'a EffectCursorHistory>),
}

pub(crate) struct PreparedFact {
    pub(crate) event: ChainEvent,
    pub(crate) routed_facts: usize,
    pub(crate) scope: MiddlewareExecutionScope,
}

impl RowLineage<'_> {
    fn scope(self) -> MiddlewareExecutionScope {
        match self {
            Self::Live => MiddlewareExecutionScope::LiveEffectBoundary,
            Self::Reproduced(_) => MiddlewareExecutionScope::StrictReplayHandler,
        }
    }
}

impl ReconstructionRefusal {
    fn error(&self) -> EffectError {
        match self {
            Self::DescriptorMismatch {
                cursor,
                expected,
                recorded,
                drift,
            } => EffectError::DescriptorMismatch {
                cursor: cursor.clone(),
                expected: expected.clone(),
                recorded: recorded.clone(),
                drift: drift.clone(),
            },
            Self::Unrecorded { cursor } => EffectError::MissingRecordedEffect {
                cursor: cursor.clone(),
            },
            Self::Departed(departure) => EffectError::RecordingDeparture {
                detail: departure.to_string(),
            },
            Self::HistoryShape(error) | Self::UndecodableOutcome(error) => error.clone(),
        }
    }

    fn reason(&self) -> obzenflow_core::event::StageFatalReason {
        use obzenflow_core::event::StageFatalReason;
        match self {
            Self::DescriptorMismatch { .. } => StageFatalReason::DescriptorMismatch,
            Self::Unrecorded { .. } => StageFatalReason::MissingRecordedEffect,
            Self::Departed(departure) => departure.reason(),
            Self::HistoryShape(_) | Self::UndecodableOutcome(_) => {
                StageFatalReason::ReplayDivergence
            }
        }
    }
}

fn descriptor_drift<E: Effect>(
    offered: &EffectDescriptor,
    recorded: Option<&EffectDescriptor>,
) -> Option<Box<super::DescriptorDrift>> {
    recorded.map(|recorded| {
        Box::new(super::DescriptorDrift::between(
            offered,
            recorded,
            <E::BindingMode as EffectBindingMode<E>>::DRIFT_BINDING,
        ))
    })
}

fn action_plan_mismatch(
    plan: ActionPlan,
    selection: &EffectHistorySelection,
    cursor: &EffectCursor,
) -> Option<ReconstructionRefusal> {
    let agrees = matches!(
        (plan, selection),
        (ActionPlan::Unchecked, _)
            | (
                ActionPlan::Reproduce,
                EffectHistorySelection::Hit(_) | EffectHistorySelection::InDoubt(_)
            )
            | (ActionPlan::Live, EffectHistorySelection::Miss)
    );
    (!agrees).then(|| {
        ReconstructionRefusal::HistoryShape(EffectError::EffectProvenanceMismatch(format!(
            "effect cursor {cursor:?} disagrees with the stage's archived actions"
        )))
    })
}

/// The first condition that closes authoring for an invocation. The stage
/// fails with it whatever the handler does with the returned error.
#[derive(Debug, Clone)]
enum AuthoringHalt {
    Binding(BindingAuthorityFault),
    /// A replay reached a cursor its recording holds no outcome for
    /// (FLOWIP-134i B13).
    RecordingEnded(EffectCursor),
    Held(EffectCursor),
    Reconstruction(ReconstructionRefusal),
    Crossing(crate::stages::common::handler_error::StageFatal),
}

impl AuthoringHalt {
    fn error(&self) -> EffectError {
        match self {
            Self::Binding(fault) => EffectError::BindingAuthority {
                fault: fault.clone(),
            },
            Self::RecordingEnded(cursor) | Self::Held(cursor) => EffectError::RecordingEnded {
                cursor: cursor.clone(),
            },
            Self::Reconstruction(refusal) => refusal.error(),
            Self::Crossing(fatal) if fatal.reason.departs_from_archive() => {
                EffectError::RecordingDeparture {
                    detail: fatal.detail.clone(),
                }
            }
            Self::Crossing(fatal)
                if fatal.reason
                    == obzenflow_core::event::StageFatalReason::DestinationUnwritable =>
            {
                EffectError::DestinationUnwritable {
                    message: fatal.detail.clone(),
                }
            }
            Self::Crossing(fatal)
                if fatal.code == obzenflow_core::event::StageFatalCode::Journal =>
            {
                EffectError::Journal(fatal.detail.clone())
            }
            Self::Crossing(fatal) => EffectError::Execution(fatal.detail.clone()),
        }
    }

    fn stage_fatal(&self) -> crate::stages::common::handler_error::StageFatal {
        match self {
            Self::Binding(fault) => fault.stage_fatal(),
            Self::RecordingEnded(_) | Self::Held(_) => {
                crate::stages::common::handler_error::StageFatal::new(
                    obzenflow_core::event::StageFatalCode::Replay,
                    obzenflow_core::event::StageFatalReason::RecordingEnded,
                    self.error().to_string(),
                )
            }
            Self::Reconstruction(ReconstructionRefusal::Departed(departure)) => {
                departure.stage_fatal()
            }
            Self::Reconstruction(refusal) => crate::stages::common::handler_error::StageFatal::new(
                obzenflow_core::event::StageFatalCode::Replay,
                refusal.reason(),
                self.error().to_string(),
            ),
            Self::Crossing(fatal) => fatal.clone(),
        }
    }
}

/// The erased effectful authoring core: every runtime declaration, output
/// contract, replay, and commit check lives here, unchanged by the typed
/// facade (FLOWIP-120z). `pub(crate)` deliberately: the unit tests exercise
/// these defence-in-depth checks through this seam, and no untyped public
/// escape exists.
pub(crate) struct EffectsCore {
    causal: obzenflow_core::event::CausalFrontier,
    first_group_input: Option<u64>,
    sink_outcomes: Option<Mutex<Vec<AtomicCommitEntry>>>,
    ctx: EffectInvocationContext,
    next_effect_ordinal: EffectOrdinal,
    next_output_ordinal: EffectOutputOrdinal,
    routed_output_fact_count: usize,
    committed_facts: Vec<ChainEvent>,
    drained_facts: usize,
    halt: Option<AuthoringHalt>,
    /// The idempotency key each live keyed call of this invocation sends,
    /// stamped onto the rows recorded at its cursor.
    call_keys: HashMap<EffectCursor, IdempotencyKey>,
    query_request: Option<Value>,
    committed_query_waits: u32,
    answer: Option<crate::messaging::DeliveredRecord<ChainPayload>>,
}

impl EffectsCore {
    fn recovery_unit(&self, effect_type: &EffectType) -> ControlSurface {
        let stage_type = self.ctx.stage.flow_context.as_ref().map_or(
            obzenflow_core::event::context::StageType::Transform,
            |flow| flow.stage_type,
        );
        ControlSurface::of_call(stage_type, effect_type)
    }

    pub(crate) fn new(ctx: EffectInvocationContext) -> Self {
        Self {
            causal: crate::supervised_base::publication::capture(),
            first_group_input: None,
            sink_outcomes: None,
            ctx,
            next_effect_ordinal: EffectOrdinal::new(0),
            next_output_ordinal: EffectOutputOrdinal::new(0),
            routed_output_fact_count: 0,
            committed_facts: Vec::new(),
            drained_facts: 0,
            halt: None,
            call_keys: HashMap::new(),
            query_request: None,
            committed_query_waits: 0,
            answer: None,
        }
    }

    pub(crate) fn adopt_answer_as_parent(&mut self) {
        if let Some(answer) = self.answer.take() {
            self.ctx.parent = answer;
        }
    }

    pub(crate) async fn query<R: crate::queries::QueryRequest>(
        &mut self,
        request: R,
        deadline: Option<Duration>,
    ) -> Result<R::Answer, EffectError> {
        let projection = self.project_named_effect::<crate::queries::QueryCall<R>>()?;
        Box::pin(self.perform(crate::queries::QueryCall::new(
            request, deadline, projection,
        )))
        .await
    }

    fn record_attempt(&self) -> Option<EffectAttemptOrdinal> {
        self.query_request
            .as_ref()
            .map(|_| EffectAttemptOrdinal::new(self.committed_query_waits.saturating_add(1)))
    }

    fn call_kind(&self) -> CallKind {
        match self.query_request {
            Some(_) => CallKind::Query,
            None => CallKind::Command,
        }
    }

    fn stamp_idempotency_key(&self, event: &mut ChainEvent) {
        if let Some(provenance) = event.effect_provenance.as_mut() {
            if let Some(key) = self.call_keys.get(&provenance.cursor) {
                provenance.idempotency_key = Some(key.clone());
            }
        }
    }

    fn incorporate_history(
        &mut self,
        frontier: &obzenflow_core::event::CausalFrontier,
    ) -> Result<(), EffectError> {
        self.causal
            .merge(frontier)
            .map_err(|error| EffectError::ReplayArchive(error.to_string()))?;
        crate::supervised_base::publication::incorporate(frontier)
            .map_err(|error| EffectError::ReplayArchive(error.to_string()))
    }

    fn gate_authoring(&self) -> Result<(), EffectError> {
        match &self.halt {
            Some(halt) => Err(halt.error()),
            None => Ok(()),
        }
    }

    pub(crate) fn ensure_authoring_open(&self) -> Result<(), EffectError> {
        self.gate_authoring()
    }

    fn latch(&mut self, halt: AuthoringHalt) -> EffectError {
        self.halt.get_or_insert(halt).error()
    }

    fn end_of_recording(&self) -> crate::execution::EndOfRecording {
        self.ctx
            .stage
            .runtime_execution
            .end_of_recording(self.ctx.stage.stage_id)
    }

    fn latch_recording_end(&mut self, cursor: EffectCursor) -> EffectError {
        let halt = match self.end_of_recording() {
            crate::execution::EndOfRecording::Stop => AuthoringHalt::RecordingEnded(cursor),
            crate::execution::EndOfRecording::Hold => AuthoringHalt::Held(cursor),
        };
        self.latch(halt)
    }

    fn latch_binding_fault(&mut self, fault: BindingAuthorityFault) -> EffectError {
        self.latch(AuthoringHalt::Binding(fault))
    }

    fn refuse(&mut self, refusal: ReconstructionRefusal) -> EffectError {
        self.latch(AuthoringHalt::Reconstruction(refusal))
    }

    fn refuse_descriptor(
        &mut self,
        cursor: &EffectCursor,
        expected: &EffectDescriptorHash,
        recorded: &EffectDescriptorHash,
        drift: Option<Box<super::DescriptorDrift>>,
    ) -> EffectError {
        self.refuse(ReconstructionRefusal::DescriptorMismatch {
            cursor: cursor.clone(),
            expected: expected.clone(),
            recorded: recorded.clone(),
            drift,
        })
    }

    fn recorded_outcome<T>(&mut self, decoded: Result<T, EffectError>) -> Result<T, EffectError> {
        match decoded {
            Err(error) if !matches!(error, EffectError::RecordedFailure { .. }) => {
                Err(self.refuse(ReconstructionRefusal::UndecodableOutcome(error)))
            }
            other => other,
        }
    }

    fn history_shape<T>(&mut self, checked: Result<T, EffectError>) -> Result<T, EffectError> {
        checked.map_err(|error| self.refuse(ReconstructionRefusal::HistoryShape(error)))
    }

    fn missing_outcome(&self, cursor: &EffectCursor) -> UnrecordedEffect {
        let recording = match self.ctx.stage.effect_history.as_ref() {
            Some(history) if history.actions().recorded_after(cursor) => StageRecording::Continues,
            _ => StageRecording::Ended,
        };
        self.ctx.stage.runtime_execution.missing_outcome(
            ExecutionPosition {
                stage_id: self.ctx.stage.stage_id,
                position: self.ctx.input_seq,
                generation: None,
            },
            recording,
        )
    }

    fn starts_journeys(&self) -> bool {
        self.ctx.stage.flow_context.as_ref().is_some_and(|flow| {
            matches!(
                flow.stage_type,
                obzenflow_core::event::context::StageType::FiniteSource
                    | obzenflow_core::event::context::StageType::InfiniteSource
            )
        })
    }

    fn rejects_in_replay(&self) -> bool {
        self.ctx
            .stage
            .flow_context
            .as_ref()
            .is_some_and(|flow| flow.stage_type == obzenflow_core::event::context::StageType::Sink)
            && self.ctx.stage.runtime_execution.resume_control().is_none()
            && !self.executes_recorded_success()
            && self.is_replaying()
    }

    fn executes_recorded_success(&self) -> bool {
        self.ctx
            .stage
            .runtime_execution
            .recorded_success(ExecutionPosition {
                stage_id: self.ctx.stage.stage_id,
                position: self.ctx.input_seq,
                generation: None,
            })
            == RecordedSuccess::Execute
    }

    fn check_rebuilt_reply(
        &mut self,
        cursor: &EffectCursor,
        expected: &ExpectedReply,
        reply: Result<&PreparedEffectSuccess, &EffectError>,
    ) {
        use crate::stages::common::handler_error::StageFatal;
        use obzenflow_core::event::{StageFatalCode, StageFatalReason};
        let fatal = match reply {
            Ok(success) if expected.matches(success) => return,
            Ok(_) => StageFatal::new(
                StageFatalCode::Replay,
                StageFatalReason::DestinationChanged,
                format!(
                    "The reply of the destination for effect {}#{}/{} is different from the \
                     recorded reply.",
                    cursor.stage_key.as_str(),
                    cursor.input_seq,
                    cursor.effect_ordinal
                ),
            ),
            Err(error) => StageFatal::new(
                StageFatalCode::Resource,
                StageFatalReason::DestinationUnwritable,
                error.semantic_reason(),
            ),
        };
        self.halt.get_or_insert(AuthoringHalt::Crossing(fatal));
    }

    async fn record_replay_rejection<T>(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        code: &'static str,
    ) -> Result<T, EffectError> {
        let message = match code {
            "request_differs" => "this build's request differs from the recorded call",
            _ => "the recording holds no settled call at this position",
        };
        self.record_boundary_abort_with_control_events(
            cursor,
            descriptor_hash,
            descriptor,
            EffectAbortReason {
                cause: EffectFailureCause {
                    source: EffectFailureSource::new("replay"),
                    code: EffectFailureCode::new(code),
                },
                message: message.to_string(),
                retry: RetryDisposition::NotRetryable,
            },
            Vec::new(),
        )
        .await
    }

    /// The refusal for a cursor without any recorded attempt, or `None` when
    /// this position performs it live (FLOWIP-134i B13).
    fn unrecorded_effect_error(&mut self, cursor: EffectCursor) -> Option<EffectError> {
        match self.missing_outcome(&cursor) {
            UnrecordedEffect::Execute => None,
            UnrecordedEffect::Corrupt => {
                Some(self.refuse(ReconstructionRefusal::Unrecorded { cursor }))
            }
            UnrecordedEffect::RecordingEnded => Some(self.latch_recording_end(cursor)),
        }
    }

    pub(crate) fn project_named_effect<E: NamedEffect>(
        &mut self,
    ) -> Result<EffectBindingUse<E>, EffectError> {
        self.project_bound_effect::<E>()
    }

    pub(crate) fn effect_for_next_cursor<E, R>(
        &mut self,
        mut build: impl FnMut(usize, EffectBindingUse<E>) -> Result<E, R>,
    ) -> Result<Result<(usize, E), R>, EffectError>
    where
        E: BoundEffect,
    {
        let current = self.project_bound_effect::<E>()?;
        let declaration = self.ctx.effect_declaration(E::EFFECT_TYPE)?;
        let recorded = match self.ctx.stage.effect_history.as_ref() {
            Some(history) if declaration.has_recorded_bindings() => history
                .recorded_descriptor_hash(&self.next_cursor())
                .cloned(),
            _ => None,
        };
        let Some(recorded) = recorded else {
            return Ok(build(0, current).map(|effect| (0, effect)));
        };
        for (position, binding) in declaration.bindings().enumerate() {
            let Some(candidate) = binding.typed_projection::<E>() else {
                continue;
            };
            let effect = match build(position, candidate) {
                Ok(effect) => effect,
                Err(error) => return Ok(Err(error)),
            };
            let descriptor = descriptor_for_effect(
                &effect,
                self.ctx.stage.stage_logic_version.clone(),
                E::EFFECT_TYPE,
                E::SCHEMA_VERSION,
                binding.identity(),
            )?;
            if descriptor_hash(&descriptor)? == recorded {
                return Ok(Ok((position, effect)));
            }
        }
        Ok(build(0, current).map(|effect| (0, effect)))
    }

    fn project_bound_effect<E: BoundEffect>(&mut self) -> Result<EffectBindingUse<E>, EffectError> {
        self.gate_authoring()?;
        let declaration = match self.ctx.effect_declaration(E::EFFECT_TYPE) {
            Ok(declaration) => declaration,
            Err(_) => {
                let fault = BindingAuthorityFault::binding_mismatch(
                    E::EFFECT_TYPE,
                    &self.ctx.stage.stage_key,
                    BindingMismatchKind::Mode,
                );
                return Err(self.latch_binding_fault(fault));
            }
        };
        match declaration.binding().typed_projection::<E>() {
            Some(projection) => Ok(projection),
            None => {
                let fault = BindingAuthorityFault::binding_mismatch(
                    E::EFFECT_TYPE,
                    &self.ctx.stage.stage_key,
                    BindingMismatchKind::Mode,
                );
                Err(self.latch_binding_fault(fault))
            }
        }
    }

    pub(crate) fn authoring_halt_fatal(
        &self,
    ) -> Option<crate::stages::common::handler_error::StageFatal> {
        self.halt.as_ref().map(AuthoringHalt::stage_fatal)
    }

    pub(crate) fn authoring_halt_error(
        &self,
    ) -> Option<crate::stages::common::handler_error::HandlerError> {
        use crate::stages::common::handler_error::HandlerError;
        let halt = self.halt.as_ref()?;
        let fatal = halt.stage_fatal();
        Some(match halt {
            AuthoringHalt::Held(_) => HandlerError::Held(fatal),
            _ => HandlerError::Fatal(fatal),
        })
    }

    fn halted(&self) -> bool {
        self.halt.is_some()
    }

    #[cfg(test)]
    pub(crate) fn next_effect_ordinal_for_test(&self) -> EffectOrdinal {
        self.next_effect_ordinal
    }

    /// Evidence of every user fact committed by this invocation, in commit
    /// order: direct emissions, effect-outcome facts, and transactional
    /// commits. Captures never appear (no `Data` fact). Read by
    /// `StageCompletion` construction (FLOWIP-120z).
    pub(crate) fn committed_fact_evidence(&self) -> (usize, Vec<obzenflow_core::EventDescriptor>) {
        let types = self
            .committed_facts
            .iter()
            .map(ChainEvent::descriptor)
            .collect();
        (self.committed_facts.len(), types)
    }

    /// The stage key for completion diagnostics (FLOWIP-120z).
    pub(crate) fn stage_key(&self) -> &str {
        &self.ctx.stage.stage_key
    }

    pub(crate) fn is_replaying(&self) -> bool {
        let reconstructing =
            self.ctx
                .stage
                .runtime_execution
                .is_reconstructing(ExecutionPosition {
                    stage_id: self.ctx.stage.stage_id,
                    position: self.ctx.input_seq,
                    generation: None,
                });
        if !reconstructing {
            return false;
        }
        match (
            self.ctx.stage.runtime_execution.resume_control(),
            self.ctx.stage.effect_history.as_ref(),
        ) {
            (Some(_), Some(history)) => history.actions().reproducing(&self.next_cursor()),
            (Some(_), None) => false,
            (None, _) => true,
        }
    }

    fn namespace(&self) -> String {
        self.ctx
            .stage
            .effect_history
            .as_ref()
            .map(|history| history.recorded_flow_id().to_string())
            .unwrap_or_else(|| self.ctx.stage.flow_id.to_string())
    }

    fn next_cursor(&self) -> EffectCursor {
        EffectCursor::new(
            self.namespace(),
            self.ctx.stage.stage_key.clone(),
            self.ctx.input_seq.0,
            self.next_effect_ordinal,
        )
    }

    fn take_action(&mut self, offered: super::RecordedAction) -> Result<ActionPlan, EffectError> {
        let actions = match (
            self.ctx.stage.runtime_execution.resume_control(),
            self.ctx.stage.effect_history.as_ref(),
        ) {
            (None, Some(history)) if self.executes_recorded_success() => history.actions().clone(),
            (None, _) => return Ok(ActionPlan::Unchecked),
            (Some(control), Some(history)) if !control.stage_is_live(self.ctx.stage.stage_id) => {
                history.actions().clone()
            }
            (Some(_), _) => return Ok(ActionPlan::Live),
        };
        let stage = obzenflow_core::StageKey::from(self.ctx.stage.stage_key.clone());
        let departure = match actions.take(&offered.key()) {
            super::ActionCheck::Reproduce => return Ok(ActionPlan::Reproduce),
            super::ActionCheck::Live => return Ok(ActionPlan::Live),
            super::ActionCheck::Unrecorded { expected } => super::ActionDeparture::unrecorded(
                stage,
                EffectInputPosition::new(self.ctx.input_seq.0),
                offered,
                expected,
            ),
            super::ActionCheck::Skipped { expected } => {
                super::ActionDeparture::skipped(stage, Some(offered), expected)
            }
        };
        Err(self.refuse(ReconstructionRefusal::Departed(departure)))
    }

    pub(crate) async fn cross_to_live(&mut self) -> Result<(), EffectError> {
        self.cross_before_live_action().await
    }

    pub(crate) async fn reproduce_trailing_crossing(&mut self) -> Result<(), EffectError> {
        let Some(generation) = self
            .ctx
            .stage
            .effect_history
            .as_ref()
            .and_then(|history| history.actions().trailing_crossing())
        else {
            return Ok(());
        };
        self.send_catch_up(CatchUpEvent::RecordedCrossingReached { generation })
            .await
    }

    async fn cross_before_live_action(&mut self) -> Result<(), EffectError> {
        if self.ctx.stage.runtime_execution.resume_control().is_none() {
            return Ok(());
        }
        self.send_catch_up(CatchUpEvent::RecordedActionsExhausted)
            .await
    }

    async fn reauthor_recorded_crossing(
        &mut self,
        row: super::ActionRow,
    ) -> Result<(), EffectError> {
        let Some(generation) = self
            .ctx
            .stage
            .effect_history
            .as_ref()
            .and_then(|history| history.actions().crossing_before(&row))
        else {
            return Ok(());
        };
        self.send_catch_up(CatchUpEvent::RecordedCrossingReached { generation })
            .await
    }

    async fn send_catch_up(&mut self, event: CatchUpEvent) -> Result<(), EffectError> {
        let Some(catch_up) = self.ctx.stage.catch_up.clone() else {
            return Err(EffectError::Execution(format!(
                "stage '{}' has no catch-up machine to cross with",
                self.ctx.stage.stage_key
            )));
        };
        let disposition = crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            catch_up.send(event),
        )
        .await;
        match disposition {
            CatchUpDisposition::Consumed | CatchUpDisposition::Crossed => Ok(()),
            CatchUpDisposition::Failed(fatal) | CatchUpDisposition::Refused(fatal) => {
                Err(self.latch(AuthoringHalt::Crossing(fatal)))
            }
        }
    }

    fn mark_lineage(&self, event: &mut ChainEvent, lineage: RowLineage<'_>) {
        match lineage {
            RowLineage::Live => event.replay_context = None,
            RowLineage::Reproduced(history) => {
                let archived = history.and_then(|history| {
                    history
                        .terminal_group_events
                        .iter()
                        .chain(history.attempt_events.values())
                        .chain(history.escape_control_batches.values().flatten())
                        .chain(history.progress_batches.values().flatten())
                        .find(|archived| archived.id == event.id)
                });
                let (original_flow_id, original_stage_id) = match archived {
                    Some(archived) => (
                        archived.flow_context.flow_id.clone(),
                        archived.flow_context.stage_id,
                    ),
                    None => match self.ctx.stage.runtime_execution.archive_for_io() {
                        Some(archive) => (
                            archive.archive_flow_id().to_string(),
                            archive
                                .archived_stage_id(&self.ctx.stage.stage_key)
                                .unwrap_or(self.ctx.stage.stage_id),
                        ),
                        None => (self.ctx.stage.flow_id.to_string(), self.ctx.stage.stage_id),
                    },
                };
                event.replay_context = Some(obzenflow_core::event::provenance::ReplayContext {
                    original_event_id: event.id,
                    original_flow_id,
                    original_stage_id,
                });
            }
        }
    }

    pub(crate) fn drain_committed_facts(&mut self) -> Vec<ChainEvent> {
        let drained = std::mem::take(&mut self.committed_facts);
        self.drained_facts = self.drained_facts.saturating_add(drained.len());
        drained
    }

    pub(crate) async fn preflight_next_effect_cursor_is_empty(
        &mut self,
    ) -> Result<(), EffectError> {
        let (cursor, selection) = self.next_cursor_selection().await?;
        match selection {
            EffectHistorySelection::Miss => Ok(()),
            EffectHistorySelection::Hit(_) => Err(EffectError::EffectProvenanceMismatch(format!(
                "pre-effect failure at cursor {cursor:?} would replace an existing terminal"
            ))),
            EffectHistorySelection::InDoubt(attempts) => {
                let highest = attempts
                    .last()
                    .ok_or_else(|| {
                        EffectError::EffectProvenanceMismatch(format!(
                            "effect cursor {cursor:?} selected InDoubt without an attempt"
                        ))
                    })?
                    .attempt;
                Err(EffectError::EffectProvenanceMismatch(format!(
                    "pre-effect failure at cursor {cursor:?} would erase in-doubt Start({highest})"
                )))
            }
        }
    }

    pub(crate) async fn settlement_divergence(
        &mut self,
    ) -> Option<crate::stages::common::handler_error::StageFatal> {
        let resumed_next = match (
            self.ctx.stage.runtime_execution.resume_control(),
            self.ctx.stage.effect_history.as_ref(),
        ) {
            (Some(_), Some(history)) => history.actions().next_unreproduced(),
            _ => None,
        };
        let (cursor, selection) = match self.next_cursor_selection().await {
            Ok((_, EffectHistorySelection::Miss)) => return None,
            Ok(selected) => selected,
            Err(error) => {
                return Some(crate::stages::common::handler_error::StageFatal::new(
                    obzenflow_core::event::StageFatalCode::Replay,
                    obzenflow_core::event::StageFatalReason::ReplayDivergence,
                    error.to_string(),
                ))
            }
        };
        if let Some(expected) = resumed_next {
            let stage = obzenflow_core::StageKey::from(self.ctx.stage.stage_key.clone());
            return Some(super::ActionDeparture::skipped(stage, None, expected).stage_fatal());
        }
        let effect_type = match &selection {
            EffectHistorySelection::Hit(records) => records
                .first()
                .map(|record| record.descriptor.effect_type.clone()),
            EffectHistorySelection::InDoubt(attempts) => {
                attempts.first().map(|attempt| attempt.effect_type.clone())
            }
            EffectHistorySelection::Miss => None,
        };
        let fatal = crate::stages::common::handler_error::StageFatal::new(
            obzenflow_core::event::StageFatalCode::Replay,
            obzenflow_core::event::StageFatalReason::UnusedEffectHistory,
            format!("the rebuild skipped the recorded effect at cursor {cursor:?}"),
        );
        Some(match effect_type {
            Some(effect_type) => fatal.with_departure(obzenflow_core::event::Departure {
                offered: None,
                expected: super::RecordedAction::effect(cursor, effect_type).record(),
            }),
            None => fatal,
        })
    }

    async fn next_cursor_selection(
        &mut self,
    ) -> Result<(EffectCursor, EffectHistorySelection), EffectError> {
        self.gate_authoring()?;
        let cursor = self.next_cursor();
        let archived = self
            .ctx
            .stage
            .effect_history
            .as_ref()
            .map(|history| history.cursor_history(&cursor))
            .unwrap_or_default();
        let current = self.current_run_history(&cursor).await?;
        let selected = self.history_shape(merge_cursor_histories(&cursor, archived, current))?;
        crate::supervised_base::publication::incorporate(&selected.causal)
            .map_err(|error| EffectError::ReplayArchive(error.to_string()))?;
        Ok((cursor, selected.select()))
    }

    async fn current_run_history(
        &mut self,
        cursor: &EffectCursor,
    ) -> Result<EffectCursorHistory, EffectError> {
        match self
            .ctx
            .stage
            .current_run_history
            .group_cursor_history(
                &self.ctx.stage.data_journal,
                cursor,
                self.first_group_input.unwrap_or(cursor.input_seq.get()),
            )
            .await
        {
            Ok(history) => Ok(history),
            Err(CurrentRunFailure::Journal(error)) => Err(error),
            Err(CurrentRunFailure::History(error)) => {
                Err(self.refuse(ReconstructionRefusal::HistoryShape(error)))
            }
        }
    }

    pub(crate) async fn request_generated_live_admission(&self) -> Result<(), EffectError> {
        self.gate_authoring()?;
        if self.is_replaying() {
            return Ok(());
        }
        if let Some(admission) = self.ctx.backpressure_writer.direct_fact_admission() {
            admission
                .request_live()
                .await
                .map_err(EffectError::Execution)?;
        }
        Ok(())
    }

    fn observe_effect_outcome(
        &self,
        effect_type: &str,
        outcome: crate::stages::observer::EffectObserverOutcome,
    ) {
        if self.sink_outcomes.is_some() {
            return;
        }
        let Some(observers) = self.ctx.stage.observers.as_ref() else {
            return;
        };
        if observers.effect().is_none() {
            return;
        }
        let ctx = crate::stages::observer::EffectObserverContext::new(
            self.ctx.stage.flow_id,
            self.ctx.stage.stage_id,
            &self.ctx.stage.stage_key,
            effect_type,
            outcome,
        )
        .with_input(self.ctx.parent.view());
        crate::stages::observer::dispatch::run_effect_observers(
            observers,
            MiddlewareExecutionScope::LiveEffectBoundary,
            &ctx,
        );
    }

    fn observe_effect_result<T>(&self, effect_type: &str, result: &Result<T, EffectError>) {
        let outcome = match result {
            Ok(_) => crate::stages::observer::EffectObserverOutcome::Succeeded,
            Err(_) => crate::stages::observer::EffectObserverOutcome::Failed,
        };
        self.observe_effect_outcome(effect_type, outcome);
    }

    fn reserve_effect_ordinal(&mut self) -> Result<EffectOrdinal, EffectError> {
        let effect_ordinal = self.next_effect_ordinal;
        self.next_effect_ordinal = EffectOrdinal::new(
            self.next_effect_ordinal
                .get()
                .checked_add(1)
                .ok_or_else(|| EffectError::Execution("effect ordinal overflow".to_string()))?,
        );
        Ok(effect_ordinal)
    }

    fn reserve_output_ordinal(&mut self) -> Result<EffectOutputOrdinal, EffectError> {
        let output_ordinal = self.next_output_ordinal;
        self.next_output_ordinal = self
            .next_output_ordinal
            .checked_add(1)
            .ok_or_else(|| EffectError::Execution("effect output ordinal overflow".to_string()))?;
        Ok(output_ordinal)
    }

    fn reserve_output_ordinals(
        &mut self,
        count: usize,
    ) -> Result<EffectOutputOrdinal, EffectError> {
        let count = u32::try_from(count).map_err(|_| {
            EffectError::Execution("effect output fact count exceeds u32 range".to_string())
        })?;
        let output_ordinal = self.next_output_ordinal;
        self.next_output_ordinal = output_ordinal
            .checked_add(count)
            .ok_or_else(|| EffectError::Execution("effect output ordinal overflow".to_string()))?;
        Ok(output_ordinal)
    }

    fn advance_output_ordinals_after_reserved_base(
        &mut self,
        reserved_base: EffectOutputOrdinal,
        fact_count: usize,
    ) -> Result<(), EffectError> {
        let fact_count = u32::try_from(fact_count).map_err(|_| {
            EffectError::Execution("effect output fact count exceeds u32 range".to_string())
        })?;
        if fact_count == 0 {
            return Ok(());
        }
        let next = reserved_base
            .checked_add(fact_count)
            .ok_or_else(|| EffectError::Execution("effect output ordinal overflow".to_string()))?;
        if self.next_output_ordinal < next {
            self.next_output_ordinal = next;
        }
        Ok(())
    }

    fn ensure_routed_fanout_capacity(&self, additional_routed: usize) -> Result<(), EffectError> {
        if additional_routed == 0 {
            return Ok(());
        }

        let limit = self.ctx.stage.output_contract.routable_member_count();
        if limit == 0 {
            return Ok(());
        }

        let next = self
            .routed_output_fact_count
            .checked_add(additional_routed)
            .ok_or_else(|| EffectError::Execution("routed output fanout overflow".to_string()))?;
        if next > limit {
            return Err(EffectError::Execution(format!(
                "stage `{}` authored {next} routed facts for one input, exceeding the FLOWIP-120b v1 bounded fanout limit of {limit} routable output contract members",
                self.ctx.stage.stage_key
            )));
        }

        Ok(())
    }

    fn count_routed_facts(&self, facts: &[TypedFact]) -> usize {
        facts
            .iter()
            .filter(|fact| {
                is_routable_output_fact(Some(&self.ctx.stage.output_contract), &fact.descriptor())
            })
            .count()
    }

    pub(crate) async fn emit<T>(&mut self, fact: T) -> Result<(), EffectError>
    where
        T: TypedPayload,
    {
        self.emit_fact(fact, false).await
    }

    pub(crate) async fn emit_pre_effect<T>(&mut self, fact: T) -> Result<(), EffectError>
    where
        T: TypedPayload,
    {
        self.emit_fact(fact, true).await
    }

    pub(crate) async fn emit_typed_facts(
        &mut self,
        facts: Vec<obzenflow_core::event::schema::TypedFact>,
    ) -> Result<(), EffectError> {
        for fact in facts {
            self.emit_typed_fact(fact, false).await?;
        }
        Ok(())
    }

    async fn emit_fact<T>(&mut self, fact: T, pre_effect: bool) -> Result<(), EffectError>
    where
        T: TypedPayload,
    {
        let fact = obzenflow_core::event::schema::TypedFact::from_payload(fact)
            .map_err(|error| EffectError::Serialization(error.to_string()))?;
        self.emit_typed_fact(fact, pre_effect).await
    }

    async fn emit_typed_fact(
        &mut self,
        fact: obzenflow_core::event::schema::TypedFact,
        pre_effect: bool,
    ) -> Result<(), EffectError> {
        let PreparedFact {
            event,
            routed_facts,
            scope,
        } = self.prepare_typed_fact(fact, pre_effect).await?;
        let committed_event = event.clone();
        let committer = OutputCommitter {
            data_journal: &self.ctx.stage.data_journal,
            flow_context: self.ctx.stage.flow_context.as_ref(),

            instrumentation: self.ctx.stage.instrumentation.as_ref(),
            heartbeat_state: self.ctx.stage.heartbeat_state.as_ref(),
            output_contract: Some(&self.ctx.stage.output_contract),
            backpressure_writer: Some(&self.ctx.backpressure_writer),
            observer_scope: scope,
            recovery_unit: None,
        };
        crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            committer.commit_prebuilt(
                event,
                Some(&self.ctx.parent),
                CommitOptions {
                    count_output: true,
                    validate_output_contract: true,
                },
            ),
        )
        .await
        .map_err(|e| EffectError::Journal(e.to_string()))?;
        self.routed_output_fact_count = self
            .routed_output_fact_count
            .checked_add(routed_facts)
            .ok_or_else(|| EffectError::Execution("routed output fanout overflow".to_string()))?;
        self.committed_facts.push(committed_event);
        Ok(())
    }

    fn restore_recorded_fact(&self, event: &mut ChainEvent) {
        if let Some(history) = &self.ctx.stage.effect_history {
            event.envelope.observability = history.fact_observations.get(&event.id).cloned();
            event.correlation = history.fact_correlations.get(&event.id).cloned();
        }
    }

    pub(crate) async fn prepare_typed_fact(
        &mut self,
        fact: obzenflow_core::event::schema::TypedFact,
        pre_effect: bool,
    ) -> Result<PreparedFact, EffectError> {
        self.gate_authoring()?;
        if !self.ctx.emit_enabled {
            return Err(EffectError::EmitUnsupported {
                stage_key: self.ctx.stage.stage_key.clone(),
            });
        }

        let descriptor = fact.descriptor();
        let event_type = fact.event_type.as_str().to_string();
        if !self.ctx.stage.output_contract.is_empty()
            && !self
                .ctx
                .stage
                .output_contract
                .contains_descriptor(&descriptor)
        {
            return Err(EffectError::UndeclaredOutput {
                stage_key: self.ctx.stage.stage_key.clone(),
                event_type,
            });
        }
        let routed_fact =
            is_routable_output_fact(Some(&self.ctx.stage.output_contract), &descriptor) as usize;
        self.ensure_routed_fanout_capacity(routed_fact)?;

        let recorded_flow_id = self.namespace();
        let output_ordinal = self.reserve_output_ordinal()?;
        let parent = self.ctx.parent.event_provenance();
        let mut event = stamp_output_event(
            fact.into_derived_event(self.ctx.stage.writer_id, parent, self.ctx.stage.lineage),
            parent,
            &recorded_flow_id,
            &self.ctx.stage.stage_key,
            self.ctx.input_seq,
            output_ordinal,
        );
        if self.starts_journeys() {
            event.correlation = None;
        }
        let plan = self.take_action(super::RecordedAction::Fact {
            id: event.id,
            event_type: obzenflow_core::EventType::from(event_type),
        })?;
        let held = self
            .ctx
            .stage
            .effect_history
            .as_ref()
            .is_some_and(|history| history.actions().holds_fact(&event.id));
        let replaying = self.is_replaying();
        let lineage = match plan {
            ActionPlan::Reproduce => Some(RowLineage::Reproduced(None)),
            ActionPlan::Live => {
                self.cross_before_live_action().await?;
                Some(RowLineage::Live)
            }
            ActionPlan::Unchecked if replaying && held => Some(RowLineage::Reproduced(None)),
            ActionPlan::Unchecked if !replaying => Some(RowLineage::Live),
            ActionPlan::Unchecked => None,
        };
        if matches!(lineage, Some(RowLineage::Reproduced(_))) {
            self.restore_recorded_fact(&mut event);
            self.reauthor_recorded_crossing(super::ActionRow::Fact(event.id))
                .await?;
        }
        if pre_effect && matches!(lineage, Some(RowLineage::Live)) {
            self.request_generated_live_admission().await?;
        }
        let scope = lineage.map_or(
            MiddlewareExecutionScope::LiveEffectBoundary,
            RowLineage::scope,
        );
        if let Some(lineage) = lineage {
            self.mark_lineage(&mut event, lineage);
        }
        Ok(PreparedFact {
            event,
            routed_facts: routed_fact,
            scope,
        })
    }

    pub(crate) async fn perform<E>(&mut self, effect: E) -> Result<E::Outcome, EffectError>
    where
        E: Effect,
    {
        self.query_request = effect.recorded_request();
        self.committed_query_waits = 0;
        let declaration = self.authorise_call(&effect)?;
        let result = Box::pin(self.perform_authorised(effect, declaration.clone())).await;
        self.check_binding_result::<E, _>(&declaration, result)
    }

    fn check_binding_result<E: Effect, T>(
        &mut self,
        declaration: &EffectDeclaration,
        result: Result<T, EffectError>,
    ) -> Result<T, EffectError> {
        if let Err(error) = &result {
            let stop = match error {
                EffectError::DestinationChanged { message } => Some((
                    obzenflow_core::event::StageFatalCode::Replay,
                    obzenflow_core::event::StageFatalReason::DestinationChanged,
                    message,
                )),
                EffectError::DestinationUnwritable { message } => Some((
                    obzenflow_core::event::StageFatalCode::Resource,
                    obzenflow_core::event::StageFatalReason::DestinationUnwritable,
                    message,
                )),
                _ => None,
            };
            if let Some((code, reason, message)) = stop {
                self.halt.get_or_insert_with(|| {
                    AuthoringHalt::Crossing(crate::stages::common::handler_error::StageFatal::new(
                        code, reason, message,
                    ))
                });
            }
            if let Some(fault) = self.binding_fault_for_error::<E>(declaration, error) {
                return Err(self.latch_binding_fault(fault));
            }
        }
        result
    }

    fn authorise_call<E: Effect>(&mut self, effect: &E) -> Result<EffectDeclaration, EffectError> {
        self.gate_authoring()?;
        let declaration = self.ctx.effect_declaration(E::EFFECT_TYPE)?;
        let invocation = <E::BindingMode as EffectBindingMode<E>>::invocation_binding(effect);
        let chosen = declaration
            .bindings()
            .find(|binding| binding.compare_invocation(&invocation).is_ok())
            .map(|binding| declaration.for_binding_use(binding));
        let declaration = chosen.unwrap_or(declaration);
        if let Err(mismatch) = declaration.binding().compare_invocation(&invocation) {
            let kind = match mismatch {
                super::binding::BindingMatchError::Family => {
                    BindingMismatchKind::ConstructionFamily
                }
                super::binding::BindingMatchError::Evidence => BindingMismatchKind::Evidence,
            };
            let fault = BindingAuthorityFault::binding_mismatch(
                E::EFFECT_TYPE,
                &self.ctx.stage.stage_key,
                kind,
            );
            return Err(self.latch_binding_fault(fault));
        }

        Ok(declaration)
    }

    async fn select_call<E>(
        &mut self,
        effect: &E,
        declaration: EffectDeclaration,
    ) -> Result<SelectedCall<E::Outcome>, EffectError>
    where
        E: Effect,
    {
        let guarantee = declaration.guarantee();
        // FLOWIP-120c G10: the missing-key check is a deterministic
        // validation error, so it sits above the effect-history lookup and
        // the boundary consult. Live and replay recompute the same error,
        // nothing is recorded under the cursor, and admission is never
        // charged for a call that can never execute.
        if matches!(guarantee, EffectGuarantee::ExactlyOnceKeyed)
            && effect.idempotency_key().is_none()
        {
            return Err(EffectError::MissingIdempotencyKey {
                effect_type: E::EFFECT_TYPE.to_string(),
            });
        }
        let effect_ordinal = self.reserve_effect_ordinal()?;

        let descriptor = descriptor_for_effect(
            effect,
            self.ctx.stage.stage_logic_version.clone(),
            E::EFFECT_TYPE,
            E::SCHEMA_VERSION,
            declaration.binding_identity(),
        )?;
        let descriptor_hash = descriptor_hash(&descriptor)?;
        let cursor = EffectCursor::new(
            self.namespace(),
            self.ctx.stage.stage_key.clone(),
            self.ctx.input_seq.0,
            effect_ordinal,
        );
        let plan = self.take_action(super::RecordedAction::effect(
            cursor.clone(),
            EffectType::from(E::EFFECT_TYPE),
        ))?;
        let cursor_coordinator = self
            .ctx
            .stage
            .runtime_execution
            .effect_cursor_coordinator()
            .clone();
        let cursor_guard = cursor_coordinator.lock(&cursor).await?;
        let mut prior_attempts = Vec::new();
        let archived = self
            .ctx
            .stage
            .effect_history
            .as_ref()
            .map(|history| history.cursor_history(&cursor))
            .unwrap_or_default();
        let current = self.current_run_history(&cursor).await?;
        let committed_waits = u32::try_from(current.progress_batches.len()).map_err(|_| {
            EffectError::EffectProvenanceMismatch(
                "effect recovery wait history exceeds u32 range".to_string(),
            )
        })?;
        let selected = self.history_shape(merge_cursor_histories(&cursor, archived, current))?;
        let incorporated = self.incorporate_history(&selected.causal);
        self.history_shape(incorporated)?;
        if is_affine(guarantee) {
            self.history_shape(validate_affine_terminal_group(&cursor, &selected))?;
        }

        let selection = selected.select();
        if plan == ActionPlan::Reproduce
            && self.query_request.is_some()
            && matches!(selection, EffectHistorySelection::Miss)
        {
            if let Some(record) = self.history_shape(last_query_attempt(&selected))? {
                if record.descriptor_hash != descriptor_hash {
                    return Err(self.refuse_descriptor(
                        &cursor,
                        &descriptor_hash,
                        &record.descriptor_hash,
                        descriptor_drift::<E>(&descriptor, Some(&record.descriptor)),
                    ));
                }
                for (wait, rows) in &selected.progress_batches {
                    self.commit_replayed_progress_group(
                        &cursor,
                        *wait,
                        rows.clone(),
                        &selected,
                        &self.recovery_unit(&EffectType::from(E::EFFECT_TYPE)),
                    )
                    .await?;
                }
                return self
                    .recorded_outcome(E::OutcomeSemantics::decode_success(&[&record]))
                    .map(SelectedCall::Reproduced);
            }
        }
        if let Some(refusal) = action_plan_mismatch(plan, &selection, &cursor) {
            return Err(self.refuse(refusal));
        }
        let mut expected_reply = None;
        match selection {
            EffectHistorySelection::Hit(records) => {
                let differs = selected.attempts.iter().any(|started| {
                    started.descriptor_hash != descriptor_hash
                        || started.effect_type.as_str() != E::EFFECT_TYPE
                }) || records
                    .iter()
                    .any(|record| record.descriptor_hash != descriptor_hash);
                if differs && self.rejects_in_replay() {
                    let result = self
                        .record_replay_rejection(
                            cursor,
                            descriptor_hash,
                            descriptor,
                            "request_differs",
                        )
                        .await;
                    self.observe_effect_result(E::EFFECT_TYPE, &result);
                    return result;
                }
                let recorded = records.first().map(|record| &record.descriptor);
                for started in &selected.attempts {
                    if started.descriptor_hash != descriptor_hash
                        || started.effect_type.as_str() != E::EFFECT_TYPE
                    {
                        return Err(self.refuse_descriptor(
                            &cursor,
                            &descriptor_hash,
                            &started.descriptor_hash,
                            descriptor_drift::<E>(&descriptor, recorded),
                        ));
                    }
                }
                let record_refs = records.iter().collect::<Vec<_>>();
                for record in &record_refs {
                    if record.descriptor_hash != descriptor_hash {
                        return Err(self.refuse_descriptor(
                            &cursor,
                            &descriptor_hash,
                            &record.descriptor_hash,
                            descriptor_drift::<E>(&descriptor, Some(&record.descriptor)),
                        ));
                    }
                }
                let output_result =
                    self.recorded_outcome(E::OutcomeSemantics::decode_success(&record_refs));
                if output_result
                    .as_ref()
                    .is_err_and(|error| !matches!(error, EffectError::RecordedFailure { .. }))
                {
                    return output_result.map(SelectedCall::Reproduced);
                }
                let rebuilt = output_result.is_ok()
                    && selected.abandonment.is_none()
                    && self.executes_recorded_success();
                if rebuilt {
                    expected_reply = Some(ExpectedReply::recorded(&record_refs));
                } else {
                    if let (ActionPlan::Reproduce, Err(error), [record]) =
                        (plan, &output_result, records.as_slice())
                    {
                        if self.query_request.is_some() && is_query_failure(error) {
                            let unit = self.recovery_unit(&EffectType::from(E::EFFECT_TYPE));
                            for (wait, rows) in &selected.progress_batches {
                                self.commit_replayed_progress_group(
                                    &cursor,
                                    *wait,
                                    rows.clone(),
                                    &selected,
                                    &unit,
                                )
                                .await?;
                            }
                            let attempt =
                                selected.terminal_attempt.flatten().unwrap_or_else(|| {
                                    EffectAttemptOrdinal::new(
                                        u32::try_from(selected.progress_batches.len())
                                            .unwrap_or(u32::MAX)
                                            .saturating_add(1),
                                    )
                                });
                            self.reauthor_recorded_crossing(super::ActionRow::Effect {
                                cursor: cursor.clone(),
                                attempt: Some(attempt),
                            })
                            .await?;
                            self.commit_query_attempt_group(
                                record.clone(),
                                attempt,
                                Duration::ZERO,
                                RowLineage::Reproduced(None),
                                &unit,
                            )
                            .await?;
                            return output_result.map(SelectedCall::Reproduced);
                        }
                    }
                    let materialization =
                        self.history_shape(effect_record_group_materialization(&record_refs))?;
                    if selected.attempts.is_empty()
                        && selected.abandonment.is_none()
                        && selected.terminal_group_events.is_empty()
                    {
                        if let Some(key) = &selected.idempotency_key {
                            self.call_keys.insert(cursor.clone(), key.clone());
                        }
                        for (wait, rows) in &selected.progress_batches {
                            self.commit_replayed_progress_group(
                                &cursor,
                                *wait,
                                rows.clone(),
                                &selected,
                                &self.recovery_unit(&EffectType::from(E::EFFECT_TYPE)),
                            )
                            .await?;
                        }
                        self.append_replayed_records(
                            cursor.clone(),
                            descriptor_hash,
                            descriptor,
                            materialization,
                        )
                        .await?;
                    } else {
                        self.append_replayed_history(
                            &selected,
                            cursor.clone(),
                            descriptor_hash,
                            descriptor,
                            materialization,
                        )
                        .await?;
                    }
                    if let Some(abandoned) = selected.abandonment.as_ref() {
                        return Err(EffectError::RecoveryAbandoned {
                            last_started_attempt: abandoned.highest_started_attempt,
                            failure_source: abandoned.cause.source.clone(),
                            code: abandoned.cause.code.clone(),
                            message: abandoned.message.clone(),
                            boundary_retry: abandoned.retry,
                        });
                    }
                    return output_result.map(SelectedCall::Reproduced);
                }
            }
            EffectHistorySelection::InDoubt(attempts) => {
                if !is_affine(guarantee) {
                    return Err(self.refuse(ReconstructionRefusal::HistoryShape(
                        EffectError::EffectProvenanceMismatch(format!(
                            "effect cursor {cursor:?} has attempt history but effect '{}' records no attempt starts",
                            E::EFFECT_TYPE
                        )),
                    )));
                }
                if self.rejects_in_replay() {
                    let differs = attempts.iter().any(|started| {
                        started.descriptor_hash != descriptor_hash
                            || started.effect_type.as_str() != E::EFFECT_TYPE
                    });
                    if differs || self.end_of_recording() == crate::execution::EndOfRecording::Stop
                    {
                        let code = if differs {
                            "request_differs"
                        } else {
                            "no_recorded_call"
                        };
                        let result = self
                            .record_replay_rejection(cursor, descriptor_hash, descriptor, code)
                            .await;
                        self.observe_effect_result(E::EFFECT_TYPE, &result);
                        return result;
                    }
                }
                for started in &attempts {
                    if started.descriptor_hash != descriptor_hash
                        || started.effect_type.as_str() != E::EFFECT_TYPE
                    {
                        let recorded = selected
                            .attempt_events
                            .get(&started.attempt)
                            .and_then(|event| event.effect_provenance.as_ref())
                            .map(|provenance| &provenance.descriptor);
                        return Err(self.refuse_descriptor(
                            &cursor,
                            &descriptor_hash,
                            &started.descriptor_hash,
                            descriptor_drift::<E>(&descriptor, recorded),
                        ));
                    }
                }
                let Some(highest_started_attempt) = attempts.last().map(|started| started.attempt)
                else {
                    return Err(self.refuse(ReconstructionRefusal::HistoryShape(
                        EffectError::EffectProvenanceMismatch(format!(
                            "effect cursor {cursor:?} selected InDoubt without an attempt"
                        )),
                    )));
                };
                if !self
                    .ctx
                    .stage
                    .runtime_execution
                    .in_doubt_authorizes_attempt()
                {
                    tracing::debug!(
                        ?cursor,
                        highest_started_attempt = highest_started_attempt.get(),
                        "replay recording ends inside an attempt"
                    );
                    return Err(self.latch_recording_end(cursor));
                }
                self.append_replayed_prefix(&cursor, &selected, descriptor.clone())
                    .await?;
                self.cross_before_live_action().await?;
                if matches!(guarantee, EffectGuarantee::AtMostOnce) {
                    let causal_input_id = attempts
                        .first()
                        .map(|started| started.causal_input_id)
                        .unwrap_or(self.ctx.parent.envelope.provenance.event.id);
                    let result = self
                        .record_recovery_abandonment(RecoveryAbandonment {
                            cursor,
                            descriptor_hash,
                            descriptor,
                            highest_started_attempt,
                            causal_input_id,
                            reason: EffectAbortReason {
                                cause: EffectFailureCause {
                                    source: EffectFailureSource::new("recovery"),
                                    code: EffectFailureCode::new("at_most_once_in_doubt"),
                                },
                                message: format!(
                                    "at-most-once effect '{}' was in doubt after a crash, so it is not made again",
                                    E::EFFECT_TYPE
                                ),
                                retry: RetryDisposition::NotRetryable,
                            },
                            control_events: Vec::new(),
                        })
                        .await;
                    self.observe_effect_result(E::EFFECT_TYPE, &result);
                    return result;
                }
                prior_attempts = attempts;
            }
            EffectHistorySelection::Miss => match plan {
                ActionPlan::Live if self.executes_recorded_success() => {
                    return Err(self.latch_recording_end(cursor));
                }
                ActionPlan::Live => self.cross_before_live_action().await?,
                ActionPlan::Unchecked | ActionPlan::Reproduce => {
                    if self.rejects_in_replay()
                        && self.end_of_recording() == crate::execution::EndOfRecording::Stop
                    {
                        let result = self
                            .record_replay_rejection(
                                cursor,
                                descriptor_hash,
                                descriptor,
                                "no_recorded_call",
                            )
                            .await;
                        self.observe_effect_result(E::EFFECT_TYPE, &result);
                        return result;
                    }
                    if let Some(error) = self.unrecorded_effect_error(cursor.clone()) {
                        return Err(error);
                    }
                }
            },
        }

        // A replay hit above never requests generated live credit or touches
        // a resolver. A selected live continuation first crosses the outer
        // generated admission barrier, then constructs live authority and
        // performs the effect-specific binding check.
        if let Some(admission) = self.ctx.backpressure_writer.direct_fact_admission() {
            admission
                .request_live()
                .await
                .map_err(EffectError::Execution)?;
        }

        let (metadata_context, binding_context) =
            self.live_effect_contexts(&declaration, &cursor)?;
        effect.validate_port_metadata(&metadata_context)?;

        let prepared = PreparedLiveEffect {
            identity: EffectIdentity {
                additional: None,
                effect_type: E::EFFECT_TYPE,
                guarantee,
                first: CallIdentity {
                    cursor: cursor.clone(),
                    idempotency_key: effect.idempotency_key(),
                },
            },
            cursor,
            descriptor_hash,
            descriptor,
            binding_context,
            committed_waits,
            expected_reply,
        };
        if let Some(key) = &prepared.identity.first.idempotency_key {
            self.call_keys.insert(prepared.cursor.clone(), key.clone());
        }

        Ok(SelectedCall::Live(Box::new(LiveCall {
            effect: prepared,
            prior_attempts,
            guard: cursor_guard,
        })))
    }

    async fn perform_authorised<E: Effect>(
        &mut self,
        effect: E,
        declaration: EffectDeclaration,
    ) -> Result<E::Outcome, EffectError> {
        match self.select_call(&effect, declaration).await? {
            SelectedCall::Reproduced(outcome) => Ok(outcome),
            SelectedCall::Live(live) => {
                let LiveCall {
                    effect: prepared,
                    prior_attempts,
                    guard: _guard,
                } = *live;
                self.execute_live(effect, prepared, prior_attempts).await
            }
        }
    }

    async fn execute_live<E: Effect>(
        &mut self,
        effect: E,
        mut prepared: PreparedLiveEffect,
        prior_attempts: Vec<EffectAttemptStarted>,
    ) -> Result<E::Outcome, EffectError> {
        let Some(expected) = prepared.expected_reply.take() else {
            return self
                .execute_prepared(effect, prepared, prior_attempts)
                .await;
        };
        let cursor = prepared.cursor.clone();
        let result = self
            .execute_prepared(effect, prepared, prior_attempts)
            .await;
        match &result {
            Ok(output) => match E::OutcomeSemantics::prepare_success(output) {
                Ok(success) => self.check_rebuilt_reply(&cursor, &expected, Ok(&success)),
                Err(error) => self.check_rebuilt_reply(&cursor, &expected, Err(&error)),
            },
            Err(
                EffectError::DestinationChanged { .. } | EffectError::DestinationUnwritable { .. },
            ) => {}
            Err(error) => self.check_rebuilt_reply(&cursor, &expected, Err(error)),
        }
        result
    }

    async fn execute_prepared<E: Effect>(
        &mut self,
        effect: E,
        prepared: PreparedLiveEffect,
        prior_attempts: Vec<EffectAttemptStarted>,
    ) -> Result<E::Outcome, EffectError> {
        let guarantee = prepared.identity.guarantee;
        if is_affine(guarantee) {
            return Box::pin(self.perform_affine(effect, prepared, prior_attempts)).await;
        }

        if matches!(guarantee, EffectGuarantee::ExactlyOnceTransactional) {
            return Box::pin(self.perform_transactional(effect, prepared)).await;
        }

        let PreparedLiveEffect {
            identity,
            cursor,
            descriptor_hash,
            descriptor,
            binding_context,
            committed_waits,
            ..
        } = prepared;

        let Some(boundary) = self.ctx.effect_boundary.clone() else {
            // Unguarded path: execute directly and record the outcome.
            let mut effect_ctx = binding_context;
            self.committed_query_waits = committed_waits;
            let holds = self.call_holds(E::EFFECT_TYPE);
            return match Self::execute_into_success(effect, &mut effect_ctx, holds).await {
                Ok((output, success)) => {
                    self.append_success(
                        cursor,
                        descriptor_hash,
                        descriptor,
                        success,
                        Some(EffectFactOrigin::Effect),
                    )
                    .await?;
                    self.observe_effect_outcome(
                        E::EFFECT_TYPE,
                        crate::stages::observer::EffectObserverOutcome::Succeeded,
                    );
                    Ok(output)
                }
                Err(failure) => {
                    let (err, observation) = *failure;
                    if self.query_request.is_some() && is_repeated_query_failure(&err) {
                        self.commit_query_attempt(
                            cursor,
                            descriptor_hash,
                            descriptor,
                            observation,
                            &err,
                        )
                        .await?;
                    } else {
                        self.append_failed_record(
                            cursor,
                            descriptor_hash,
                            descriptor,
                            observation,
                            &err,
                        )
                        .await?;
                    }
                    self.observe_effect_outcome(
                        E::EFFECT_TYPE,
                        crate::stages::observer::EffectObserverOutcome::Failed,
                    );
                    Err(err)
                }
            };
        };

        // Policy path: hand the boundary a policy-neutral
        // callable for one physical call. Each call clones the effect and a
        // pristine context, while the terminal successful outcome rides the
        // slot so only `perform` can record it after the boundary returns.
        let outcome_slot: ExecutedOutcomeSlot<E::Outcome> = Arc::new(Mutex::new(None));
        let failure_slot = Arc::new(Mutex::new(None::<(EffectError, EffectObservation)>));
        let started = Arc::new(AtomicBool::new(false));
        let (input_holds, progress) =
            self.effect_recovery(&cursor, committed_waits, E::EFFECT_TYPE);
        let operation = {
            let started = started.clone();
            let slot = outcome_slot.clone();
            let failure = failure_slot.clone();
            let writer_id = self.ctx.stage.writer_id;
            let parent_event = Arc::clone(self.ctx.parent.view());
            let lineage = self.ctx.stage.lineage;
            let base_context = binding_context;
            RepeatableEffectOperation::new_with_lifecycle(move |lifecycle| {
                let started = started.clone();
                let effect = effect.clone();
                let mut effect_ctx = base_context.clone();
                let slot = slot.clone();
                let failure = failure.clone();
                let parent_event = parent_event.clone();
                async move {
                    *slot.lock().unwrap_or_else(|p| p.into_inner()) = None;
                    started.store(true, std::sync::atomic::Ordering::Release);
                    *failure.lock().unwrap_or_else(|p| p.into_inner()) = None;
                    lifecycle.mark_started();
                    let output = match effect.execute(&mut effect_ctx).await {
                        Ok(output) => {
                            lifecycle.mark_completed(PhysicalCallOutcome::Succeeded);
                            output
                        }
                        Err(err) => {
                            lifecycle.mark_completed(PhysicalCallOutcome::Failed);
                            *failure.lock().unwrap_or_else(|p| p.into_inner()) =
                                Some((err.clone(), EffectObservation::returned_failure()));
                            return Err(err);
                        }
                    };
                    let success =
                        E::OutcomeSemantics::prepare_success(&output).inspect_err(|error| {
                            *failure.lock().unwrap_or_else(|p| p.into_inner()) = Some((
                                error.clone(),
                                EffectObservation::OutcomePreparationFailed {},
                            ));
                        })?;
                    *failure.lock().unwrap_or_else(|p| p.into_inner()) = None;
                    let observation =
                        success_observation_events(&success, writer_id, &parent_event, lineage);
                    *slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) =
                        Some((output, success));
                    Ok(observation)
                }
            })
            .with_input_holds(input_holds)
            .with_progress(progress.clone())
        };

        let report = boundary
            .around_repeatable_effect(&identity, self.ctx.parent.view(), operation)
            .await;
        if let Some(error) = progress.failure() {
            return Err(error);
        }
        let control_events = report.control_events;

        let observed_failure = failure_slot
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        // Runtime-owned evidence is authoritative. A refusal after a completed
        // attempt cannot turn that attempt into a zero-call rejection. Dropping
        // an in-flight future leaves no terminal, just as interruption does.
        let outcome = if outcome_slot
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
        {
            EffectBoundaryOutcome::Executed(Ok(Vec::new()))
        } else if let Some((error, _)) = &observed_failure {
            EffectBoundaryOutcome::Executed(Err(error.clone()))
        } else if started.load(std::sync::atomic::Ordering::Acquire) {
            return Err(EffectError::Execution(
                "effect execution was interrupted without a completed outcome".to_string(),
            ));
        } else {
            report.outcome
        };
        match outcome {
            EffectBoundaryOutcome::Executed(Ok(_observation)) => {
                let (output, success) = outcome_slot
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .take()
                    .ok_or_else(|| {
                        EffectError::Execution(
                            "effect boundary reported success without an executed outcome"
                                .to_string(),
                        )
                    })?;
                self.append_success_with_control_events(
                    cursor,
                    descriptor_hash,
                    descriptor,
                    success,
                    Some(EffectFactOrigin::Effect),
                    control_events,
                )
                .await?;
                self.observe_effect_outcome(
                    E::EFFECT_TYPE,
                    crate::stages::observer::EffectObserverOutcome::Succeeded,
                );
                Ok(output)
            }
            EffectBoundaryOutcome::Executed(Err(reported_error)) => {
                let (err, observation) = observed_failure
                    .unwrap_or((reported_error, EffectObservation::ExecutionRejected {}));
                self.append_failed_record_with_control_events(
                    cursor,
                    descriptor_hash,
                    descriptor,
                    observation,
                    &err,
                    control_events,
                )
                .await?;
                self.observe_effect_outcome(
                    E::EFFECT_TYPE,
                    crate::stages::observer::EffectObserverOutcome::Failed,
                );
                Err(err)
            }
            EffectBoundaryOutcome::Aborted(reason) => {
                let result = self
                    .record_boundary_abort_with_control_events(
                        cursor,
                        descriptor_hash,
                        descriptor,
                        reason,
                        control_events,
                    )
                    .await;
                if result.is_err() {
                    self.observe_effect_outcome(
                        E::EFFECT_TYPE,
                        crate::stages::observer::EffectObserverOutcome::Failed,
                    );
                }
                result
            }
        }
    }

    /// Execute an effect and prepare its mode-specific durable success.
    ///
    /// Both the empty-outcome and decomposition failures depend on the live
    /// external result, so callers record them under the effect cursor like
    /// any other execution failure and strict replay reproduces them.
    async fn execute_into_success<E>(
        effect: E,
        effect_ctx: &mut EffectContext,
        holds: InputHolds,
    ) -> Result<(E::Outcome, PreparedEffectSuccess), Box<(EffectError, EffectObservation)>>
    where
        E: Effect,
    {
        let lifecycle = PhysicalCallLifecycle::without_policy(holds);
        lifecycle.mark_started();
        let result = effect.execute(effect_ctx).await;
        lifecycle.mark_completed(if result.is_ok() {
            PhysicalCallOutcome::Succeeded
        } else {
            PhysicalCallOutcome::Failed
        });
        let output =
            result.map_err(|error| Box::new((error, EffectObservation::returned_failure())))?;
        let success = E::OutcomeSemantics::prepare_success(&output)
            .map_err(|error| Box::new((error, EffectObservation::OutcomePreparationFailed {})))?;
        Ok((output, success))
    }

    async fn perform_affine<E>(
        &mut self,
        effect: E,
        prepared: PreparedLiveEffect,
        prior_attempts: Vec<EffectAttemptStarted>,
    ) -> Result<E::Outcome, EffectError>
    where
        E: Effect,
    {
        let start = Arc::new(AffineStart::new(self, &prepared, &prior_attempts));
        let PreparedLiveEffect {
            identity,
            cursor,
            descriptor_hash,
            descriptor,
            binding_context,
            committed_waits,
            ..
        } = prepared;
        let highest_prior_attempt = u32::try_from(prior_attempts.len()).map_err(|_| {
            EffectError::EffectProvenanceMismatch(
                "effect attempt history exceeds u32 range".to_string(),
            )
        })?;
        let recovery_causal_input_id = prior_attempts
            .first()
            .map(|started| started.causal_input_id);
        let causal_input_id = start.causal_input_id;
        let outcome_slot: ExecutedOutcomeSlot<E::Outcome> = Arc::new(Mutex::new(None));
        let failure_slot = Arc::new(Mutex::new(None::<(EffectError, EffectObservation)>));
        let committed_start = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let (input_holds, progress) =
            self.effect_recovery(&cursor, committed_waits, E::EFFECT_TYPE);
        let operation = {
            let slot = outcome_slot.clone();
            let failure = failure_slot.clone();
            let committed_start = committed_start.clone();
            let writer_id = self.ctx.stage.writer_id;
            let parent_event = Arc::clone(self.ctx.parent.view());
            let lineage = self.ctx.stage.lineage;
            let base_context = binding_context;
            let effect = Arc::new(effect);
            AffineEffectOperation::new_with_lifecycle(
                highest_prior_attempt,
                E::GUARANTEE,
                move |prior, lifecycle| {
                    let start = start.clone();
                    let effect = Arc::clone(&effect);
                    let mut effect_ctx = base_context.clone();
                    let slot = slot.clone();
                    let failure = failure.clone();
                    let committed_start = committed_start.clone();
                    let parent_event = parent_event.clone();
                    async move {
                        let ordinal = prior.checked_add(1).ok_or_else(|| {
                            committed_start.store(0, Ordering::Release);
                            EffectError::Execution("effect attempt ordinal overflow".to_string())
                        })?;
                        if committed_start.load(Ordering::Acquire) != ordinal {
                            committed_start.store(0, Ordering::Release);
                            start.commit(ordinal).await?;
                            committed_start.store(ordinal, Ordering::Release);
                        }

                        *slot.lock().unwrap_or_else(|p| p.into_inner()) = None;
                        *failure.lock().unwrap_or_else(|p| p.into_inner()) = None;
                        lifecycle.mark_started();
                        let output = match effect.execute(&mut effect_ctx).await {
                            Ok(output) => {
                                lifecycle.mark_completed(PhysicalCallOutcome::Succeeded);
                                output
                            }
                            Err(error) => {
                                lifecycle.mark_completed(PhysicalCallOutcome::Failed);
                                *failure.lock().unwrap_or_else(|p| p.into_inner()) =
                                    Some((error.clone(), EffectObservation::returned_failure()));
                                return Err(error);
                            }
                        };
                        let success =
                            E::OutcomeSemantics::prepare_success(&output).inspect_err(|error| {
                                *failure.lock().unwrap_or_else(|p| p.into_inner()) = Some((
                                    error.clone(),
                                    EffectObservation::OutcomePreparationFailed {},
                                ));
                            })?;
                        *failure.lock().unwrap_or_else(|p| p.into_inner()) = None;
                        let observation =
                            success_observation_events(&success, writer_id, &parent_event, lineage);
                        *slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) =
                            Some((output, success));
                        Ok(observation)
                    }
                },
            )
            .with_recovery(input_holds, progress.clone())
        };
        let provenance = operation.provenance();
        let report = match self.ctx.effect_boundary.clone() {
            Some(boundary) => {
                boundary
                    .around_affine_effect(&identity, self.ctx.parent.view(), operation)
                    .await
            }
            None => operation.execute().await.into_report(Vec::new()),
        };
        if let Some(error) = progress.failure() {
            return Err(error);
        }
        let (boundary_outcome, control_events) = report.into_parts(&provenance)?;

        let last_start = committed_start.load(Ordering::Acquire);
        let attempt = EffectAttemptOrdinal::new(last_start);
        match boundary_outcome {
            SingleUseEffectBoundaryOutcome::Executed(execution) => {
                let result = execution.result();
                if last_start == 0 {
                    let error = match result {
                        Err(error) => error.clone(),
                        Ok(_) => EffectError::Execution(
                            "affine executor returned without a durable attempt start".to_string(),
                        ),
                    };
                    // A failed Start publication authorises neither the
                    // executor nor an effect terminal. Publishing a failure
                    // here would create a terminal without its required
                    // Start and turn a journal cut into a false known result.
                    self.ctx
                        .stage
                        .runtime_execution
                        .effect_cursor_coordinator()
                        .poison(cursor);
                    drop(control_events);
                    return Err(error);
                }

                match result {
                    Ok(_) => {
                        let (output, success) = outcome_slot
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .take()
                            .ok_or_else(|| {
                                EffectError::Execution(
                                    "affine effect boundary reported success without an executed outcome"
                                        .to_string(),
                                )
                            })?;
                        self.append_affine_success(
                            cursor,
                            descriptor_hash,
                            descriptor,
                            success,
                            attempt,
                            control_events,
                        )
                        .await?;
                        self.observe_effect_outcome(
                            E::EFFECT_TYPE,
                            crate::stages::observer::EffectObserverOutcome::Succeeded,
                        );
                        Ok(output)
                    }
                    Err(error) => {
                        let observation = failure_slot
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .as_ref()
                            .map(|(_, observation)| observation.clone())
                            .ok_or_else(|| {
                                EffectError::Execution(
                                    "affine failure is missing invocation evidence".to_string(),
                                )
                            })?;
                        self.append_affine_failed_record(
                            cursor,
                            descriptor_hash,
                            descriptor,
                            (observation, error),
                            attempt,
                            control_events,
                        )
                        .await?;
                        self.observe_effect_outcome(
                            E::EFFECT_TYPE,
                            crate::stages::observer::EffectObserverOutcome::Failed,
                        );
                        Err(error.clone())
                    }
                }
            }
            SingleUseEffectBoundaryOutcome::Aborted(reason) => {
                let result = if last_start != 0 {
                    self.record_recovery_abandonment(RecoveryAbandonment {
                        cursor,
                        descriptor_hash,
                        descriptor,
                        highest_started_attempt: attempt,
                        causal_input_id,
                        reason,
                        control_events,
                    })
                    .await
                } else if highest_prior_attempt == 0 {
                    self.record_boundary_abort_with_control_events(
                        cursor,
                        descriptor_hash,
                        descriptor,
                        reason,
                        control_events,
                    )
                    .await
                } else {
                    let causal_input_id = recovery_causal_input_id.ok_or_else(|| {
                        EffectError::EffectProvenanceMismatch(format!(
                            "effect cursor {cursor:?} selected recovery abandonment without an archived Start identity"
                        ))
                    })?;
                    self.record_recovery_abandonment(RecoveryAbandonment {
                        cursor,
                        descriptor_hash,
                        descriptor,
                        highest_started_attempt: EffectAttemptOrdinal::new(highest_prior_attempt),
                        causal_input_id,
                        reason,
                        control_events,
                    })
                    .await
                };
                self.observe_effect_result(E::EFFECT_TYPE, &result);
                result
            }
        }
    }

    async fn commit_framework_event(
        &self,
        event: ChainEvent,
        lineage: RowLineage<'_>,
    ) -> Result<crate::messaging::DeliveredRecord<ChainPayload>, EffectError> {
        let cursor = event
            .effect_provenance
            .as_ref()
            .map(|provenance| provenance.cursor.clone());
        let committer = OutputCommitter {
            data_journal: &self.ctx.stage.data_journal,
            flow_context: self.ctx.stage.flow_context.as_ref(),

            instrumentation: self.ctx.stage.instrumentation.as_ref(),
            heartbeat_state: self.ctx.stage.heartbeat_state.as_ref(),
            output_contract: None,
            backpressure_writer: Some(&self.ctx.backpressure_writer),
            observer_scope: lineage.scope(),
            recovery_unit: None,
        };
        match crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            committer.commit_prebuilt_with_intent(
                event,
                Some(&self.ctx.parent),
                CommitOptions::default(),
                StageAppendIntent::NonDataStageFact,
            ),
        )
        .await
        {
            Ok(record) => Ok(record.into()),
            Err(error) => {
                if let Some(cursor) = cursor {
                    self.ctx
                        .stage
                        .runtime_execution
                        .effect_cursor_coordinator()
                        .poison(cursor);
                }
                Err(EffectError::Journal(error.to_string()))
            }
        }
    }

    async fn append_affine_success(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        success: PreparedEffectSuccess,
        attempt: EffectAttemptOrdinal,
        control_events: Vec<ChainEvent>,
    ) -> Result<(), EffectError> {
        let unit = self.recovery_unit(&descriptor.effect_type);
        let facts = match success {
            PreparedEffectSuccess::DomainFacts(facts) => facts,
            PreparedEffectSuccess::RecordedReply(output) => {
                let record = EffectRecord {
                    observation: EffectObservation::returned_success(),
                    cursor: cursor.clone(),
                    descriptor_hash,
                    descriptor,
                    outcome: EffectOutcomePayload::Succeeded { output },
                    origin: None,
                    call: CallKind::Command,
                    request: None,
                };
                let mut event = build_effect_record_event(
                    self.ctx.stage.writer_id,
                    &self.ctx.parent,
                    record,
                    self.ctx.stage.lineage,
                )?;
                event
                    .effect_provenance
                    .as_mut()
                    .ok_or_else(|| {
                        EffectError::EffectProvenanceMismatch(
                            "affine recorded reply is missing effect provenance".to_string(),
                        )
                    })?
                    .attempt = Some(attempt);
                return self
                    .commit_terminal_group(
                        &cursor,
                        vec![AtomicCommitEntry {
                            event,
                            options: CommitOptions::default(),
                            intent: StageAppendIntent::NonDataStageFact,
                        }],
                        control_events,
                        RowLineage::Live,
                        &unit,
                    )
                    .await;
            }
        };
        let routed_fact_count = self.count_routed_facts(&facts);
        self.ensure_routed_fanout_capacity(routed_fact_count)?;
        let output_ordinal = self.reserve_output_ordinals(facts.len())?;
        let mut committed_events = build_domain_effect_success_facts(
            EffectFactAuthoring {
                writer_id: self.ctx.stage.writer_id,
                parent: &self.ctx.parent,
                lineage: self.ctx.stage.lineage,
                cursor: cursor.clone(),
                descriptor_hash,
                descriptor,
            },
            facts,
            output_ordinal,
            Some(EffectFactOrigin::Effect),
        )?;
        for event in &mut committed_events {
            let provenance = event.effect_provenance.as_mut().ok_or_else(|| {
                EffectError::EffectProvenanceMismatch(
                    "affine success fact is missing effect provenance".to_string(),
                )
            })?;
            provenance.attempt = Some(attempt);
        }
        let entries = committed_events
            .iter()
            .cloned()
            .map(|event| AtomicCommitEntry {
                event,
                options: CommitOptions {
                    count_output: true,
                    validate_output_contract: true,
                },
                intent: StageAppendIntent::NormalStageData,
            })
            .collect();
        self.commit_terminal_group(&cursor, entries, control_events, RowLineage::Live, &unit)
            .await?;
        self.routed_output_fact_count = self
            .routed_output_fact_count
            .checked_add(routed_fact_count)
            .ok_or_else(|| EffectError::Execution("routed output fanout overflow".to_string()))?;
        self.committed_facts.extend(committed_events);
        Ok(())
    }

    async fn append_affine_failed_record(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        observed_failure: (EffectObservation, &EffectError),
        attempt: EffectAttemptOrdinal,
        mut control_events: Vec<ChainEvent>,
    ) -> Result<(), EffectError> {
        let unit = self.recovery_unit(&descriptor.effect_type);
        let (observation, error) = observed_failure;
        error.ensure_recordable_failure()?;
        if matches!(error, EffectError::EffectTargetInvariantViolation { .. }) {
            let (preterminal, terminal) =
                split_invariant_control_events(&cursor, attempt, control_events)?;
            self.commit_escape_control_group(
                &cursor,
                attempt,
                preterminal,
                MiddlewareExecutionScope::LiveEffectBoundary,
                RowLineage::Live,
                &unit,
            )
            .await?;
            control_events = terminal;
        }
        let record = EffectRecord {
            observation,
            cursor: cursor.clone(),
            descriptor_hash,
            descriptor,
            outcome: EffectOutcomePayload::Failed {
                error_type: error.error_type(),
                error_message: error.error_message(),
                retry: error.retry_disposition(),
                cause: error.failure_cause(),
                detail: error.failure_detail(),
            },
            origin: None,
            call: CallKind::Command,
            request: None,
        };
        let mut event = build_effect_record_event(
            self.ctx.stage.writer_id,
            &self.ctx.parent,
            record,
            self.ctx.stage.lineage,
        )?;
        event
            .effect_provenance
            .as_mut()
            .ok_or_else(|| {
                EffectError::EffectProvenanceMismatch(
                    "affine failure record is missing effect provenance".to_string(),
                )
            })?
            .attempt = Some(attempt);
        self.commit_terminal_group(
            &cursor,
            vec![AtomicCommitEntry {
                event,
                options: CommitOptions::default(),
                intent: StageAppendIntent::NonDataStageFact,
            }],
            control_events,
            RowLineage::Live,
            &unit,
        )
        .await
    }

    async fn record_recovery_abandonment<T>(
        &mut self,
        abandonment: RecoveryAbandonment,
    ) -> Result<T, EffectError> {
        let RecoveryAbandonment {
            cursor,
            descriptor_hash,
            descriptor,
            highest_started_attempt,
            causal_input_id,
            reason,
            control_events,
        } = abandonment;
        let unit = self.recovery_unit(&descriptor.effect_type);
        let error = EffectError::RecoveryAbandoned {
            last_started_attempt: highest_started_attempt,
            failure_source: reason.cause.source.clone(),
            code: reason.cause.code.clone(),
            message: reason.message.clone(),
            boundary_retry: reason.retry,
        };
        let record = EffectRecord {
            observation: EffectObservation::ExecutionUnresolved {
                reason: EffectUnresolvedReason::RecoveryAbandoned {
                    admission_event_id: deterministic_effect_evidence_event_id(
                        &cursor,
                        &EffectAttemptStarted::descriptor(),
                        Some(highest_started_attempt),
                    ),
                    attempt: highest_started_attempt,
                },
                external_completion: ExternalCompletion::Unknown,
            },
            cursor: cursor.clone(),
            descriptor_hash: descriptor_hash.clone(),
            descriptor: descriptor.clone(),
            outcome: EffectOutcomePayload::Failed {
                error_type: error.error_type(),
                error_message: error.error_message(),
                retry: RetryDisposition::NotRetryable,
                cause: Some(reason.cause.clone()),
                detail: None,
            },
            origin: None,
            call: CallKind::Command,
            request: None,
        };
        let record_event = build_effect_record_event(
            self.ctx.stage.writer_id,
            &self.ctx.parent,
            record,
            self.ctx.stage.lineage,
        )?;
        let abandoned = EffectRecoveryAbandoned {
            cursor: cursor.clone(),
            descriptor_hash,
            effect_type: descriptor.effect_type.clone(),
            outcome_group_id: effect_outcome_group_id(&cursor),
            highest_started_attempt,
            causal_input_id,
            cause: reason.cause,
            message: reason.message,
            retry: reason.retry,
        };
        let abandoned_event = build_effect_recovery_abandoned_event(
            self.ctx.stage.writer_id,
            &self.ctx.parent,
            abandoned,
            descriptor,
            self.ctx.stage.lineage,
        )?;
        self.commit_terminal_group(
            &cursor,
            vec![
                AtomicCommitEntry {
                    event: record_event,
                    options: CommitOptions::default(),
                    intent: StageAppendIntent::NonDataStageFact,
                },
                AtomicCommitEntry {
                    event: abandoned_event,
                    options: CommitOptions::default(),
                    intent: StageAppendIntent::NonDataStageFact,
                },
            ],
            control_events,
            RowLineage::Live,
            &unit,
        )
        .await?;
        Err(error)
    }

    async fn append_failed_record(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        observation: EffectObservation,
        err: &EffectError,
    ) -> Result<(), EffectError> {
        err.ensure_recordable_failure()?;
        self.append_record(
            EffectRecord {
                observation,
                cursor,
                descriptor_hash,
                descriptor,
                outcome: EffectOutcomePayload::Failed {
                    error_type: err.error_type(),
                    error_message: err.error_message(),
                    retry: err.retry_disposition(),
                    cause: err.failure_cause(),
                    detail: err.failure_detail(),
                },
                origin: None,
                call: self.call_kind(),
                request: self.query_request.clone(),
            },
            RowLineage::Live,
        )
        .await
    }

    async fn commit_query_attempt(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        observation: EffectObservation,
        err: &EffectError,
    ) -> Result<(), EffectError> {
        err.ensure_recordable_failure()?;
        let attempt = self.record_attempt().ok_or_else(|| {
            EffectError::Execution("a query attempt has no query request".to_string())
        })?;
        let unit = self.recovery_unit(&descriptor.effect_type);
        let record = EffectRecord {
            observation,
            cursor,
            descriptor_hash,
            descriptor,
            outcome: EffectOutcomePayload::Failed {
                error_type: err.error_type(),
                error_message: err.error_message(),
                retry: err.retry_disposition(),
                cause: err.failure_cause(),
                detail: err.failure_detail(),
            },
            origin: None,
            call: self.call_kind(),
            request: self.query_request.clone(),
        };
        let delay = err.retry_after().unwrap_or_default();
        self.commit_query_attempt_group(record, attempt, delay, RowLineage::Live, &unit)
            .await
    }

    async fn commit_query_attempt_group(
        &mut self,
        record: EffectRecord,
        attempt: EffectAttemptOrdinal,
        delay: Duration,
        lineage: RowLineage<'_>,
        unit: &ControlSurface,
    ) -> Result<(), EffectError> {
        let observer_scope = lineage.scope();
        let cursor = record.cursor.clone();
        let mut event = build_effect_record_event(
            self.ctx.stage.writer_id,
            &self.ctx.parent,
            record,
            self.ctx.stage.lineage,
        )?;
        if let Some(provenance) = event.effect_provenance.as_mut() {
            provenance.attempt = Some(attempt);
        }
        self.mark_lineage(&mut event, lineage);
        let mut scheduled = ChainEventFactory::retry_scheduled(
            self.ctx.stage.writer_id,
            cursor.clone(),
            attempt.get().saturating_add(1),
            u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
            obzenflow_core::event::provenance::causality_context::CausalInput::of(
                self.ctx.parent.view(),
            ),
        );
        self.mark_lineage(&mut scheduled, RowLineage::Live);
        let entries = vec![
            AtomicCommitEntry {
                event,
                options: CommitOptions::default(),
                intent: StageAppendIntent::NonDataStageFact,
            },
            AtomicCommitEntry {
                event: scheduled,
                options: CommitOptions::default(),
                intent: StageAppendIntent::FrameworkObservability,
            },
        ];
        let group_id = effect_recovery_progress_group_id(&cursor, attempt.get());
        let committer = OutputCommitter {
            data_journal: &self.ctx.stage.data_journal,
            flow_context: self.ctx.stage.flow_context.as_ref(),
            instrumentation: self.ctx.stage.instrumentation.as_ref(),
            heartbeat_state: self.ctx.stage.heartbeat_state.as_ref(),
            output_contract: None,
            backpressure_writer: Some(&self.ctx.backpressure_writer),
            observer_scope,
            recovery_unit: Some(unit),
        };
        if let Err(error) = crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            committer.commit_atomic_group(group_id.as_str(), entries, Some(&self.ctx.parent)),
        )
        .await
        {
            self.ctx
                .stage
                .runtime_execution
                .effect_cursor_coordinator()
                .poison(cursor);
            return Err(EffectError::Journal(error.to_string()));
        }
        Ok(())
    }

    async fn append_failed_record_with_control_events(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        observation: EffectObservation,
        err: &EffectError,
        control_events: Vec<ChainEvent>,
    ) -> Result<(), EffectError> {
        let unit = self.recovery_unit(&descriptor.effect_type);
        err.ensure_recordable_failure()?;
        let record = EffectRecord {
            observation,
            cursor: cursor.clone(),
            descriptor_hash,
            descriptor,
            outcome: EffectOutcomePayload::Failed {
                error_type: err.error_type(),
                error_message: err.error_message(),
                retry: err.retry_disposition(),
                cause: err.failure_cause(),
                detail: err.failure_detail(),
            },
            origin: None,
            call: self.call_kind(),
            request: self.query_request.clone(),
        };
        let mut event = build_effect_record_event(
            self.ctx.stage.writer_id,
            &self.ctx.parent,
            record,
            self.ctx.stage.lineage,
        )?;
        self.stamp_idempotency_key(&mut event);
        self.commit_terminal_group(
            &cursor,
            vec![AtomicCommitEntry {
                event,
                options: CommitOptions::default(),
                intent: StageAppendIntent::NonDataStageFact,
            }],
            control_events,
            RowLineage::Live,
            &unit,
        )
        .await?;
        Ok(())
    }

    async fn record_boundary_abort_with_control_events<T>(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        reason: EffectAbortReason,
        control_events: Vec<ChainEvent>,
    ) -> Result<T, EffectError> {
        let unit = self.recovery_unit(&descriptor.effect_type);
        let err = EffectError::BoundaryRejected {
            rejected_by: reason.cause.source.clone(),
            code: reason.cause.code.clone(),
            message: reason.message.clone(),
            retry: reason.retry,
        };
        let record = EffectRecord {
            observation: EffectObservation::ExecutionRejected {},
            cursor: cursor.clone(),
            descriptor_hash,
            descriptor,
            outcome: EffectOutcomePayload::Failed {
                error_type: err.error_type(),
                error_message: err.error_message(),
                retry: reason.retry,
                cause: Some(reason.cause),
                detail: None,
            },
            origin: None,
            call: CallKind::Command,
            request: None,
        };
        let mut event = build_effect_record_event(
            self.ctx.stage.writer_id,
            &self.ctx.parent,
            record,
            self.ctx.stage.lineage,
        )?;
        self.stamp_idempotency_key(&mut event);
        self.commit_terminal_group(
            &cursor,
            vec![AtomicCommitEntry {
                event,
                options: CommitOptions::default(),
                intent: StageAppendIntent::NonDataStageFact,
            }],
            control_events,
            RowLineage::Live,
            &unit,
        )
        .await?;
        Err(err)
    }

    pub(crate) async fn capture<T>(
        &mut self,
        label: &'static str,
        value: T,
    ) -> Result<T, EffectError>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        self.record_value(RecordedValue::Capture(label), value)
            .await
    }

    pub(crate) async fn settle_without_action(&mut self) -> Result<(), EffectError> {
        if self.authored_action() {
            return Ok(());
        }
        self.record_value(RecordedValue::Settlement, ()).await
    }

    fn authored_action(&self) -> bool {
        self.next_effect_ordinal.get() > 0
            || !self.committed_facts.is_empty()
            || self.drained_facts > 0
    }

    async fn record_value<T>(&mut self, kind: RecordedValue, value: T) -> Result<T, EffectError>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        self.gate_authoring()?;
        let effect_ordinal = self.reserve_effect_ordinal()?;
        let descriptor = match kind {
            RecordedValue::Capture(label) => EffectDescriptor::new(
                CAPTURE_EFFECT_TYPE,
                label,
                1,
                self.ctx.stage.stage_logic_version.clone(),
                hash_json_value(Value::String(label.to_string()))?,
            ),
            RecordedValue::Settlement => EffectDescriptor::new(
                SETTLEMENT_EFFECT_TYPE,
                "settlement",
                1,
                "1",
                hash_json_value(Value::String("settlement".to_string()))?,
            ),
        };
        let descriptor_hash = descriptor_hash(&descriptor)?;
        let cursor = EffectCursor::new(
            self.namespace(),
            self.ctx.stage.stage_key.clone(),
            self.ctx.input_seq.0,
            effect_ordinal,
        );
        let plan = self.take_action(match kind {
            RecordedValue::Capture(_) => {
                super::RecordedAction::effect(cursor.clone(), EffectType::from(CAPTURE_EFFECT_TYPE))
            }
            RecordedValue::Settlement => super::RecordedAction::Settlement {
                cursor: cursor.clone(),
            },
        })?;

        if let Some(history) = self.ctx.stage.effect_history.clone() {
            let held = history.find_group(&cursor);
            let selection = if held.is_some() {
                EffectHistorySelection::Hit(Vec::new())
            } else {
                EffectHistorySelection::Miss
            };
            if let Some(refusal) = action_plan_mismatch(plan, &selection, &cursor) {
                return Err(self.refuse(refusal));
            }
            if let Some(records) = held {
                let frontier = history.cursor_history(&cursor).causal;
                let incorporated = self.incorporate_history(&frontier);
                self.history_shape(incorporated)?;
                let [record] = records.as_slice() else {
                    return Err(self.refuse(ReconstructionRefusal::HistoryShape(
                        EffectError::EffectProvenanceMismatch(format!(
                            "{} cursor {cursor:?} recorded {} outcome records",
                            kind.name(),
                            records.len()
                        )),
                    )));
                };
                if record.descriptor_hash != descriptor_hash {
                    return Err(self.refuse_descriptor(
                        &cursor,
                        &descriptor_hash,
                        &record.descriptor_hash,
                        Some(Box::new(super::DescriptorDrift::between(
                            &descriptor,
                            &record.descriptor,
                            super::DriftBinding::Named,
                        ))),
                    ));
                }
                let output_result = self.recorded_outcome(decode_effect_outcome(&record.outcome));
                let output = match output_result {
                    Ok(output) => output,
                    Err(err @ EffectError::RecordedFailure { .. }) => {
                        let materialization =
                            self.history_shape(effect_record_group_materialization(&records))?;
                        self.append_replayed_records(
                            cursor,
                            descriptor_hash,
                            descriptor,
                            materialization,
                        )
                        .await?;
                        return Err(err);
                    }
                    Err(err) => return Err(err),
                };
                let materialization =
                    self.history_shape(effect_record_group_materialization(&records))?;
                self.append_replayed_records(cursor, descriptor_hash, descriptor, materialization)
                    .await?;
                return Ok(output);
            }

            if plan != ActionPlan::Live {
                if let Some(error) = self.unrecorded_effect_error(cursor.clone()) {
                    return Err(error);
                }
            }
        }
        if plan == ActionPlan::Live {
            self.cross_before_live_action().await?;
        }

        let output =
            serde_json::to_value(&value).map_err(|e| EffectError::Serialization(e.to_string()))?;
        self.append_record(
            EffectRecord {
                observation: EffectObservation::ValueCaptured {},
                cursor,
                descriptor_hash,
                descriptor,
                outcome: EffectOutcomePayload::Succeeded { output },
                origin: None,
                call: CallKind::Command,
                request: None,
            },
            RowLineage::Live,
        )
        .await?;
        if let RecordedValue::Capture(_) = kind {
            self.observe_effect_outcome(
                CAPTURE_EFFECT_TYPE,
                crate::stages::observer::EffectObserverOutcome::Succeeded,
            );
        }
        Ok(value)
    }

    async fn perform_transactional<E>(
        &mut self,
        effect: E,
        prepared: PreparedLiveEffect,
    ) -> Result<E::Outcome, EffectError>
    where
        E: Effect,
    {
        let PreparedLiveEffect {
            identity,
            cursor,
            descriptor_hash,
            descriptor,
            binding_context: mut effect_ctx,
            ..
        } = prepared;
        let output_ordinal = match E::OutcomeSemantics::KIND {
            EffectOutcomeKind::DomainFacts => Some(self.reserve_output_ordinal()?),
            EffectOutcomeKind::RecordedReply => None,
        };
        let commit: EffectCommitHandle<E::Outcome, E::OutcomeSemantics> =
            EffectCommitHandle::new(EffectCommitHandleParams {
                writer_id: self.ctx.stage.writer_id,
                data_journal: self.ctx.stage.data_journal.clone(),
                flow_context: self.ctx.stage.flow_context.clone(),
                instrumentation: self.ctx.stage.instrumentation.clone(),
                heartbeat_state: self.ctx.stage.heartbeat_state.clone(),
                output_contract: self.ctx.stage.output_contract.clone(),
                backpressure_writer: self.ctx.backpressure_writer.clone(),
                parent: self.ctx.parent.clone(),
                cursor: cursor.clone(),
                descriptor_hash: descriptor_hash.clone(),
                descriptor: descriptor.clone(),
                output_ordinal,
                lineage: self.ctx.stage.lineage,
                defer_persistence: self.ctx.effect_boundary.is_some(),
            });
        let commit_observer = commit.clone();
        effect_ctx.transaction = Some(Arc::new(commit));

        let Some(boundary) = self.ctx.effect_boundary.clone() else {
            // The port commits its outcome through the handle. Its returned value is
            // intentionally not used as the live result: the committed record is the single
            // source of truth, so a live run decodes the same journaled outcome a replay
            // would, and a port that commits one outcome but returns another cannot make
            // live output diverge from replay output (FLOWIP-120a).
            let lifecycle = PhysicalCallLifecycle::without_policy(self.call_holds(E::EFFECT_TYPE));
            lifecycle.mark_started();
            let port_result = effect.execute(&mut effect_ctx).await.map(|_| ());
            let outcome = commit_observer.settled_outcome();
            lifecycle.mark_completed(transactional_call_outcome(&port_result, outcome.as_ref()));
            let result = self.settle_transactional::<E>(output_ordinal, port_result, outcome);
            self.observe_effect_result(E::EFFECT_TYPE, &result);
            return result;
        };

        // FLOWIP-120c H5: transactional effects route through the boundary.
        // Admission runs before `execute`, observation after
        // `settled_outcome()`; rejection-only in v1, no fallback synthesis.
        let settle_slot: TransactionalSettleSlot<E::Outcome> = Arc::new(Mutex::new(None));
        let operation = {
            let slot = settle_slot.clone();
            let observer = commit_observer.clone();
            SingleUseEffectOperation::new_with_lifecycle(move |lifecycle| {
                async move {
                    *slot.lock().unwrap_or_else(|p| p.into_inner()) = None;
                    lifecycle.mark_started();
                    let port_result = effect.execute(&mut effect_ctx).await.map(|_| ());
                    let outcome = observer.settled_outcome();
                    lifecycle
                        .mark_completed(transactional_call_outcome(&port_result, outcome.as_ref()));
                    // The boundary observes a faithful classification of how the
                    // operation ended; the precise error the caller sees is settled
                    // from the slot, never from this observation result.
                    let observation = match (&port_result, &outcome) {
                        (
                            _,
                            Some(PreparedEffectOutcome::Success {
                                observation_events, ..
                            }),
                        ) => Ok(observation_events.clone()),
                        (_, Some(PreparedEffectOutcome::Failure { outcome, .. })) => {
                            Err(match recorded_failure_from_outcome::<E::Outcome>(outcome) {
                                Err(err) => err,
                                Ok(_) => EffectError::EffectProvenanceMismatch(
                                    "expected recorded effect failure".to_string(),
                                ),
                            })
                        }
                        (Err(err), None) => Err(err.clone()),
                        (Ok(()), None) => Err(EffectError::TransactionalCommitMissing {
                            effect_type: E::EFFECT_TYPE.to_string(),
                        }),
                    };
                    *slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) =
                        Some((port_result, outcome));
                    observation
                }
            })
            .with_input_holds(self.call_holds(E::EFFECT_TYPE))
        };
        let expected_provenance = operation.provenance();

        let report = boundary
            .around_single_use_effect(&identity, self.ctx.parent.view(), operation)
            .await;
        let (outcome, control_events) = match report.into_parts(&expected_provenance) {
            Ok(parts) => parts,
            Err(err) => {
                // A report for another capability has no authority over this
                // invocation, including no authority to inject control
                // events. If this operation nevertheless reached its settle
                // slot, the committed outcome remains terminal and must win;
                // an already-committed transaction cannot be reclassified by
                // a boundary contract violation.
                let settled = settle_slot
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .take();
                if let Some((port_result, outcome)) = settled {
                    if let Some(prepared) = outcome.as_ref() {
                        self.commit_deferred_transactional_outcome(
                            &cursor,
                            prepared,
                            Vec::new(),
                            &self.recovery_unit(&EffectType::from(E::EFFECT_TYPE)),
                        )
                        .await?;
                    }
                    let result =
                        self.settle_transactional::<E>(output_ordinal, port_result, outcome);
                    self.observe_effect_result(E::EFFECT_TYPE, &result);
                    return result;
                }

                // No transaction ran. Record the fail-closed provenance error
                // under this cursor so strict replay reproduces the rejection.
                if let Some(output_ordinal) = output_ordinal {
                    self.restore_output_ordinal(output_ordinal);
                }
                self.append_failed_record(
                    cursor,
                    descriptor_hash,
                    descriptor,
                    EffectObservation::ExecutionRejected {},
                    &err,
                )
                .await?;
                let result: Result<E::Outcome, EffectError> = Err(err);
                self.observe_effect_result(E::EFFECT_TYPE, &result);
                return result;
            }
        };
        match outcome {
            SingleUseEffectBoundaryOutcome::Executed(_execution) => {
                let (port_result, outcome) = settle_slot
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .take()
                    .ok_or_else(|| {
                        EffectError::Execution(
                            "transactional boundary reported execution without a settled outcome"
                                .to_string(),
                        )
                    })?;
                let Some(prepared) = outcome.as_ref() else {
                    if let Some(output_ordinal) = output_ordinal {
                        self.restore_output_ordinal(output_ordinal);
                    }
                    let observed_return = if port_result.is_ok() {
                        EffectPortReturn::Succeeded
                    } else {
                        EffectPortReturn::Failed
                    };
                    let err = match port_result {
                        Err(err) => err,
                        Ok(()) => EffectError::TransactionalCommitMissing {
                            effect_type: E::EFFECT_TYPE.to_string(),
                        },
                    };
                    self.append_failed_record_with_control_events(
                        cursor,
                        descriptor_hash,
                        descriptor,
                        EffectObservation::ExecutionUnresolved {
                            reason: EffectUnresolvedReason::MissingTransactionalSettlement {
                                port_return: observed_return,
                            },
                            external_completion: ExternalCompletion::Unknown,
                        },
                        &err,
                        control_events,
                    )
                    .await?;
                    let result: Result<E::Outcome, EffectError> = Err(err);
                    self.observe_effect_result(E::EFFECT_TYPE, &result);
                    return result;
                };
                self.commit_deferred_transactional_outcome(
                    &cursor,
                    prepared,
                    control_events,
                    &self.recovery_unit(&EffectType::from(E::EFFECT_TYPE)),
                )
                .await?;
                let result = self.settle_transactional::<E>(output_ordinal, port_result, outcome);
                self.observe_effect_result(E::EFFECT_TYPE, &result);
                result
            }
            SingleUseEffectBoundaryOutcome::Aborted(reason) => {
                if let Some(output_ordinal) = output_ordinal {
                    self.restore_output_ordinal(output_ordinal);
                }
                let result = self
                    .record_boundary_abort_with_control_events(
                        cursor,
                        descriptor_hash,
                        descriptor,
                        reason,
                        control_events,
                    )
                    .await;
                self.observe_effect_result(E::EFFECT_TYPE, &result);
                result
            }
        }
    }

    async fn commit_deferred_transactional_outcome<T>(
        &mut self,
        cursor: &EffectCursor,
        outcome: &PreparedEffectOutcome<T>,
        control_events: Vec<ChainEvent>,
        unit: &ControlSurface,
    ) -> Result<(), EffectError>
    where
        T: Clone + Send + Sync + 'static,
    {
        let entries = match outcome {
            PreparedEffectOutcome::Success {
                kind,
                events,
                persisted,
                ..
            } => {
                if *persisted {
                    if control_events.is_empty() {
                        return Ok(());
                    }
                    return Err(EffectError::Execution(
                        "transactional outcome was persisted before terminal control evidence"
                            .to_string(),
                    ));
                }
                events
                    .iter()
                    .cloned()
                    .map(|event| AtomicCommitEntry {
                        event,
                        options: match kind {
                            EffectOutcomeKind::DomainFacts => CommitOptions {
                                count_output: true,
                                validate_output_contract: true,
                            },
                            EffectOutcomeKind::RecordedReply => CommitOptions::default(),
                        },
                        intent: match kind {
                            EffectOutcomeKind::DomainFacts => StageAppendIntent::NormalStageData,
                            EffectOutcomeKind::RecordedReply => StageAppendIntent::NonDataStageFact,
                        },
                    })
                    .collect()
            }
            PreparedEffectOutcome::Failure {
                event, persisted, ..
            } => {
                if *persisted {
                    if control_events.is_empty() {
                        return Ok(());
                    }
                    return Err(EffectError::Execution(
                        "transactional failure was persisted before terminal control evidence"
                            .to_string(),
                    ));
                }
                vec![AtomicCommitEntry {
                    event: event.as_ref().clone(),
                    options: CommitOptions::default(),
                    intent: StageAppendIntent::NonDataStageFact,
                }]
            }
        };
        self.commit_terminal_group(cursor, entries, control_events, RowLineage::Live, unit)
            .await
    }

    /// Settle a transactional attempt from the committed record, the single
    /// source of truth (FLOWIP-120a).
    fn settle_transactional<E>(
        &mut self,
        output_ordinal: Option<EffectOutputOrdinal>,
        port_result: Result<(), EffectError>,
        outcome: Option<PreparedEffectOutcome<E::Outcome>>,
    ) -> Result<E::Outcome, EffectError>
    where
        E: Effect,
    {
        let Some(outcome) = outcome else {
            // No commit through the handle. Surface the port's own error if it produced
            // one, otherwise the contract-violation error.
            if let Some(output_ordinal) = output_ordinal {
                self.restore_output_ordinal(output_ordinal);
            }
            return Err(match port_result {
                Err(err) => err,
                Ok(()) => EffectError::TransactionalCommitMissing {
                    effect_type: E::EFFECT_TYPE.to_string(),
                },
            });
        };

        match outcome {
            PreparedEffectOutcome::Success {
                output,
                kind,
                public_fact_count,
                events,
                ..
            } => {
                match (kind, output_ordinal) {
                    (EffectOutcomeKind::DomainFacts, Some(output_ordinal)) => {
                        self.advance_output_ordinals_after_reserved_base(
                            output_ordinal,
                            public_fact_count,
                        )?;
                        self.committed_facts.extend(events);
                    }
                    (EffectOutcomeKind::RecordedReply, None) => {}
                    (EffectOutcomeKind::DomainFacts, None) => {
                        return Err(EffectError::Execution(
                            "domain-fact transactional success has no output ordinal".to_string(),
                        ));
                    }
                    (EffectOutcomeKind::RecordedReply, Some(_)) => {
                        return Err(EffectError::Execution(
                            "recorded-reply transactional success reserved an output ordinal"
                                .to_string(),
                        ));
                    }
                }
                Ok(output)
            }
            PreparedEffectOutcome::Failure { outcome, .. } => {
                if let Some(output_ordinal) = output_ordinal {
                    self.restore_output_ordinal(output_ordinal);
                }
                recorded_failure_from_outcome(&outcome)
            }
        }
    }

    /// Roll back a single-slot output reservation nothing consumed.
    ///
    /// Failure records key off the effect cursor, not output ordinals, so a
    /// transactional attempt that committed no facts must not leave a live
    /// ordinal gap: replay's record-driven paths never reserve this slot, and
    /// a handler `emit` after this effect would otherwise compute a different
    /// deterministic identity live than under reconstruction.
    fn restore_output_ordinal(&mut self, reserved_base: EffectOutputOrdinal) {
        if let Some(reserved_next) = reserved_base.checked_add(1) {
            if self.next_output_ordinal == reserved_next {
                self.next_output_ordinal = reserved_base;
            }
        }
    }

    fn binding_fault_for_error<E: Effect>(
        &self,
        declaration: &EffectDeclaration,
        error: &EffectError,
    ) -> Option<BindingAuthorityFault> {
        if let EffectError::BindingAuthority { fault } = error {
            return Some(fault.clone());
        }

        let stage = self.ctx.stage.stage_key.as_str();
        match error {
            EffectError::EffectTargetInvariantViolation { slot } => {
                let slot = declaration.binding().declared_slot_label(slot.as_str())?;
                Some(BindingAuthorityFault::target_invariant_violation(
                    E::EFFECT_TYPE,
                    stage,
                    slot,
                    false,
                ))
            }
            EffectError::RecordedFailure {
                detail: Some(detail),
                ..
            } => match detail.as_ref() {
                EffectFailureDetail::PortBindingInvariantViolation { port, .. } => {
                    let slot = declaration.binding().declared_slot_label(port)?;
                    Some(BindingAuthorityFault::target_invariant_violation(
                        E::EFFECT_TYPE,
                        stage,
                        slot,
                        true,
                    ))
                }
                EffectFailureDetail::SourceRead(_) => None,
            },
            _ => None,
        }
    }

    fn port_views(
        &self,
        declaration: &EffectDeclaration,
    ) -> Result<super::ports::EffectPortViews, EffectError> {
        let binding = declaration.binding();
        self.ctx
            .stage
            .effect_ports
            .scoped_view(binding.registration, binding.slots())
            .map_err(|error| {
                let fault = match error {
                    super::ports::EffectPortViewBuildError::MissingRegistration => {
                        BindingAuthorityFault::registration_missing(
                            declaration.effect_type(),
                            &self.ctx.stage.stage_key,
                        )
                    }
                    super::ports::EffectPortViewBuildError::Resolver { slot, .. } => {
                        BindingAuthorityFault::resolution_failed(
                            declaration.effect_type(),
                            &self.ctx.stage.stage_key,
                            slot,
                        )
                    }
                };
                EffectError::BindingAuthority { fault }
            })
    }

    fn live_effect_contexts(
        &self,
        declaration: &EffectDeclaration,
        cursor: &EffectCursor,
    ) -> Result<(EffectPortMetadataContext, EffectContext), EffectError> {
        let views = self.port_views(declaration)?;
        let metadata_context = EffectPortMetadataContext {
            metadata: views.metadata,
        };
        let answers =
            self.ctx
                .stage
                .effect_history
                .clone()
                .map(|history| super::context::RecordedAnswers {
                    history,
                    effect_type: declaration.effect_type(),
                    cursor: cursor.clone(),
                });
        let binding_context = EffectContext {
            recorder: self
                .ctx
                .stage
                .instrumentation
                .as_ref()
                .map(|i| i.observation_recorder()),
            is_replaying: false,
            flow_id: self.ctx.stage.flow_id,
            stage_key: self.ctx.stage.stage_key.clone(),
            input_seq: self.ctx.input_seq,
            ports: views.ports,
            transaction: None,
            answers,
        };
        Ok((metadata_context, binding_context))
    }

    pub(crate) fn input_holds(&self) -> InputHolds {
        self.ctx.stage.input_holds.clone()
    }

    fn call_holds(&self, effect_type: &str) -> InputHolds {
        let holds = self.input_holds();
        match &self.ctx.stage.instrumentation {
            Some(instrumentation) => holds.counted(instrumentation, effect_type),
            None => holds,
        }
    }

    fn effect_recovery(
        &self,
        cursor: &EffectCursor,
        committed_waits: u32,
        effect_type: &'static str,
    ) -> (InputHolds, EffectProgress) {
        let unit = self.recovery_unit(&EffectType::from(effect_type));
        let holds = self.call_holds(effect_type);
        let progress = EffectProgress::journal(ProgressJournal {
            unit,
            cursor: cursor.clone(),
            committed_waits: std::sync::atomic::AtomicU32::new(committed_waits),
            data_journal: self.ctx.stage.data_journal.clone(),
            flow_context: self.ctx.stage.flow_context.clone(),
            instrumentation: self.ctx.stage.instrumentation.clone(),
            heartbeat_state: self.ctx.stage.heartbeat_state.clone(),
            backpressure_writer: self.ctx.backpressure_writer.clone(),
            parent: self.ctx.parent.clone(),
            causal: self.causal.clone(),
            coordinator: self
                .ctx
                .stage
                .runtime_execution
                .effect_cursor_coordinator()
                .clone(),
        });
        (holds, progress)
    }

    async fn append_record(
        &mut self,
        record: EffectRecord,
        lineage: RowLineage<'_>,
    ) -> Result<(), EffectError> {
        let query_attempt = record.is_query().then(|| match lineage {
            RowLineage::Live => self.record_attempt(),
            RowLineage::Reproduced(_) => self
                .ctx
                .stage
                .effect_history
                .as_ref()
                .and_then(|history| history.terminal_attempt(&record.cursor)),
        });
        let mut event = build_effect_record_event(
            self.ctx.stage.writer_id,
            &self.ctx.parent,
            record,
            self.ctx.stage.lineage,
        )?;
        if let Some(attempt) = query_attempt {
            if let Some(provenance) = event.effect_provenance.as_mut() {
                provenance.attempt = attempt;
            }
        }
        self.stamp_idempotency_key(&mut event);
        self.mark_lineage(&mut event, lineage);
        if let Some(buffer) = &self.sink_outcomes {
            buffer
                .lock()
                .expect("sink outcome buffer")
                .push(AtomicCommitEntry {
                    event,
                    options: CommitOptions::default(),
                    intent: StageAppendIntent::NonDataStageFact,
                });
            return Ok(());
        }
        let committed = crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            append_effect_record(
                &self.ctx.stage.data_journal,
                self.ctx.stage.flow_context.as_ref(),
                event,
                &self.ctx.parent,
                &self.ctx.backpressure_writer,
                lineage.scope(),
            ),
        )
        .await?;
        if query_attempt.is_some() {
            self.answer = Some(committed.into());
        }
        Ok(())
    }

    async fn append_success(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        success: PreparedEffectSuccess,
        origin: Option<EffectFactOrigin>,
    ) -> Result<(), EffectError> {
        match success {
            PreparedEffectSuccess::DomainFacts(facts) => {
                self.append_success_facts(
                    cursor,
                    descriptor_hash,
                    descriptor,
                    facts,
                    origin,
                    RowLineage::Live,
                )
                .await
            }
            PreparedEffectSuccess::RecordedReply(output) => {
                self.append_record(
                    EffectRecord {
                        observation: EffectObservation::returned_success(),
                        cursor,
                        descriptor_hash,
                        descriptor,
                        outcome: EffectOutcomePayload::Succeeded { output },
                        origin: None,
                        call: self.call_kind(),
                        request: self.query_request.clone(),
                    },
                    RowLineage::Live,
                )
                .await
            }
        }
    }

    async fn append_success_with_control_events(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        success: PreparedEffectSuccess,
        origin: Option<EffectFactOrigin>,
        control_events: Vec<ChainEvent>,
    ) -> Result<(), EffectError> {
        let unit = self.recovery_unit(&descriptor.effect_type);
        match success {
            PreparedEffectSuccess::DomainFacts(facts) => {
                self.append_success_facts_with_control_events(
                    cursor,
                    descriptor_hash,
                    descriptor,
                    facts,
                    origin,
                    control_events,
                )
                .await
            }
            PreparedEffectSuccess::RecordedReply(output) => {
                let record = EffectRecord {
                    observation: EffectObservation::returned_success(),
                    cursor: cursor.clone(),
                    descriptor_hash,
                    descriptor,
                    outcome: EffectOutcomePayload::Succeeded { output },
                    origin: None,
                    call: self.call_kind(),
                    request: self.query_request.clone(),
                };
                let mut event = build_effect_record_event(
                    self.ctx.stage.writer_id,
                    &self.ctx.parent,
                    record,
                    self.ctx.stage.lineage,
                )?;
                self.stamp_idempotency_key(&mut event);
                self.commit_terminal_group(
                    &cursor,
                    vec![AtomicCommitEntry {
                        event,
                        options: CommitOptions::default(),
                        intent: StageAppendIntent::NonDataStageFact,
                    }],
                    control_events,
                    RowLineage::Live,
                    &unit,
                )
                .await
            }
        }
    }

    async fn append_success_facts(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        facts: Vec<TypedFact>,
        origin: Option<EffectFactOrigin>,
        lineage: RowLineage<'_>,
    ) -> Result<(), EffectError> {
        if facts.is_empty() {
            return Err(EffectError::Execution(
                "effect success output must author at least one fact".to_string(),
            ));
        }
        let routed_fact_count = self.count_routed_facts(&facts);
        self.ensure_routed_fanout_capacity(routed_fact_count)?;
        let output_ordinal = self.reserve_output_ordinals(facts.len())?;
        let mut events = build_domain_effect_success_facts(
            EffectFactAuthoring {
                writer_id: self.ctx.stage.writer_id,
                parent: &self.ctx.parent,
                lineage: self.ctx.stage.lineage,
                cursor,
                descriptor_hash,
                descriptor,
            },
            facts,
            output_ordinal,
            origin,
        )?;
        for event in &mut events {
            self.stamp_idempotency_key(event);
            if matches!(lineage, RowLineage::Reproduced(_)) {
                self.restore_recorded_fact(event);
            }
            self.mark_lineage(event, lineage);
        }
        let committed_events = crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            append_domain_effect_success_facts(
                &OutputCommitter {
                    data_journal: &self.ctx.stage.data_journal,
                    flow_context: self.ctx.stage.flow_context.as_ref(),
                    instrumentation: self.ctx.stage.instrumentation.as_ref(),
                    heartbeat_state: self.ctx.stage.heartbeat_state.as_ref(),
                    output_contract: Some(&self.ctx.stage.output_contract),
                    backpressure_writer: Some(&self.ctx.backpressure_writer),
                    observer_scope: lineage.scope(),
                    recovery_unit: None,
                },
                &self.ctx.parent,
                events,
            ),
        )
        .await?;
        self.routed_output_fact_count = self
            .routed_output_fact_count
            .checked_add(routed_fact_count)
            .ok_or_else(|| EffectError::Execution("routed output fanout overflow".to_string()))?;
        self.committed_facts.extend(committed_events);
        Ok(())
    }

    async fn append_success_facts_with_control_events(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        facts: Vec<TypedFact>,
        origin: Option<EffectFactOrigin>,
        control_events: Vec<ChainEvent>,
    ) -> Result<(), EffectError> {
        let unit = self.recovery_unit(&descriptor.effect_type);
        if facts.is_empty() {
            return Err(EffectError::Execution(
                "effect success output must author at least one fact".to_string(),
            ));
        }
        let routed_fact_count = self.count_routed_facts(&facts);
        self.ensure_routed_fanout_capacity(routed_fact_count)?;
        let output_ordinal = self.reserve_output_ordinals(facts.len())?;
        let mut committed_events = build_domain_effect_success_facts(
            EffectFactAuthoring {
                writer_id: self.ctx.stage.writer_id,
                parent: &self.ctx.parent,
                lineage: self.ctx.stage.lineage,
                cursor: cursor.clone(),
                descriptor_hash,
                descriptor,
            },
            facts,
            output_ordinal,
            origin,
        )?;
        for event in &mut committed_events {
            self.stamp_idempotency_key(event);
        }
        let outcome_entries = committed_events
            .iter()
            .cloned()
            .map(|event| AtomicCommitEntry {
                event,
                options: CommitOptions {
                    count_output: true,
                    validate_output_contract: true,
                },
                intent: StageAppendIntent::NormalStageData,
            })
            .collect();
        self.commit_terminal_group(
            &cursor,
            outcome_entries,
            control_events,
            RowLineage::Live,
            &unit,
        )
        .await?;
        self.routed_output_fact_count = self
            .routed_output_fact_count
            .checked_add(routed_fact_count)
            .ok_or_else(|| EffectError::Execution("routed output fanout overflow".to_string()))?;
        self.committed_facts.extend(committed_events);
        Ok(())
    }

    async fn commit_terminal_group(
        &mut self,
        cursor: &EffectCursor,
        outcome_entries: Vec<AtomicCommitEntry>,
        control_events: Vec<ChainEvent>,
        lineage: RowLineage<'_>,
        unit: &ControlSurface,
    ) -> Result<(), EffectError> {
        let mut entries: Vec<AtomicCommitEntry> = control_events
            .into_iter()
            .map(|event| AtomicCommitEntry {
                event,
                options: CommitOptions::default(),
                intent: StageAppendIntent::FrameworkObservability,
            })
            .collect();
        entries.extend(outcome_entries);
        for entry in &mut entries {
            self.mark_lineage(&mut entry.event, lineage);
        }
        if let Some(buffer) = &self.sink_outcomes {
            buffer.lock().expect("sink outcome buffer").extend(entries);
            return Ok(());
        }
        let group_id = effect_outcome_group_id(cursor);
        let committer = OutputCommitter {
            data_journal: &self.ctx.stage.data_journal,
            flow_context: self.ctx.stage.flow_context.as_ref(),

            instrumentation: self.ctx.stage.instrumentation.as_ref(),
            heartbeat_state: self.ctx.stage.heartbeat_state.as_ref(),
            output_contract: Some(&self.ctx.stage.output_contract),
            backpressure_writer: Some(&self.ctx.backpressure_writer),
            observer_scope: lineage.scope(),
            recovery_unit: Some(unit),
        };
        match crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            committer.commit_atomic_group(group_id.as_str(), entries, Some(&self.ctx.parent)),
        )
        .await
        {
            Ok(committed) => {
                if let Some(answer) = committed.into_iter().find(|record| {
                    matches!(
                        &record.payload,
                        ChainPayload::Execution(
                            obzenflow_core::event::payloads::execution_payload::ExecutionPayload::EffectRecord(effect)
                        ) if effect.is_query()
                    )
                }) {
                    self.answer = Some(answer.into());
                }
                Ok(())
            }
            Err(error) => {
                self.ctx
                    .stage
                    .runtime_execution
                    .effect_cursor_coordinator()
                    .poison(cursor.clone());
                Err(EffectError::Journal(error.to_string()))
            }
        }
    }

    async fn commit_escape_control_group(
        &self,
        cursor: &EffectCursor,
        attempt: EffectAttemptOrdinal,
        control_events: Vec<ChainEvent>,
        observer_scope: obzenflow_core::MiddlewareExecutionScope,
        lineage: RowLineage<'_>,
        unit: &ControlSurface,
    ) -> Result<(), EffectError> {
        if control_events.is_empty() {
            return Ok(());
        }
        if control_events.iter().any(ChainEvent::consumes_data_credit) {
            return Err(EffectError::EffectProvenanceMismatch(format!(
                "escape-control batch for cursor {cursor:?} attempt {attempt} contains Data"
            )));
        }
        let entries = control_events
            .into_iter()
            .map(|mut event| {
                self.mark_lineage(&mut event, lineage);
                AtomicCommitEntry {
                    event,
                    options: CommitOptions::default(),
                    intent: StageAppendIntent::FrameworkObservability,
                }
            })
            .collect();
        let group_id = effect_escape_controls_group_id(cursor, attempt);
        let committer = OutputCommitter {
            data_journal: &self.ctx.stage.data_journal,
            flow_context: self.ctx.stage.flow_context.as_ref(),

            instrumentation: self.ctx.stage.instrumentation.as_ref(),
            heartbeat_state: self.ctx.stage.heartbeat_state.as_ref(),
            output_contract: None,
            backpressure_writer: Some(&self.ctx.backpressure_writer),
            observer_scope,
            recovery_unit: Some(unit),
        };
        if let Err(error) = crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            committer.commit_atomic_group(group_id.as_str(), entries, Some(&self.ctx.parent)),
        )
        .await
        {
            self.ctx
                .stage
                .runtime_execution
                .effect_cursor_coordinator()
                .poison(cursor.clone());
            return Err(EffectError::Journal(error.to_string()));
        }
        Ok(())
    }

    async fn commit_replayed_progress_group(
        &mut self,
        cursor: &EffectCursor,
        wait: u32,
        rows: Vec<ChainEvent>,
        history: &EffectCursorHistory,
        unit: &ControlSurface,
    ) -> Result<(), EffectError> {
        let group_id = effect_recovery_progress_group_id(cursor, wait);
        if rows.iter().any(|event| {
            event.consumes_data_credit()
                && !super::history::is_query_attempt(Some(group_id.as_str()), &event.payload)
        }) {
            return Err(self.refuse(ReconstructionRefusal::HistoryShape(
                EffectError::EffectProvenanceMismatch(format!(
                    "recovery progress for cursor {cursor:?} contains Data"
                )),
            )));
        }
        let query_attempt = rows
            .iter()
            .find(|event| super::history::is_query_attempt(Some(group_id.as_str()), &event.payload))
            .and_then(|event| event.effect_provenance.as_ref())
            .and_then(|provenance| provenance.attempt);
        if let Some(attempt) = query_attempt {
            self.reauthor_recorded_crossing(super::ActionRow::Effect {
                cursor: cursor.clone(),
                attempt: Some(attempt),
            })
            .await?;
        }
        let entries = rows
            .into_iter()
            .map(|mut event| {
                self.mark_lineage(&mut event, RowLineage::Reproduced(Some(history)));
                let intent = if event.consumes_data_credit() {
                    StageAppendIntent::NonDataStageFact
                } else {
                    StageAppendIntent::FrameworkObservability
                };
                AtomicCommitEntry {
                    event,
                    options: CommitOptions::default(),
                    intent,
                }
            })
            .collect();
        let committer = OutputCommitter {
            data_journal: &self.ctx.stage.data_journal,
            flow_context: self.ctx.stage.flow_context.as_ref(),
            instrumentation: self.ctx.stage.instrumentation.as_ref(),
            heartbeat_state: self.ctx.stage.heartbeat_state.as_ref(),
            output_contract: None,
            backpressure_writer: Some(&self.ctx.backpressure_writer),
            observer_scope: MiddlewareExecutionScope::StrictReplayHandler,
            recovery_unit: Some(unit),
        };
        if let Err(error) = crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            committer.commit_atomic_group(group_id.as_str(), entries, Some(&self.ctx.parent)),
        )
        .await
        {
            self.ctx
                .stage
                .runtime_execution
                .effect_cursor_coordinator()
                .poison(cursor.clone());
            return Err(EffectError::Journal(error.to_string()));
        }
        Ok(())
    }

    async fn append_replayed_prefix(
        &mut self,
        cursor: &EffectCursor,
        history: &EffectCursorHistory,
        descriptor: EffectDescriptor,
    ) -> Result<(), EffectError> {
        let unit = self.recovery_unit(&descriptor.effect_type);
        for started in &history.attempts {
            let mut event = build_effect_attempt_started_event(
                self.ctx.stage.writer_id,
                &self.ctx.parent,
                started.clone(),
                descriptor.clone(),
                self.ctx.stage.lineage,
            )?;
            let archived = self.history_shape(
                history.attempt_events.get(&started.attempt).ok_or_else(|| {
                    EffectError::EffectProvenanceMismatch(format!(
                        "effect cursor {cursor:?} Start({}) lacks its archived event identity",
                        started.attempt
                    ))
                }),
            )?;
            self.history_shape(restore_archived_effect_identity(&mut event, archived))?;
            self.reauthor_recorded_crossing(super::ActionRow::Effect {
                cursor: cursor.clone(),
                attempt: Some(started.attempt),
            })
            .await?;
            self.mark_lineage(&mut event, RowLineage::Reproduced(Some(history)));
            self.commit_framework_event(event, RowLineage::Reproduced(Some(history)))
                .await?;
            if let Some(control_events) = history.escape_control_batches.get(&started.attempt) {
                self.commit_escape_control_group(
                    cursor,
                    started.attempt,
                    control_events.to_vec(),
                    MiddlewareExecutionScope::StrictReplayHandler,
                    RowLineage::Reproduced(Some(history)),
                    &unit,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn append_replayed_history(
        &mut self,
        history: &EffectCursorHistory,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        materialization: EffectRecordMaterialization,
    ) -> Result<(), EffectError> {
        let unit = self.recovery_unit(&descriptor.effect_type);
        self.append_replayed_prefix(&cursor, history, descriptor.clone())
            .await?;
        for (wait, rows) in &history.progress_batches {
            self.commit_replayed_progress_group(&cursor, *wait, rows.clone(), history, &unit)
                .await?;
        }

        let mut terminal_control_events = Vec::new();
        for event in &history.terminal_group_events {
            if EffectRecoveryAbandoned::matches_event_type(&event.event_type()) {
                continue;
            }
            if self
                .history_shape(effect_record_from_event(event))?
                .is_some()
            {
                continue;
            }
            if event.consumes_data_credit() {
                return Err(self.refuse(ReconstructionRefusal::HistoryShape(
                    EffectError::EffectProvenanceMismatch(format!(
                        "terminal control evidence for cursor {cursor:?} contains unrecognized Data"
                    )),
                )));
            }
            terminal_control_events.push(event.clone());
        }

        let terminal_attempt = history.terminal_attempt.flatten();
        let mut entries = Vec::new();
        let mut committed_domain_events = Vec::new();
        let mut routed_fact_count = 0_usize;
        match materialization {
            EffectRecordMaterialization::DomainFacts {
                facts,
                origin: recorded_origin,
            } => {
                routed_fact_count = self.count_routed_facts(&facts);
                self.ensure_routed_fanout_capacity(routed_fact_count)?;
                let output_ordinal = self.reserve_output_ordinals(facts.len())?;
                let mut events = build_domain_effect_success_facts(
                    EffectFactAuthoring {
                        writer_id: self.ctx.stage.writer_id,
                        parent: &self.ctx.parent,
                        lineage: self.ctx.stage.lineage,
                        cursor: cursor.clone(),
                        descriptor_hash,
                        descriptor: descriptor.clone(),
                    },
                    facts,
                    output_ordinal,
                    recorded_origin.or(Some(EffectFactOrigin::Effect)),
                )?;
                for event in &mut events {
                    event
                        .effect_provenance
                        .as_mut()
                        .ok_or_else(|| {
                            EffectError::EffectProvenanceMismatch(
                                "replayed effect fact is missing effect provenance".to_string(),
                            )
                        })?
                        .attempt = terminal_attempt;
                    self.history_shape(restore_archived_terminal_identity(event, history))?;
                }
                entries.extend(events.iter().cloned().map(|event| AtomicCommitEntry {
                    event,
                    options: CommitOptions {
                        count_output: true,
                        validate_output_contract: true,
                    },
                    intent: StageAppendIntent::NormalStageData,
                }));
                committed_domain_events = events;
            }
            EffectRecordMaterialization::FrameworkRecords(records) => {
                for record in records {
                    let mut event = build_effect_record_event(
                        self.ctx.stage.writer_id,
                        &self.ctx.parent,
                        record,
                        self.ctx.stage.lineage,
                    )?;
                    event
                        .effect_provenance
                        .as_mut()
                        .ok_or_else(|| {
                            EffectError::EffectProvenanceMismatch(
                                "replayed framework record is missing effect provenance"
                                    .to_string(),
                            )
                        })?
                        .attempt = terminal_attempt;
                    self.history_shape(restore_archived_terminal_identity(&mut event, history))?;
                    entries.push(AtomicCommitEntry {
                        event,
                        options: CommitOptions::default(),
                        intent: StageAppendIntent::NonDataStageFact,
                    });
                }
            }
        }

        if let Some(abandoned) = history.abandonment.clone() {
            let mut event = build_effect_recovery_abandoned_event(
                self.ctx.stage.writer_id,
                &self.ctx.parent,
                abandoned,
                descriptor,
                self.ctx.stage.lineage,
            )?;
            self.history_shape(restore_archived_terminal_identity(&mut event, history))?;
            entries.push(AtomicCommitEntry {
                event,
                options: CommitOptions::default(),
                intent: StageAppendIntent::NonDataStageFact,
            });
        }

        self.reauthor_recorded_crossing(super::ActionRow::Effect {
            cursor: cursor.clone(),
            attempt: terminal_attempt,
        })
        .await?;
        self.commit_terminal_group(
            &cursor,
            entries,
            terminal_control_events,
            RowLineage::Reproduced(Some(history)),
            &unit,
        )
        .await?;
        self.routed_output_fact_count = self
            .routed_output_fact_count
            .checked_add(routed_fact_count)
            .ok_or_else(|| EffectError::Execution("routed output fanout overflow".to_string()))?;
        self.committed_facts.extend(committed_domain_events);
        Ok(())
    }

    async fn append_replayed_records(
        &mut self,
        cursor: EffectCursor,
        descriptor_hash: EffectDescriptorHash,
        descriptor: EffectDescriptor,
        materialization: EffectRecordMaterialization,
    ) -> Result<(), EffectError> {
        let attempt = self
            .ctx
            .stage
            .effect_history
            .as_ref()
            .and_then(|history| history.terminal_attempt(&cursor));
        self.reauthor_recorded_crossing(super::ActionRow::Effect {
            cursor: cursor.clone(),
            attempt,
        })
        .await?;
        match materialization {
            EffectRecordMaterialization::DomainFacts {
                facts,
                origin: recorded_origin,
            } => {
                // The recorded provenance wins. Older records without an
                // explicit origin came from the effect itself.
                let origin = recorded_origin.or(Some(EffectFactOrigin::Effect));
                self.append_success_facts(
                    cursor,
                    descriptor_hash,
                    descriptor,
                    facts,
                    origin,
                    RowLineage::Reproduced(None),
                )
                .await
            }
            EffectRecordMaterialization::FrameworkRecords(records) => {
                for record in records {
                    self.append_record(record, RowLineage::Reproduced(None))
                        .await?;
                }
                Ok(())
            }
        }
    }
}
