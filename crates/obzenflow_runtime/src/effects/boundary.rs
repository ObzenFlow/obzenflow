// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::recovery::CallMark;
use super::*;
use obzenflow_core::event::observability::ObservationRecorder;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// The declaration and ordered calls carried by one physical dependency operation.
#[derive(Debug, Clone)]
pub struct EffectIdentity {
    pub effect_type: &'static str,
    pub guarantee: EffectGuarantee,
    pub first: CallIdentity,
    /// Additional calls in a pre-admitted sink operation. A singleton sink group has an empty list.
    pub additional: Option<Vec<CallIdentity>>,
}

impl EffectIdentity {
    pub fn calls(&self) -> impl Iterator<Item = &CallIdentity> {
        std::iter::once(&self.first).chain(self.additional.iter().flatten())
    }

    pub fn member_cursors(&self) -> Vec<EffectCursor> {
        if self.additional.is_some() {
            self.calls().map(|call| call.cursor.clone()).collect()
        } else {
            Vec::new()
        }
    }
}

/// The durable identity of one invocation at a boundary.
#[derive(Debug, Clone)]
pub struct CallIdentity {
    pub cursor: EffectCursor,
    pub idempotency_key: Option<IdempotencyKey>,
}

#[doc(hidden)]
pub type SinkFinalizer = Box<dyn FnOnce(&EffectBoundaryOutcome) -> Vec<ChainEvent> + Send + Sync>;

#[doc(hidden)]
pub struct SinkPermit {
    /// Dispatch this group immediately when a half-open breaker admits a probe.
    pub closes_group: bool,
    /// Consume the admission reservation when the write starts.
    pub started: Option<Box<dyn FnOnce() + Send + Sync>>,
    /// Finalize per-request observations with the physical call's outcome.
    pub finished: Option<SinkFinalizer>,
}

#[doc(hidden)]
pub enum SinkAdmission {
    Admitted(SinkPermit),
    Refused(EffectAbortReason, Vec<ChainEvent>),
}

type EffectCall = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<Vec<ChainEvent>, EffectError>> + Send>,
>;

/// Policy-neutral outcome of the physical dependency span.
///
/// This deliberately records only whether `Effect::execute` succeeded. The
/// returned operation result may still fail later while decomposing an
/// otherwise successful outcome into facts, which is not dependency health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalCallOutcome {
    Succeeded,
    Failed,
}

/// Read-only lifecycle observation for one prepared physical call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalCallObservation {
    Prepared,
    Started {
        dependency_elapsed: Duration,
    },
    Completed {
        outcome: PhysicalCallOutcome,
        dependency_elapsed: Duration,
    },
}

#[derive(Debug)]
enum PhysicalCallState {
    Prepared,
    Started {
        at: Instant,
    },
    Completed {
        outcome: PhysicalCallOutcome,
        dependency_elapsed: Duration,
    },
}

/// `PhysicalCallReceipt` is a policy-neutral receipt for a physical effect call. All
/// clones of a receipt hold one call state.
///
/// The runtime owns the state transitions. Boundary adapters may only observe
/// them, including synchronously during cancellation-driven `Drop`.
#[derive(Debug, Clone)]
pub struct PhysicalCallReceipt(Arc<Mutex<PhysicalCallState>>);

impl PhysicalCallReceipt {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(PhysicalCallState::Prepared)))
    }

    pub fn observation(&self) -> PhysicalCallObservation {
        let state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match *state {
            PhysicalCallState::Prepared => PhysicalCallObservation::Prepared,
            PhysicalCallState::Started { at } => PhysicalCallObservation::Started {
                dependency_elapsed: at.elapsed(),
            },
            PhysicalCallState::Completed {
                outcome,
                dependency_elapsed,
            } => PhysicalCallObservation::Completed {
                outcome,
                dependency_elapsed,
            },
        }
    }
}

/// Runtime-owned lifecycle mutator paired with [`PhysicalCallReceipt`].
pub(crate) struct PhysicalCallLifecycle {
    receipt: PhysicalCallReceipt,
    holds: InputHolds,
    calling: Mutex<Option<CallMark>>,
}

impl PhysicalCallLifecycle {
    fn new(receipt: PhysicalCallReceipt, holds: InputHolds) -> Self {
        Self {
            receipt,
            holds,
            calling: Mutex::new(None),
        }
    }

    pub(super) fn without_policy(holds: InputHolds) -> Self {
        Self::new(PhysicalCallReceipt::new(), holds)
    }

    pub(crate) fn mark_started(&self) {
        let mut state = self
            .receipt
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if matches!(*state, PhysicalCallState::Prepared) {
            let mark = self.holds.mark_call();
            *state = PhysicalCallState::Started { at: Instant::now() };
            *self
                .calling
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(mark);
        }
    }

    pub(crate) fn mark_completed(&self, outcome: PhysicalCallOutcome) {
        let mut state = self
            .receipt
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let PhysicalCallState::Started { at } = *state else {
            return;
        };
        let dependency_elapsed = at.elapsed();
        *state = PhysicalCallState::Completed {
            outcome,
            dependency_elapsed,
        };
        let mark = self
            .calling
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(mark) = mark {
            mark.end(outcome, dependency_elapsed);
        }
    }
}

/// One prepared repeatable physical call and its lifecycle receipt.
///
/// Holds exclusive access to the operation through preparation and execution.
/// Dropping the call, including its in-flight execution future, releases that
/// access; cloned receipts remain observable afterwards.
pub struct PreparedRepeatableEffectCall<'operation> {
    call: EffectCall,
    receipt: PhysicalCallReceipt,
    _operation: &'operation mut RepeatableEffectOperation,
}

impl PreparedRepeatableEffectCall<'_> {
    pub fn receipt(&self) -> PhysicalCallReceipt {
        self.receipt.clone()
    }

    pub async fn execute(self) -> Result<Vec<ChainEvent>, EffectError> {
        self.call.await
    }
}

/// A policy-neutral callable for repeatable live physical effect calls.
///
/// The runtime constructs one operation per eligible non-transactional
/// logical invocation. A boundary may call it more than once, but each call
/// requires an exclusive reference, so calls belonging to one invocation
/// cannot overlap. The operation owns the effect value and creates a fresh
/// [`EffectContext`] for every call. Terminal outcome recording remains
/// outside this callable and happens only after the boundary returns.
pub struct RepeatableEffectOperation {
    call: Box<dyn FnMut(PhysicalCallLifecycle) -> EffectCall + Send>,
    input_holds: InputHolds,
    progress: EffectProgress,
}

impl RepeatableEffectOperation {
    /// Construct a repeatable physical-call operation.
    ///
    /// Framework runtimes create this around an effect and its pristine call
    /// context. The public constructor also supports trusted custom boundary
    /// implementations and boundary-focused tests.
    pub fn new<F, Fut>(mut call: F) -> Self
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Vec<ChainEvent>, EffectError>> + Send + 'static,
    {
        Self::new_with_lifecycle(move |lifecycle| {
            let future = call();
            async move {
                lifecycle.mark_started();
                let result = future.await;
                lifecycle.mark_completed(if result.is_ok() {
                    PhysicalCallOutcome::Succeeded
                } else {
                    PhysicalCallOutcome::Failed
                });
                result
            }
        })
    }

    pub(crate) fn new_with_lifecycle<F, Fut>(mut call: F) -> Self
    where
        F: FnMut(PhysicalCallLifecycle) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Vec<ChainEvent>, EffectError>> + Send + 'static,
    {
        Self {
            call: Box::new(move |lifecycle| Box::pin(call(lifecycle))),
            input_holds: InputHolds::default(),
            progress: EffectProgress::detached(),
        }
    }

    /// Renew `holds` while this call waits between attempts.
    pub fn with_input_holds(mut self, holds: InputHolds) -> Self {
        self.input_holds = holds;
        self
    }

    pub(crate) fn with_progress(mut self, progress: EffectProgress) -> Self {
        self.progress = progress;
        self
    }

    /// The holds every wait between attempts renews.
    pub fn input_holds(&self) -> InputHolds {
        self.input_holds.clone()
    }

    /// Commits the rows written before each wait between attempts.
    pub fn progress(&self) -> EffectProgress {
        self.progress.clone()
    }

    /// Prepare one physical call without polling it.
    ///
    /// The prepared call exclusively borrows this operation until it is
    /// executed or dropped. Two calls cannot be prepared together:
    ///
    /// ```compile_fail,E0499
    /// use obzenflow_runtime::effects::RepeatableEffectOperation;
    ///
    /// let mut operation = RepeatableEffectOperation::new(|| async { Ok(Vec::new()) });
    /// let first = operation.prepare();
    /// let second = operation.prepare();
    /// drop((first, second));
    /// ```
    ///
    /// Calling `execute` retains that borrow until its future completes or
    /// is dropped, so execution cannot overlap another preparation:
    ///
    /// ```compile_fail,E0499
    /// use obzenflow_runtime::effects::RepeatableEffectOperation;
    ///
    /// let mut operation = RepeatableEffectOperation::new(|| async { Ok(Vec::new()) });
    /// let executing = operation.prepare().execute();
    /// let next = operation.prepare();
    /// drop((executing, next));
    /// ```
    pub fn prepare(&mut self) -> PreparedRepeatableEffectCall<'_> {
        let receipt = PhysicalCallReceipt::new();
        let lifecycle = PhysicalCallLifecycle::new(receipt.clone(), self.input_holds.clone());
        PreparedRepeatableEffectCall {
            call: (self.call)(lifecycle),
            receipt,
            _operation: self,
        }
    }

    /// Perform one physical call.
    pub async fn execute(&mut self) -> Result<Vec<ChainEvent>, EffectError> {
        self.prepare().execute().await
    }
}

/// A policy-neutral capability for one live physical effect call.
///
/// This capability is used for transactional effects. Calling [`Self::execute`]
/// consumes it, as do the pre-execution rejection constructors. A boundary
/// therefore cannot execute a transaction and subsequently report that the
/// same operation was skipped or aborted.
pub struct SingleUseEffectOperation {
    call: Box<dyn FnOnce(PhysicalCallLifecycle) -> EffectCall + Send>,
    provenance: SingleUseEffectProvenance,
    input_holds: InputHolds,
}

/// One prepared transactional physical call and its lifecycle receipt.
///
/// Preparing consumes the single-use capability, preserving the invariant
/// that a transactional port can be polled at most once while still allowing
/// an effect boundary to observe the runtime-owned dependency span.
pub struct PreparedSingleUseEffectCall {
    call: EffectCall,
    provenance: SingleUseEffectProvenance,
    receipt: PhysicalCallReceipt,
}

impl PreparedSingleUseEffectCall {
    pub fn receipt(&self) -> PhysicalCallReceipt {
        self.receipt.clone()
    }

    pub async fn execute(self) -> SingleUseEffectExecution {
        let Self {
            call, provenance, ..
        } = self;
        SingleUseEffectExecution {
            result: call.await,
            provenance,
        }
    }
}

impl SingleUseEffectOperation {
    /// Construct a single-use physical-call operation.
    ///
    /// Only the runtime may mint this capability. Public boundary
    /// implementations receive it from [`EffectBoundary`] and can consume it,
    /// but cannot manufacture substitute operations or reports.
    #[cfg(test)]
    pub(super) fn new<F, Fut>(call: F) -> Self
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Vec<ChainEvent>, EffectError>> + Send + 'static,
    {
        Self::new_with_lifecycle(move |lifecycle| async move {
            lifecycle.mark_started();
            let result = call().await;
            lifecycle.mark_completed(if result.is_ok() {
                PhysicalCallOutcome::Succeeded
            } else {
                PhysicalCallOutcome::Failed
            });
            result
        })
    }

    pub(super) fn new_with_lifecycle<F, Fut>(call: F) -> Self
    where
        F: FnOnce(PhysicalCallLifecycle) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Vec<ChainEvent>, EffectError>> + Send + 'static,
    {
        Self {
            call: Box::new(move |lifecycle| Box::pin(call(lifecycle))),
            provenance: SingleUseEffectProvenance::new(),
            input_holds: InputHolds::default(),
        }
    }

    pub(super) fn with_input_holds(mut self, holds: InputHolds) -> Self {
        self.input_holds = holds;
        self
    }

    /// `SingleUseEffectOperation::input_holds` gives the input holds of the
    /// stage. A policy wait before the call uses them.
    pub fn input_holds(&self) -> InputHolds {
        self.input_holds.clone()
    }

    pub(super) fn provenance(&self) -> SingleUseEffectProvenance {
        self.provenance.clone()
    }

    /// Perform the physical call, consuming the operation.
    ///
    /// The returned receipt is the only way to report an executed single-use
    /// operation to the runtime.
    pub async fn execute(self) -> SingleUseEffectExecution {
        self.prepare().execute().await
    }

    /// Prepare the sole physical call without polling it.
    pub fn prepare(self) -> PreparedSingleUseEffectCall {
        let Self {
            call,
            provenance,
            input_holds,
        } = self;
        let receipt = PhysicalCallReceipt::new();
        let lifecycle = PhysicalCallLifecycle::new(receipt.clone(), input_holds);
        PreparedSingleUseEffectCall {
            call: call(lifecycle),
            provenance,
            receipt,
        }
    }

    /// Reject the operation before execution.
    pub fn abort(
        self,
        reason: EffectAbortReason,
        control_events: Vec<ChainEvent>,
    ) -> SingleUseEffectBoundaryReport {
        let Self {
            call, provenance, ..
        } = self;
        drop(call);
        SingleUseEffectBoundaryReport {
            outcome: SingleUseEffectBoundaryOutcome::Aborted(reason),
            control_events,
            provenance,
        }
    }
}

/// Runtime-held invocation brand for a single-use effect capability.
///
/// Pointer identity is compared while both `Arc`s are alive, so even reports
/// exchanged between concurrent boundary invocations cannot be mistaken for
/// reports about the supplied operation.
#[derive(Clone)]
pub(super) struct SingleUseEffectProvenance(Arc<SingleUseEffectProvenanceMarker>);

struct SingleUseEffectProvenanceMarker;

impl SingleUseEffectProvenance {
    fn new() -> Self {
        Self(Arc::new(SingleUseEffectProvenanceMarker))
    }

    fn matches(&self, expected: &Self) -> bool {
        Arc::ptr_eq(&self.0, &expected.0)
    }
}

/// Proof that a [`SingleUseEffectOperation`] was executed.
///
/// Its fields and constructor are private so a custom boundary cannot forge
/// an executed report without consuming the operation.
pub struct SingleUseEffectExecution {
    result: Result<Vec<ChainEvent>, EffectError>,
    provenance: SingleUseEffectProvenance,
}

impl SingleUseEffectExecution {
    /// Observe how the physical call ended before finalizing the boundary
    /// report. Transactional settlement still uses the runtime's committed
    /// outcome slot as its source of truth.
    pub fn result(&self) -> &Result<Vec<ChainEvent>, EffectError> {
        &self.result
    }

    /// Finalize an executed single-use boundary report.
    pub fn into_report(self, control_events: Vec<ChainEvent>) -> SingleUseEffectBoundaryReport {
        let provenance = self.provenance.clone();
        SingleUseEffectBoundaryReport {
            outcome: SingleUseEffectBoundaryOutcome::Executed(self),
            control_events,
            provenance,
        }
    }
}

/// Structured, policy-neutral reason carried by a boundary abort so the
/// rejection is recorded under the effect cursor and replays deterministically.
#[derive(Debug, Clone)]
pub struct EffectAbortReason {
    pub cause: EffectFailureCause,
    pub message: String,
    pub retry: RetryDisposition,
}

/// How one policy-bound effect invocation ended at the boundary.
pub enum EffectBoundaryOutcome {
    /// The boundary admitted the effect and polled it to completion. The
    /// payload is the execution result: observation copies on success, the
    /// effect's own error on failure. `Effects::perform` records the real
    /// outcome from its own state, not from these copies.
    Executed(Result<Vec<ChainEvent>, EffectError>),
    /// A policy rejected execution outright; recorded as a `Failed` outcome
    /// under the effect cursor so strict replay reproduces the rejection.
    Aborted(EffectAbortReason),
}

/// The boundary's report for one guarded invocation: the outcome plus any
/// control events policies emitted, buffered by `Effects` and joined to the
/// stage's normal output path.
pub struct EffectBoundaryReport {
    pub outcome: EffectBoundaryOutcome,
    pub control_events: Vec<ChainEvent>,
}

/// How one guarded single-use invocation ended at the boundary.
///
/// The enum is crate-private because its variants are settlement details.
/// Public boundary implementations create coherent reports only by consuming
/// a [`SingleUseEffectOperation`] or [`SingleUseEffectExecution`].
pub(crate) enum SingleUseEffectBoundaryOutcome {
    Executed(SingleUseEffectExecution),
    Aborted(EffectAbortReason),
}

/// The sealed report for one guarded single-use invocation.
pub struct SingleUseEffectBoundaryReport {
    outcome: SingleUseEffectBoundaryOutcome,
    control_events: Vec<ChainEvent>,
    provenance: SingleUseEffectProvenance,
}

impl SingleUseEffectBoundaryReport {
    /// Read the executed physical result, when the operation ran.
    pub fn execution_result(&self) -> Option<&Result<Vec<ChainEvent>, EffectError>> {
        match &self.outcome {
            SingleUseEffectBoundaryOutcome::Executed(execution) => Some(execution.result()),
            SingleUseEffectBoundaryOutcome::Aborted(_) => None,
        }
    }

    /// Read a pre-execution abort reason, when admission rejected the call.
    pub fn abort_reason(&self) -> Option<&EffectAbortReason> {
        match &self.outcome {
            SingleUseEffectBoundaryOutcome::Aborted(reason) => Some(reason),
            SingleUseEffectBoundaryOutcome::Executed(_) => None,
        }
    }

    /// Append buffered control evidence produced by outer observations.
    pub fn extend_control_events(&mut self, events: impl IntoIterator<Item = ChainEvent>) {
        self.control_events.extend(events);
    }

    pub(super) fn into_parts(
        self,
        expected: &SingleUseEffectProvenance,
    ) -> Result<(SingleUseEffectBoundaryOutcome, Vec<ChainEvent>), EffectError> {
        if !self.provenance.matches(expected) {
            return Err(EffectError::EffectProvenanceMismatch(
                "single-use effect boundary returned a report for a different operation"
                    .to_string(),
            ));
        }
        Ok((self.outcome, self.control_events))
    }
}

struct AffineCall {
    execute: Box<dyn FnMut(u32, PhysicalCallLifecycle) -> EffectCall + Send>,
    start_each_call: bool,
}

/// Runtime-minted capability for an affine effect attempt.
/// It is deliberately non-`Clone`: executing or aborting consumes it, and
/// only [`AffineEffectExecution::after_definite_no`] hands it back.
pub struct AffineEffectOperation {
    call: AffineCall,
    provenance: SingleUseEffectProvenance,
    highest_prior_attempt: u32,
    recovery: AffineRecovery,
}

#[derive(Clone)]
struct AffineRecovery {
    input_holds: InputHolds,
    progress: EffectProgress,
}

impl AffineRecovery {
    fn detached() -> Self {
        Self {
            input_holds: InputHolds::default(),
            progress: EffectProgress::detached(),
        }
    }
}

pub struct PreparedAffineEffectCall {
    future: EffectCall,
    call: AffineCall,
    provenance: SingleUseEffectProvenance,
    receipt: PhysicalCallReceipt,
    highest_prior_attempt: u32,
    recovery: AffineRecovery,
}

impl PreparedAffineEffectCall {
    pub fn receipt(&self) -> PhysicalCallReceipt {
        self.receipt.clone()
    }

    pub async fn execute(self) -> AffineEffectExecution {
        let Self {
            future,
            call,
            provenance,
            highest_prior_attempt,
            recovery,
            ..
        } = self;
        AffineEffectExecution {
            result: future.await,
            call,
            provenance,
            highest_prior_attempt,
            recovery,
        }
    }
}

impl AffineEffectOperation {
    pub(super) fn new_with_lifecycle<F, Fut>(
        highest_prior_attempt: u32,
        guarantee: EffectGuarantee,
        mut call: F,
    ) -> Self
    where
        F: FnMut(u32, PhysicalCallLifecycle) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Vec<ChainEvent>, EffectError>> + Send + 'static,
    {
        Self {
            call: AffineCall {
                execute: Box::new(move |prior, lifecycle| Box::pin(call(prior, lifecycle))),
                start_each_call: guarantee == EffectGuarantee::AtMostOnce,
            },
            provenance: SingleUseEffectProvenance::new(),
            highest_prior_attempt,
            recovery: AffineRecovery::detached(),
        }
    }

    pub(super) fn with_recovery(
        mut self,
        input_holds: InputHolds,
        progress: EffectProgress,
    ) -> Self {
        self.recovery = AffineRecovery {
            input_holds,
            progress,
        };
        self
    }

    /// Highest durable Start already present before this invocation.
    pub fn highest_prior_attempt(&self) -> u32 {
        self.highest_prior_attempt
    }

    pub fn next_attempt(&self) -> u32 {
        self.highest_prior_attempt.saturating_add(1)
    }

    /// The holds every wait between attempts renews.
    pub fn input_holds(&self) -> InputHolds {
        self.recovery.input_holds.clone()
    }

    /// Commits the rows written before each wait between attempts.
    pub fn progress(&self) -> EffectProgress {
        self.recovery.progress.clone()
    }

    pub(super) fn provenance(&self) -> SingleUseEffectProvenance {
        self.provenance.clone()
    }

    pub fn prepare(mut self) -> PreparedAffineEffectCall {
        let receipt = PhysicalCallReceipt::new();
        let lifecycle =
            PhysicalCallLifecycle::new(receipt.clone(), self.recovery.input_holds.clone());
        let prior = self.highest_prior_attempt;
        PreparedAffineEffectCall {
            future: (self.call.execute)(prior, lifecycle),
            call: self.call,
            provenance: self.provenance,
            receipt,
            highest_prior_attempt: self.highest_prior_attempt,
            recovery: self.recovery,
        }
    }

    pub async fn execute(self) -> AffineEffectExecution {
        self.prepare().execute().await
    }

    pub fn abort(
        self,
        reason: EffectAbortReason,
        control_events: Vec<ChainEvent>,
    ) -> AffineEffectBoundaryReport {
        let Self {
            provenance,
            highest_prior_attempt,
            ..
        } = self;
        AffineEffectBoundaryReport {
            inner: SingleUseEffectBoundaryReport {
                outcome: SingleUseEffectBoundaryOutcome::Aborted(reason),
                control_events,
                provenance,
            },
            highest_prior_attempt,
        }
    }
}

pub struct AffineEffectExecution {
    result: Result<Vec<ChainEvent>, EffectError>,
    call: AffineCall,
    provenance: SingleUseEffectProvenance,
    highest_prior_attempt: u32,
    recovery: AffineRecovery,
}

impl AffineEffectExecution {
    pub fn result(&self) -> &Result<Vec<ChainEvent>, EffectError> {
        &self.result
    }

    pub fn attempt(&self) -> u32 {
        self.highest_prior_attempt.saturating_add(1)
    }

    /// A retry capability, only when the call ended
    /// in a definite no ([`EffectError::is_definite_no`]). Any other result
    /// comes back unchanged, so no policy can repeat a call that may have
    /// reached its dependency.
    pub fn after_definite_no(self) -> Result<AffineEffectOperation, Box<Self>> {
        match &self.result {
            Err(error) if error.is_definite_no() => {
                let highest_prior_attempt = if self.call.start_each_call {
                    self.attempt()
                } else {
                    self.highest_prior_attempt
                };
                Ok(AffineEffectOperation {
                    call: self.call,
                    provenance: self.provenance,
                    highest_prior_attempt,
                    recovery: self.recovery,
                })
            }
            _ => Err(Box::new(self)),
        }
    }

    pub fn into_report(self, control_events: Vec<ChainEvent>) -> AffineEffectBoundaryReport {
        let Self {
            result,
            provenance,
            highest_prior_attempt,
            ..
        } = self;
        AffineEffectBoundaryReport {
            inner: SingleUseEffectExecution { result, provenance }.into_report(control_events),
            highest_prior_attempt,
        }
    }
}

pub struct AffineEffectBoundaryReport {
    inner: SingleUseEffectBoundaryReport,
    highest_prior_attempt: u32,
}

impl AffineEffectBoundaryReport {
    pub fn execution_result(&self) -> Option<&Result<Vec<ChainEvent>, EffectError>> {
        self.inner.execution_result()
    }

    pub fn abort_reason(&self) -> Option<&EffectAbortReason> {
        self.inner.abort_reason()
    }

    pub fn highest_prior_attempt(&self) -> u32 {
        self.highest_prior_attempt
    }

    pub fn extend_control_events(&mut self, events: impl IntoIterator<Item = ChainEvent>) {
        self.inner.extend_control_events(events);
    }

    pub(super) fn into_parts(
        self,
        expected: &SingleUseEffectProvenance,
    ) -> Result<(SingleUseEffectBoundaryOutcome, Vec<ChainEvent>), EffectError> {
        self.inner.into_parts(expected)
    }
}

/// The effect-boundary seam (FLOWIP-120c phase 2).
///
/// Replaces the `before_effect`/`after_effect` bracket: the boundary wraps
/// the whole execution future, so admission may await (a rate limiter awaits
/// a permit instead of blocking the worker) and finalization is structural,
/// every policy that admitted observes how the attempt ended on the way out,
/// whichever arm ended it.
#[async_trait]
pub trait EffectBoundary: Send + Sync {
    #[doc(hidden)]
    fn supports_sink_groups(&self) -> bool {
        false
    }

    #[doc(hidden)]
    fn sink_admission_wait(&self, _effect_type: &'static str) -> Duration {
        Duration::ZERO
    }

    #[doc(hidden)]
    async fn admit_sink_request(
        &self,
        _identity: &EffectIdentity,
        _parent: &ChainEvent,
        _holds: InputHolds,
    ) -> SinkAdmission {
        SinkAdmission::Admitted(SinkPermit {
            closes_group: false,
            started: None,
            finished: None,
        })
    }

    fn install_observation_recorder(&self, _recorder: Arc<dyn ObservationRecorder>) {}
    async fn around_repeatable_effect(
        &self,
        identity: &EffectIdentity,
        event: &ChainEvent,
        operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport;

    /// Guard an effect operation that may be executed at most once.
    ///
    /// Transactional operations use this entry point. The distinct consuming
    /// capability prevents recovery loops and custom boundaries from
    /// attempting the same transaction more than once.
    async fn around_single_use_effect(
        &self,
        identity: &EffectIdentity,
        event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport;

    /// Guard one affine at-least-once attempt. The default is the internal
    /// admit-all path and still consumes the same capability.
    async fn around_affine_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: AffineEffectOperation,
    ) -> AffineEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn dropped_prepared_call_releases_operation_without_starting_dependency() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut operation = RepeatableEffectOperation::new({
            let calls = calls.clone();
            move || {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Vec::new())
                }
            }
        });

        let prepared = operation.prepare();
        let receipt = prepared.receipt();
        drop(prepared);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(receipt.observation(), PhysicalCallObservation::Prepared);

        operation.prepare().execute().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(receipt.observation(), PhysicalCallObservation::Prepared);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn repeatable_receipt_excludes_post_dependency_materialisation() {
        let mut operation = RepeatableEffectOperation::new_with_lifecycle(|lifecycle| async move {
            lifecycle.mark_started();
            tokio::time::sleep(Duration::from_millis(25)).await;
            lifecycle.mark_completed(PhysicalCallOutcome::Succeeded);
            tokio::time::sleep(Duration::from_millis(75)).await;
            Err(EffectError::Serialization(
                "outcome decomposition failed".to_string(),
            ))
        });

        let prepared = operation.prepare();
        let receipt = prepared.receipt();
        assert_eq!(receipt.observation(), PhysicalCallObservation::Prepared);
        assert!(prepared.execute().await.is_err());
        assert_eq!(
            receipt.observation(),
            PhysicalCallObservation::Completed {
                outcome: PhysicalCallOutcome::Succeeded,
                dependency_elapsed: Duration::from_millis(25),
            }
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn transactional_receipt_times_the_whole_single_use_envelope() {
        let operation = SingleUseEffectOperation::new_with_lifecycle(|lifecycle| async move {
            lifecycle.mark_started();
            tokio::time::sleep(Duration::from_millis(40)).await;
            lifecycle.mark_completed(PhysicalCallOutcome::Failed);
            Err(EffectError::Transport("commit failed".to_string()))
        });

        let prepared = operation.prepare();
        let receipt = prepared.receipt();
        let execution = prepared.execute().await;
        assert!(execution.result().is_err());
        assert_eq!(
            receipt.observation(),
            PhysicalCallObservation::Completed {
                outcome: PhysicalCallOutcome::Failed,
                dependency_elapsed: Duration::from_millis(40),
            }
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn dropped_in_flight_call_preserves_receipt_and_releases_operation() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut operation = RepeatableEffectOperation::new({
            let calls = calls.clone();
            move || {
                let calls = calls.clone();
                async move {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        std::future::pending::<()>().await;
                    }
                    Ok(Vec::new())
                }
            }
        });
        let prepared = operation.prepare();
        let receipt = prepared.receipt();
        let mut executing = Box::pin(prepared.execute());
        assert!(futures::poll!(&mut executing).is_pending());

        assert!(matches!(
            receipt.observation(),
            PhysicalCallObservation::Started { .. }
        ));
        drop(executing);

        let next = operation.prepare();
        let next_receipt = next.receipt();
        next.execute().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(matches!(
            next_receipt.observation(),
            PhysicalCallObservation::Completed {
                outcome: PhysicalCallOutcome::Succeeded,
                ..
            }
        ));
        assert!(matches!(
            receipt.observation(),
            PhysicalCallObservation::Started { .. }
        ));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn maybe_failure_returns_no_capability() {
        let calls = Arc::new(AtomicUsize::new(0));
        let operation =
            AffineEffectOperation::new_with_lifecycle(0, EffectGuarantee::AtLeastOnce, {
                let calls = calls.clone();
                move |_prior, lifecycle| {
                    let calls = calls.clone();
                    async move {
                        lifecycle.mark_started();
                        let error = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            EffectError::RateLimited {
                                message: "429 Too Many Requests".to_string(),
                                retry_after: Duration::ZERO,
                            }
                        } else {
                            EffectError::Timeout("no reply".to_string())
                        };
                        lifecycle.mark_completed(PhysicalCallOutcome::Failed);
                        Err(error)
                    }
                }
            });

        let Ok(repeated) = operation.execute().await.after_definite_no() else {
            panic!("a rate limit hands back the capability");
        };
        assert_eq!(repeated.next_attempt(), 1);
        assert!(repeated.execute().await.after_definite_no().is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
