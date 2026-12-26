// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::backpressure::BackpressureReader;
use crate::metrics::unit_calls::{CallCounter, CountedCall, CountedWait};
use crate::stages::common::heartbeat::{CallGuard, PolicyWait, PolicyWaitGuard, UnitActivityGuard};
use crate::stages::common::supervision::backpressure_drain::CONTROL_RESPONSIVENESS_CAP;
use obzenflow_core::event::CausalFrontier;
use obzenflow_core::metrics::{ControlSurface, UnitActivity};
use obzenflow_core::{MiddlewareExecutionScope, StageKey};
use std::sync::atomic::AtomicU32;
use tokio::time::Instant;

/// The holds an effect call renews on its stage's input edges while it waits
/// to retry, so backpressure sees a deliberate wait as a live reader.
#[derive(Clone, Default)]
pub struct InputHolds {
    readers: Arc<[BackpressureReader]>,
    heartbeat: Option<Arc<HeartbeatState>>,
    counter: Option<Arc<CallCounter>>,
}

struct UnitWait {
    _marked: Option<UnitActivityGuard>,
    _counted: Option<CountedWait>,
}

pub(crate) struct CallMark {
    calling: Option<CallGuard>,
    counted: Option<CountedCall>,
}

impl CallMark {
    pub(crate) fn end(self, outcome: PhysicalCallOutcome, elapsed: Duration) {
        drop(self.calling);
        if let Some(counted) = self.counted {
            counted.end(outcome, elapsed);
        }
    }
}

impl InputHolds {
    /// `InputHolds::new` makes one hold for each input edge in `readers`. Each
    /// wait also sets its state on the heartbeat of the stage.
    pub fn new(
        readers: impl IntoIterator<Item = BackpressureReader>,
        heartbeat: Option<Arc<HeartbeatState>>,
    ) -> Self {
        Self {
            readers: readers.into_iter().collect(),
            heartbeat,
            counter: None,
        }
    }

    /// `InputHolds::counted` returns the holds with the counts of the unit of `effect_type`, if
    /// `instrumentation` has them. Each call and each policy wait that uses the holds then
    /// counts in that unit.
    pub fn counted(mut self, instrumentation: &StageInstrumentation, effect_type: &str) -> Self {
        self.counter = instrumentation.call_counter(effect_type);
        self
    }

    /// `InputHolds::wait_for_limiter` waits for `permit` with the stage in `waiting_for_limiter`.
    /// It marks and counts the wait for `unit` on `surface` only if `permit` is not ready at the
    /// first poll.
    pub async fn wait_for_limiter<F: std::future::Future>(
        &self,
        unit: &StageKey,
        surface: &ControlSurface,
        permit: F,
    ) -> F::Output {
        let _waiting = self
            .heartbeat
            .clone()
            .map(|state| PolicyWaitGuard::new(state, PolicyWait::Limiter));
        let mut permit = std::pin::pin!(permit);
        let mut unit_wait = None;
        std::future::poll_fn(|cx| {
            let poll = std::future::Future::poll(permit.as_mut(), cx);
            if poll.is_pending() && unit_wait.is_none() {
                unit_wait = Some(self.start_wait(unit, surface, UnitActivity::WaitingForLimiter));
            }
            poll
        })
        .await
    }

    /// `InputHolds::mark_probe` marks a probe of the breaker of `unit` on `surface` until the
    /// returned guard drops.
    pub fn mark_probe(
        &self,
        unit: &StageKey,
        surface: &ControlSurface,
    ) -> Option<UnitActivityGuard> {
        self.mark_unit(unit, surface, UnitActivity::ProbeInProgress)
    }

    pub(crate) fn mark_call(&self) -> CallMark {
        let counted = self.counter.as_ref().map(CallCounter::start_call);
        CallMark {
            calling: self.heartbeat.clone().map(CallGuard::new),
            counted,
        }
    }

    pub(crate) async fn wait_for_event<F: std::future::Future>(&self, event: F) -> F::Output {
        let Some(state) = self.heartbeat.as_ref() else {
            return event.await;
        };
        state.mark_polling();
        let arrived = event.await;
        state.mark_source_poll();
        arrived
    }

    /// `InputHolds::wait_to_retry` waits for `delay` with the stage in `waiting_to_retry`, and
    /// renews every hold at the control cadence. It marks and counts the wait for `unit` if
    /// `unit` is `Some`.
    pub async fn wait_to_retry(&self, delay: Duration, unit: Option<(&StageKey, &ControlSurface)>) {
        let _waiting = self
            .heartbeat
            .clone()
            .map(|state| PolicyWaitGuard::new(state, PolicyWait::Retry));
        let _unit_wait = unit
            .map(|(unit, surface)| self.start_wait(unit, surface, UnitActivity::WaitingToRetry));
        self.renew_for(delay).await;
    }

    /// `InputHolds::wait_for_breaker` waits for `delay` with the stage in `waiting_to_retry`, and
    /// renews every hold at the control cadence. It marks and counts a breaker wait for `unit`
    /// on `surface`.
    pub async fn wait_for_breaker(
        &self,
        unit: &StageKey,
        surface: &ControlSurface,
        delay: Duration,
    ) {
        let _waiting = self
            .heartbeat
            .clone()
            .map(|state| PolicyWaitGuard::new(state, PolicyWait::Retry));
        let _unit_wait = self.start_wait(unit, surface, UnitActivity::WaitingForBreaker);
        self.renew_for(delay).await;
    }

    fn start_wait(
        &self,
        unit: &StageKey,
        surface: &ControlSurface,
        activity: UnitActivity,
    ) -> UnitWait {
        UnitWait {
            _marked: self.mark_unit(unit, surface, activity),
            _counted: self.counter.as_ref().map(CallCounter::start_wait),
        }
    }

    fn mark_unit(
        &self,
        unit: &StageKey,
        surface: &ControlSurface,
        activity: UnitActivity,
    ) -> Option<UnitActivityGuard> {
        self.heartbeat
            .clone()
            .map(|state| UnitActivityGuard::new(state, unit, surface, activity))
    }

    async fn renew_for(&self, delay: Duration) {
        let deadline = Instant::now().checked_add(delay);
        let mut renewal = Instant::now();
        loop {
            self.renew();
            renewal = match renewal.checked_add(CONTROL_RESPONSIVENESS_CAP) {
                Some(next) => next,
                None => return std::future::pending().await,
            };
            match deadline {
                Some(deadline) if deadline <= renewal => {
                    tokio::time::sleep_until(deadline).await;
                    return;
                }
                _ => tokio::time::sleep_until(renewal).await,
            }
        }
    }

    fn renew(&self) {
        for reader in self.readers.iter() {
            reader.renew_hold();
        }
    }
}

/// Commits the recovery rows a boundary has written before it waits, each
/// batch as one atomic group under the call's cursor, numbered by its wait.
#[derive(Clone)]
pub struct EffectProgress {
    sink: Arc<ProgressSink>,
}

enum ProgressSink {
    Detached {
        batches: Mutex<Vec<Vec<ChainEvent>>>,
    },
    Journal {
        journal: Box<ProgressJournal>,
        failure: Mutex<Option<EffectError>>,
    },
}

impl EffectProgress {
    pub(crate) fn detached() -> Self {
        Self {
            sink: Arc::new(ProgressSink::Detached {
                batches: Mutex::new(Vec::new()),
            }),
        }
    }

    pub(crate) fn journal(journal: ProgressJournal) -> Self {
        Self {
            sink: Arc::new(ProgressSink::Journal {
                journal: Box::new(journal),
                failure: Mutex::new(None),
            }),
        }
    }

    /// Commit `rows` as one atomic group before a wait. A batch holding a
    /// `Data` row is refused, and a refused or failed commit ends the call.
    pub async fn commit(&self, rows: Vec<ChainEvent>) -> Result<(), EffectError> {
        if rows.is_empty() {
            return Ok(());
        }
        match &*self.sink {
            ProgressSink::Detached { batches } => {
                if rows.iter().any(ChainEvent::consumes_data_credit) {
                    return Err(EffectError::EffectProvenanceMismatch(
                        "recovery progress contains Data".to_string(),
                    ));
                }
                batches
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(rows);
                Ok(())
            }
            ProgressSink::Journal { journal, failure } => {
                let committed = journal.commit(rows).await;
                if let Err(error) = &committed {
                    failure
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get_or_insert_with(|| error.clone());
                }
                committed
            }
        }
    }

    pub(crate) fn failure(&self) -> Option<EffectError> {
        match &*self.sink {
            ProgressSink::Detached { .. } => None,
            ProgressSink::Journal { failure, .. } => failure
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        }
    }

    /// The batches an operation built without a journal has committed.
    #[cfg(any(test, feature = "test-support"))]
    pub fn committed(&self) -> Vec<Vec<ChainEvent>> {
        match &*self.sink {
            ProgressSink::Detached { batches } => batches
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
            ProgressSink::Journal { .. } => Vec::new(),
        }
    }
}

pub(crate) struct ProgressJournal {
    pub(crate) cursor: EffectCursor,
    pub(crate) committed_waits: AtomicU32,
    pub(crate) data_journal: Arc<dyn Journal<ChainEvent>>,
    pub(crate) flow_context: Option<FlowContext>,
    pub(crate) instrumentation: Option<Arc<StageInstrumentation>>,
    pub(crate) heartbeat_state: Option<Arc<HeartbeatState>>,
    pub(crate) backpressure_writer: BackpressureWriter,
    pub(crate) parent: crate::messaging::DeliveredRecord<ChainPayload>,
    pub(crate) causal: CausalFrontier,
    pub(crate) coordinator: Arc<EffectCursorCoordinator>,
    pub(crate) unit: ControlSurface,
}

impl ProgressJournal {
    async fn commit(&self, rows: Vec<ChainEvent>) -> Result<(), EffectError> {
        if rows.iter().any(ChainEvent::consumes_data_credit) {
            return Err(EffectError::EffectProvenanceMismatch(format!(
                "recovery progress for cursor {:?} contains Data",
                self.cursor
            )));
        }
        let wait = self
            .committed_waits
            .fetch_add(1, Ordering::AcqRel)
            .checked_add(1)
            .ok_or_else(|| EffectError::Execution("recovery wait ordinal overflow".to_string()))?;
        let entries = rows
            .into_iter()
            .map(|mut event| {
                event.replay_context = None;
                AtomicCommitEntry {
                    event,
                    options: CommitOptions::default(),
                    intent: StageAppendIntent::FrameworkObservability,
                }
            })
            .collect();
        let group_id = effect_recovery_progress_group_id(&self.cursor, wait);
        let committer = OutputCommitter {
            data_journal: &self.data_journal,
            flow_context: self.flow_context.as_ref(),
            instrumentation: self.instrumentation.as_ref(),
            heartbeat_state: self.heartbeat_state.as_ref(),
            output_contract: None,
            backpressure_writer: Some(&self.backpressure_writer),
            observer_scope: MiddlewareExecutionScope::LiveEffectBoundary,
            recovery_unit: Some(&self.unit),
        };
        crate::supervised_base::publication::with_snapshot(
            self.causal.clone(),
            committer.commit_atomic_group(group_id.as_str(), entries, Some(&self.parent)),
        )
        .await
        .map(drop)
        .map_err(|error| {
            self.coordinator.poison(self.cursor.clone());
            EffectError::Journal(error.to_string())
        })
    }
}
