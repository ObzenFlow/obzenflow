// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::execution::{HeartbeatExecutionPolicy, RuntimeExecution};
use crate::metrics::instrumentation::StageInstrumentation;
use obzenflow_core::event::observability::{
    EdgeLivenessState, ObservationRecord, StageActivity, StageActivityKind, StageActivitySeconds,
    StageLivenessState,
};
use obzenflow_core::event::types::{DurationMs, SeqNo};
use obzenflow_core::event::EventId;
use obzenflow_core::metrics::{ControlSurface, ControlUnit, UnitActivity};
use obzenflow_core::{StageId, StageKey};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

const HANDLER_ACTIVITY_POLLING: u8 = 0;
const HANDLER_ACTIVITY_PROCESSING: u8 = 1;
const HANDLER_ACTIVITY_WAITING_QUIET: u8 = 2;
const HANDLER_ACTIVITY_WAITING_TO_RETRY: u8 = 3;
const HANDLER_ACTIVITY_WAITING_FOR_LIMITER: u8 = 4;
const HANDLER_ACTIVITY_BACKPRESSURED: u8 = 5;
const HANDLER_ACTIVITY_CALLING: u8 = 6;

const STAGE_MODE_RUNNING: u8 = 0;
const STAGE_MODE_DRAINING: u8 = 1;

#[derive(Clone)]
pub struct HeartbeatConfig {
    /// How often the heartbeat task ticks (evaluates state and updates in-memory liveness).
    pub interval: Duration,

    /// Warn threshold for a blocked handler.
    pub handler_warn_threshold: Duration,

    /// Stall threshold for a blocked handler.
    pub handler_stall_threshold: Duration,

    /// How long an edge can be quiet before it is classified as Idle.
    pub idle_threshold: Duration,

    /// Whether the heartbeat task is enabled for this stage.
    pub enabled: bool,
}

impl Default for HeartbeatConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(2),
            handler_warn_threshold: Duration::from_secs(30),
            handler_stall_threshold: Duration::from_secs(120),
            idle_threshold: Duration::from_secs(6),
            enabled: true,
        }
    }
}

#[derive(Debug)]
struct EdgeProgress {
    upstream: StageId,
    reader_seq: AtomicU64,
    last_read_offset_ms: AtomicU64,
    last_event_id: Mutex<Option<EventId>>,
}

impl EdgeProgress {
    fn new(upstream: StageId) -> Self {
        Self {
            upstream,
            reader_seq: AtomicU64::new(0),
            last_read_offset_ms: AtomicU64::new(0),
            last_event_id: Mutex::new(None),
        }
    }
}

pub struct HeartbeatState {
    created_at: Instant,
    handler_activity: AtomicU8,
    stage_mode: AtomicU8,
    completed: AtomicBool,
    handler_entered_at: Mutex<Option<Instant>>,
    processing_event_id: Mutex<Option<EventId>>,
    processing_upstream: Mutex<Option<StageId>>,
    waiting_on_quiet_upstream: Mutex<Option<StageId>>,
    waits: [Mutex<PolicyWaits>; 3],
    calls: Mutex<OpenCalls>,
    units: Mutex<Vec<UnitMark>>,
    clock: Mutex<ActivityClock>,
    last_consumed_event_id: Mutex<Option<EventId>>,
    last_output_event_id: Mutex<Option<EventId>>,
    edges: Vec<EdgeProgress>,
    edge_index: HashMap<StageId, usize>,
}

#[derive(Debug, Default)]
struct PolicyWaits {
    open: usize,
    started_at: Option<Instant>,
    prior_activity: u8,
}

#[derive(Debug, Default)]
struct OpenCalls {
    open: usize,
    prior_activity: u8,
}

#[derive(Debug)]
struct UnitMark {
    unit: StageKey,
    surface: ControlSurface,
    activity: UnitActivity,
    open: usize,
}

#[derive(Debug)]
struct ActivityClock {
    kind: StageActivityKind,
    since: Instant,
    totals: [Duration; 9],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PolicyWait {
    Retry,
    Limiter,
    Credit,
}

impl PolicyWait {
    fn activity(self) -> u8 {
        match self {
            Self::Retry => HANDLER_ACTIVITY_WAITING_TO_RETRY,
            Self::Limiter => HANDLER_ACTIVITY_WAITING_FOR_LIMITER,
            Self::Credit => HANDLER_ACTIVITY_BACKPRESSURED,
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Retry => 0,
            Self::Limiter => 1,
            Self::Credit => 2,
        }
    }
}

impl HeartbeatState {
    pub fn new(upstreams: Vec<StageId>) -> Arc<Self> {
        let mut edges = Vec::with_capacity(upstreams.len());
        let mut edge_index = HashMap::with_capacity(upstreams.len());
        for (idx, upstream) in upstreams.into_iter().enumerate() {
            edges.push(EdgeProgress::new(upstream));
            edge_index.insert(upstream, idx);
        }

        Arc::new(Self {
            created_at: Instant::now(),
            handler_activity: AtomicU8::new(HANDLER_ACTIVITY_POLLING),
            stage_mode: AtomicU8::new(STAGE_MODE_RUNNING),
            completed: AtomicBool::new(false),
            handler_entered_at: Mutex::new(None),
            processing_event_id: Mutex::new(None),
            processing_upstream: Mutex::new(None),
            waiting_on_quiet_upstream: Mutex::new(None),
            waits: Default::default(),
            calls: Mutex::default(),
            units: Mutex::default(),
            clock: Mutex::new(ActivityClock {
                kind: StageActivityKind::Polling,
                since: Instant::now(),
                totals: [Duration::ZERO; 9],
            }),
            last_consumed_event_id: Mutex::new(None),
            last_output_event_id: Mutex::new(None),
            edges,
            edge_index,
        })
    }

    pub fn mark_polling(&self) {
        self.handler_activity
            .store(HANDLER_ACTIVITY_POLLING, Ordering::Release);
        *self
            .handler_entered_at
            .lock()
            .expect("handler_entered_at lock") = None;
        *self
            .processing_event_id
            .lock()
            .expect("processing_event_id lock") = None;
        *self
            .processing_upstream
            .lock()
            .expect("processing_upstream lock") = None;
        self.account();
    }

    pub fn mark_processing(&self, upstream: Option<StageId>, event_id: EventId) {
        self.enter_processing(upstream, Some(event_id));
    }

    pub fn mark_source_poll(&self) {
        self.enter_processing(None, None);
    }

    pub fn mark_emission(&self) {
        self.enter_processing(None, None);
    }

    fn enter_processing(&self, upstream: Option<StageId>, event_id: Option<EventId>) {
        self.handler_activity
            .store(HANDLER_ACTIVITY_PROCESSING, Ordering::Release);
        *self
            .handler_entered_at
            .lock()
            .expect("handler_entered_at lock") = Some(Instant::now());
        *self
            .processing_event_id
            .lock()
            .expect("processing_event_id lock") = event_id;
        *self
            .processing_upstream
            .lock()
            .expect("processing_upstream lock") = upstream;
        self.account();
    }

    /// `HeartbeatState::mark_waiting_on_quiet_input` marks the stage as holding a record of one
    /// input while it waits for another input. `upstream` is the input that it waits for.
    pub fn mark_waiting_on_quiet_input(&self, upstream: Option<StageId>) {
        self.handler_activity
            .store(HANDLER_ACTIVITY_WAITING_QUIET, Ordering::Release);
        *self
            .waiting_on_quiet_upstream
            .lock()
            .expect("waiting_on_quiet_upstream lock") = upstream;
        self.account();
    }

    fn clear_quiet_input_wait(&self) {
        let cleared = self.handler_activity.compare_exchange(
            HANDLER_ACTIVITY_WAITING_QUIET,
            HANDLER_ACTIVITY_POLLING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        if cleared.is_ok() {
            self.account();
        }
    }

    fn begin_wait(&self, wait: PolicyWait) {
        let mut waits = self.waits[wait.index()]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        waits.open = waits.open.saturating_add(1);
        if waits.open == 1 {
            waits.started_at = Some(Instant::now());
            waits.prior_activity = self
                .handler_activity
                .swap(wait.activity(), Ordering::AcqRel);
            self.account();
        }
    }

    fn end_wait(&self, wait: PolicyWait) {
        let mut waits = self.waits[wait.index()]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        waits.open = waits.open.saturating_sub(1);
        if waits.open > 0 {
            return;
        }
        let started_at = waits.started_at.take();
        let mut entered_at = self
            .handler_entered_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let restored = self
            .handler_activity
            .compare_exchange(
                wait.activity(),
                waits.prior_activity,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        self.account();
        if !restored
            || !matches!(
                waits.prior_activity,
                HANDLER_ACTIVITY_PROCESSING | HANDLER_ACTIVITY_CALLING
            )
        {
            return;
        }
        if let (Some(entered_at), Some(started_at)) = (entered_at.as_mut(), started_at) {
            *entered_at += started_at.elapsed();
        }
    }

    fn begin_call(&self) {
        let mut calls = self.calls.lock().unwrap_or_else(PoisonError::into_inner);
        calls.open = calls.open.saturating_add(1);
        if calls.open == 1 {
            calls.prior_activity = self
                .handler_activity
                .swap(HANDLER_ACTIVITY_CALLING, Ordering::AcqRel);
            self.account();
        }
    }

    fn end_call(&self) {
        let mut calls = self.calls.lock().unwrap_or_else(PoisonError::into_inner);
        calls.open = calls.open.saturating_sub(1);
        if calls.open > 0 {
            return;
        }
        if self
            .handler_activity
            .compare_exchange(
                HANDLER_ACTIVITY_CALLING,
                calls.prior_activity,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            self.account();
        }
    }

    fn begin_unit_activity(
        &self,
        unit: &StageKey,
        surface: &ControlSurface,
        activity: UnitActivity,
    ) -> usize {
        let mut units = self.units.lock().unwrap_or_else(PoisonError::into_inner);
        let index = match units.iter().position(|mark| {
            mark.activity == activity && mark.surface == *surface && mark.unit == *unit
        }) {
            Some(index) => index,
            None => {
                units.push(UnitMark {
                    unit: unit.clone(),
                    surface: surface.clone(),
                    activity,
                    open: 0,
                });
                units.len() - 1
            }
        };
        units[index].open = units[index].open.saturating_add(1);
        index
    }

    fn end_unit_activity(&self, index: usize) {
        let mut units = self.units.lock().unwrap_or_else(PoisonError::into_inner);
        units[index].open = units[index].open.saturating_sub(1);
    }

    fn unit_activity(
        &self,
        stage_id: StageId,
        stage_name: &str,
    ) -> HashMap<(ControlUnit, UnitActivity), bool> {
        self.units
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|mark| {
                let unit =
                    ControlUnit::of_fact(stage_id, Some(stage_name), &mark.unit, &mark.surface);
                ((unit, mark.activity), mark.open > 0)
            })
            .collect()
    }

    pub fn mark_draining(&self) {
        self.stage_mode
            .store(STAGE_MODE_DRAINING, Ordering::Release);
        self.account();
    }

    pub fn mark_completed(&self) {
        self.completed.store(true, Ordering::Release);
        self.account();
    }

    fn kind_now(&self) -> StageActivityKind {
        match self.handler_activity.load(Ordering::Acquire) {
            HANDLER_ACTIVITY_PROCESSING => StageActivityKind::Processing,
            HANDLER_ACTIVITY_CALLING => StageActivityKind::Calling,
            HANDLER_ACTIVITY_WAITING_TO_RETRY => StageActivityKind::WaitingToRetry,
            HANDLER_ACTIVITY_WAITING_FOR_LIMITER => StageActivityKind::WaitingForLimiter,
            HANDLER_ACTIVITY_BACKPRESSURED => StageActivityKind::Backpressured,
            activity => {
                if self.completed.load(Ordering::Acquire) {
                    StageActivityKind::Completed
                } else if self.stage_mode.load(Ordering::Acquire) == STAGE_MODE_DRAINING {
                    StageActivityKind::Draining
                } else if activity == HANDLER_ACTIVITY_WAITING_QUIET {
                    StageActivityKind::WaitingOnQuietInput
                } else {
                    StageActivityKind::Polling
                }
            }
        }
    }

    fn account(&self) {
        let mut clock = self.clock.lock().unwrap_or_else(PoisonError::into_inner);
        let kind = self.kind_now();
        if clock.kind == kind {
            return;
        }
        let now = Instant::now();
        let left = usize::from(clock.kind.code());
        let spent = now.saturating_duration_since(clock.since);
        clock.totals[left] += spent;
        clock.kind = kind;
        clock.since = now;
    }

    pub fn activity_seconds(&self) -> StageActivitySeconds {
        let clock = self.clock.lock().unwrap_or_else(PoisonError::into_inner);
        let open = Instant::now().saturating_duration_since(clock.since);
        StageActivitySeconds::from_fn(|kind| {
            let total = clock.totals[usize::from(kind.code())];
            let total = if kind == clock.kind {
                total + open
            } else {
                total
            };
            total.as_secs_f64()
        })
    }

    pub fn record_data_read(&self, upstream: StageId, event_id: EventId) {
        let Some(index) = self.edge_index.get(&upstream).copied() else {
            return;
        };
        let edge = &self.edges[index];

        edge.reader_seq.fetch_add(1, Ordering::Relaxed);
        edge.last_read_offset_ms
            .store(self.now_offset_ms(), Ordering::Relaxed);
        *edge.last_event_id.lock().expect("last_event_id lock") = Some(event_id);
    }

    pub fn record_last_consumed(&self, event_id: EventId) {
        *self
            .last_consumed_event_id
            .lock()
            .expect("last_consumed_event_id lock") = Some(event_id);
    }

    pub fn record_last_output(&self, event_id: EventId) {
        *self
            .last_output_event_id
            .lock()
            .expect("last_output_event_id lock") = Some(event_id);
    }

    fn now_offset_ms(&self) -> u64 {
        Instant::now()
            .duration_since(self.created_at)
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    fn handler_blocked_ms(&self) -> Option<DurationMs> {
        if !matches!(
            self.handler_activity.load(Ordering::Acquire),
            HANDLER_ACTIVITY_PROCESSING | HANDLER_ACTIVITY_CALLING
        ) {
            return None;
        }

        let entered_at = self
            .handler_entered_at
            .lock()
            .expect("handler_entered_at lock");
        let entered_at = (*entered_at)?;
        Some(DurationMs(
            Instant::now()
                .duration_since(entered_at)
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
        ))
    }

    fn current_activity(&self) -> StageActivity {
        match self.kind_now() {
            StageActivityKind::Polling => StageActivity::Polling,
            kind @ (StageActivityKind::Processing | StageActivityKind::Calling) => {
                let event_id = self
                    .processing_event_id
                    .lock()
                    .expect("processing_event_id lock")
                    .unwrap_or_default();
                let elapsed_ms = self.handler_blocked_ms().unwrap_or(DurationMs(0));
                match kind {
                    StageActivityKind::Calling => StageActivity::Calling {
                        event_id,
                        elapsed_ms,
                    },
                    _ => StageActivity::Processing {
                        event_id,
                        elapsed_ms,
                    },
                }
            }
            StageActivityKind::WaitingOnQuietInput => StageActivity::WaitingOnQuietInput {
                upstream: *self
                    .waiting_on_quiet_upstream
                    .lock()
                    .expect("waiting_on_quiet_upstream lock"),
            },
            StageActivityKind::WaitingToRetry => StageActivity::WaitingToRetry,
            StageActivityKind::WaitingForLimiter => StageActivity::WaitingForLimiter,
            StageActivityKind::Backpressured => StageActivity::Backpressured,
            StageActivityKind::Draining => StageActivity::Draining,
            StageActivityKind::Completed => StageActivity::Completed,
        }
    }

    fn processing_upstream(&self) -> Option<StageId> {
        *self
            .processing_upstream
            .lock()
            .expect("processing_upstream lock")
    }

    fn edge_idle_ms(&self, index: usize) -> DurationMs {
        let last = self.edges[index]
            .last_read_offset_ms
            .load(Ordering::Relaxed);
        DurationMs(self.now_offset_ms().saturating_sub(last))
    }

    fn edge_reader_seq(&self, index: usize) -> SeqNo {
        SeqNo(self.edges[index].reader_seq.load(Ordering::Relaxed))
    }

    fn edge_last_event_id(&self, index: usize) -> Option<EventId> {
        *self.edges[index]
            .last_event_id
            .lock()
            .expect("last_event_id lock")
    }
}

pub struct HeartbeatProcessingGuard {
    state: Arc<HeartbeatState>,
}

impl HeartbeatProcessingGuard {
    pub fn new(state: Arc<HeartbeatState>, upstream: Option<StageId>, event_id: EventId) -> Self {
        state.mark_processing(upstream, event_id);
        Self { state }
    }

    pub fn source_poll(state: Arc<HeartbeatState>) -> Self {
        state.mark_source_poll();
        Self { state }
    }

    pub fn emission(state: Arc<HeartbeatState>) -> Self {
        state.mark_emission();
        Self { state }
    }
}

impl Drop for HeartbeatProcessingGuard {
    fn drop(&mut self) {
        self.state.mark_polling();
    }
}

pub(crate) struct CallGuard {
    state: Arc<HeartbeatState>,
}

impl CallGuard {
    pub(crate) fn new(state: Arc<HeartbeatState>) -> Self {
        state.begin_call();
        Self { state }
    }
}

impl Drop for CallGuard {
    fn drop(&mut self) {
        self.state.end_call();
    }
}

/// `UnitActivityGuard` holds the mark of a wait or a probe of a protected unit on the heartbeat
/// of the stage that calls the unit. The mark ends when the guard drops.
pub struct UnitActivityGuard {
    state: Arc<HeartbeatState>,
    index: usize,
}

impl UnitActivityGuard {
    pub(crate) fn new(
        state: Arc<HeartbeatState>,
        unit: &StageKey,
        surface: &ControlSurface,
        activity: UnitActivity,
    ) -> Self {
        let index = state.begin_unit_activity(unit, surface, activity);
        Self { state, index }
    }
}

impl Drop for UnitActivityGuard {
    fn drop(&mut self) {
        self.state.end_unit_activity(self.index);
    }
}

impl std::fmt::Debug for UnitActivityGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitActivityGuard")
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

pub(crate) struct PolicyWaitGuard {
    state: Arc<HeartbeatState>,
    wait: PolicyWait,
}

impl PolicyWaitGuard {
    pub(crate) fn new(state: Arc<HeartbeatState>, wait: PolicyWait) -> Self {
        state.begin_wait(wait);
        Self { state, wait }
    }
}

impl Drop for PolicyWaitGuard {
    fn drop(&mut self) {
        self.state.end_wait(self.wait);
    }
}

#[derive(Clone, Debug)]
pub struct EdgeLivenessSnapshot {
    pub upstream: StageId,
    pub reader: StageId,
    pub state: EdgeLivenessState,
    pub idle_ms: DurationMs,
    pub last_reader_seq: SeqNo,
    pub last_event_id: Option<EventId>,
}

#[derive(Clone, Debug)]
pub struct StageLivenessSnapshot {
    pub stage_id: StageId,
    pub stage_name: String,
    pub heartbeat_seq: SeqNo,
    pub activity: StageActivity,
    pub activity_seconds: StageActivitySeconds,
    pub handler_blocked_ms: Option<DurationMs>,
    pub liveness_state: StageLivenessState,
    pub unit_activity: HashMap<(ControlUnit, UnitActivity), bool>,
    pub edges: Vec<EdgeLivenessSnapshot>,
}

#[derive(Clone, Copy, Debug)]
pub struct FinishedHeartbeat {
    pub activity_seconds: StageActivitySeconds,
    pub heartbeat_seq: Option<SeqNo>,
}

#[derive(Clone, Debug)]
pub struct LivenessSnapshots {
    inner: Arc<RwLock<HashMap<StageId, StageLivenessSnapshot>>>,
    finished: Arc<RwLock<HashMap<StageId, FinishedHeartbeat>>>,
}

impl Default for LivenessSnapshots {
    fn default() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            finished: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl LivenessSnapshots {
    pub fn new() -> Self {
        Self::default()
    }

    /// Every lock holder is a short synchronous section, so waiting is bounded;
    /// skipping on contention dropped whole ticks for heartbeats in lockstep.
    pub fn upsert(&self, stage_id: StageId, snapshot: StageLivenessSnapshot) {
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        guard.insert(stage_id, snapshot);
    }

    fn finish(&self, stage_id: StageId, seconds: Option<StageActivitySeconds>) {
        let mut finished = self
            .finished
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let last = self
            .inner
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&stage_id);
        if let Some(activity_seconds) = seconds {
            finished.insert(
                stage_id,
                FinishedHeartbeat {
                    activity_seconds,
                    heartbeat_seq: last.map(|snapshot| snapshot.heartbeat_seq),
                },
            );
        }
    }

    pub fn get(&self, stage_id: StageId) -> Option<StageLivenessSnapshot> {
        let guard = self.inner.read().expect("liveness snapshots lock");
        guard.get(&stage_id).cloned()
    }

    pub fn with_read<R>(&self, f: impl FnOnce(&HashMap<StageId, StageLivenessSnapshot>) -> R) -> R {
        let guard = self.inner.read().expect("liveness snapshots lock");
        f(&guard)
    }

    /// `LivenessSnapshots::with_finished` calls `f` with the activity seconds and the last tick
    /// number of each stage whose heartbeat stopped while its policy was `Active`.
    pub fn with_finished<R>(&self, f: impl FnOnce(&HashMap<StageId, FinishedHeartbeat>) -> R) -> R {
        let guard = self.finished.read().expect("finished activity lock");
        f(&guard)
    }
}

fn stage_liveness_state(
    handler_blocked_ms: Option<DurationMs>,
    config: &HeartbeatConfig,
) -> StageLivenessState {
    match handler_blocked_ms.map(|held| u128::from(held.0)) {
        Some(held) if held >= config.handler_stall_threshold.as_millis() => {
            StageLivenessState::Stalled
        }
        Some(held) if held >= config.handler_warn_threshold.as_millis() => {
            StageLivenessState::Suspect
        }
        _ => StageLivenessState::Healthy,
    }
}

pub fn new_liveness_snapshots() -> LivenessSnapshots {
    LivenessSnapshots::new()
}

pub struct HeartbeatHandle {
    pub state: Arc<HeartbeatState>,
    cancel: watch::Sender<bool>,
    task: tokio::task::AbortHandle,
}

struct LivenessEntry {
    snapshots: LivenessSnapshots,
    stage_id: StageId,
    state: Arc<HeartbeatState>,
    execution: RuntimeExecution,
}

impl LivenessEntry {
    fn publish(&self, snapshot: StageLivenessSnapshot) {
        self.snapshots.upsert(self.stage_id, snapshot);
    }
}

impl Drop for LivenessEntry {
    fn drop(&mut self) {
        let kept = (self.execution.heartbeat_policy_for(self.stage_id)
            == HeartbeatExecutionPolicy::Active)
            .then(|| self.state.activity_seconds());
        self.snapshots.finish(self.stage_id, kept);
    }
}

/// `note_merge_wait` marks the stage as waiting on the first quiet input of `wait`. When `wait` is
/// `None`, it clears that mark.
pub fn note_merge_wait(
    heartbeat: Option<&HeartbeatHandle>,
    wait: Option<&crate::messaging::upstream_subscription::MergeWaitState>,
) {
    let Some(heartbeat) = heartbeat else {
        return;
    };
    match wait {
        Some(wait) => heartbeat
            .state
            .mark_waiting_on_quiet_input(wait.quiet_inputs.first().map(|(id, _)| *id)),
        None => heartbeat.state.clear_quiet_input_wait(),
    }
}

impl HeartbeatHandle {
    pub fn cancel(&self) {
        self.cancel.send_replace(true);
        self.task.abort();
    }

    #[cfg(test)]
    pub(crate) fn unsampled(state: Arc<HeartbeatState>) -> Self {
        Self {
            state,
            cancel: watch::channel(false).0,
            task: tokio::spawn(async {}).abort_handle(),
        }
    }
}

impl Drop for HeartbeatHandle {
    fn drop(&mut self) {
        // Stop the optional sampler promptly when its stage owner is dropped.
        self.cancel();
    }
}

pub fn spawn_heartbeat(
    stage_id: StageId,
    stage_name: String,
    instrumentation: Arc<StageInstrumentation>,
    liveness_snapshots: LivenessSnapshots,
    state: Arc<HeartbeatState>,
    config: HeartbeatConfig,
    runtime_execution: RuntimeExecution,
) -> HeartbeatHandle {
    let (cancel, mut cancel_rx) = watch::channel(false);
    let state_for_task = state.clone();
    let entry = config.enabled.then(|| LivenessEntry {
        snapshots: liveness_snapshots,
        stage_id,
        state: state.clone(),
        execution: runtime_execution.clone(),
    });

    let task = tokio::spawn(async move {
        let Some(entry) = entry else {
            return;
        };
        let mut heartbeat_seq = SeqNo(0);

        loop {
            tokio::select! {
                _ = tokio::time::sleep(config.interval) => {
                    // FLOWIP-120n: DormantUntilLive spawns the task but emits
                    // nothing; re-query per tick so emission starts once the
                    // stage's frontier crosses to live.
                    if runtime_execution.heartbeat_policy_for(stage_id)
                        != HeartbeatExecutionPolicy::Active
                    {
                        continue;
                    }

                    heartbeat_seq.0 = heartbeat_seq.0.saturating_add(1);

                    let activity = state_for_task.current_activity();
                    let handler_blocked_ms = state_for_task.handler_blocked_ms();
                    let processing_upstream = state_for_task.processing_upstream();

                    let liveness_state = stage_liveness_state(handler_blocked_ms, &config);
                    let stable_state_for_tick = match liveness_state {
                        StageLivenessState::Healthy => None,
                        StageLivenessState::Suspect => Some(EdgeLivenessState::Suspect),
                        StageLivenessState::Stalled => Some(EdgeLivenessState::Stalled),
                    };

                    // Update the in-memory registry on every tick.
                    let processing_below_warn =
                        handler_blocked_ms.is_some() && stable_state_for_tick.is_none();
                    let edges_snapshot: Vec<EdgeLivenessSnapshot> = state_for_task
                        .edges
                        .iter()
                        .enumerate()
                        .map(|(index, edge)| {
                            let idle_ms = state_for_task.edge_idle_ms(index);
                            let last_reader_seq = state_for_task.edge_reader_seq(index);
                            let last_event_id = state_for_task.edge_last_event_id(index);

                            let state_for_registry = if let Some(state) = stable_state_for_tick {
                                state
                            } else if processing_below_warn
                                && processing_upstream.is_some_and(|u| u == edge.upstream)
                            {
                                // Keep the active upstream edge healthy while an event is in-flight.
                                EdgeLivenessState::Healthy
                            } else if idle_ms.0 >= config.idle_threshold.as_millis() as u64 {
                                EdgeLivenessState::Idle
                            } else {
                                EdgeLivenessState::Healthy
                            };

                            EdgeLivenessSnapshot {
                                upstream: edge.upstream,
                                reader: stage_id,
                                state: state_for_registry,
                                idle_ms,
                                last_reader_seq,
                                last_event_id,
                            }
                        })
                        .collect();

                    entry.publish(StageLivenessSnapshot {
                        stage_id,
                        stage_name: stage_name.clone(),
                        heartbeat_seq,
                        activity,
                        activity_seconds: state_for_task.activity_seconds(),
                        handler_blocked_ms,
                        liveness_state,
                        unit_activity: state_for_task.unit_activity(stage_id, &stage_name),
                        edges: edges_snapshot,
                    });

                    // A busy or poisoned lock leaves this optional identity unavailable.
                    let last_consumed_event_id = match state_for_task.last_consumed_event_id.try_lock() {
                        Ok(event_id) => *event_id,
                        Err(_) => None,
                    };
                    let last_output_event_id = match state_for_task.last_output_event_id.try_lock() {
                        Ok(event_id) => *event_id,
                        Err(_) => None,
                    };
                    instrumentation.observe(ObservationRecord::StageHeartbeat {
                        activity,
                        handler_blocked_ms,
                        last_consumed_event_id,
                        last_output_event_id,
                    });
                }
                changed = cancel_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    if *cancel_rx.borrow() {
                        break;
                    }
                }
            }
        }
    });

    let abort = task.abort_handle();
    drop(task);
    HeartbeatHandle {
        state,
        cancel,
        task: abort,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::{ResumeControl, RuntimeMode};
    use crate::metrics::instrumentation::StageInstrumentation;
    use async_trait::async_trait;
    use obzenflow_core::event::context::StageType;
    use obzenflow_core::journal::archive::{ReplayArchive, ReplayError};
    use obzenflow_core::journal::reader::JournalReader;
    use obzenflow_core::journal::{ArchiveStatus, StatusDerivation};
    use obzenflow_core::{ChainEvent, ReaderGeneration};
    use std::path::{Path, PathBuf};

    fn live_execution() -> RuntimeExecution {
        RuntimeExecution::new(RuntimeMode::Live, None)
    }

    #[test]
    fn an_upsert_during_a_read_is_recorded_not_dropped() {
        let snapshots = LivenessSnapshots::new();
        let stage = StageId::new();
        let (holding_tx, holding_rx) = std::sync::mpsc::channel();
        let (written_tx, written_rx) = std::sync::mpsc::channel();
        let reader = {
            let snapshots = snapshots.clone();
            std::thread::spawn(move || {
                snapshots.with_read(|_| {
                    holding_tx.send(()).unwrap();
                    // A non-waiting writer returns here; a waiting one times out.
                    if let Err(error) = written_rx.recv_timeout(Duration::from_millis(200)) {
                        eprintln!("the writer waited for this reader: {error}");
                    }
                });
            })
        };
        holding_rx.recv().unwrap();
        let writer = {
            let snapshots = snapshots.clone();
            std::thread::spawn(move || {
                snapshots.upsert(
                    stage,
                    StageLivenessSnapshot {
                        stage_id: stage,
                        stage_name: "postgres".into(),
                        heartbeat_seq: SeqNo(1),
                        activity: StageActivity::Polling,
                        activity_seconds: StageActivitySeconds::default(),
                        handler_blocked_ms: None,
                        liveness_state: StageLivenessState::Healthy,
                        unit_activity: HashMap::new(),
                        edges: Vec::new(),
                    },
                );
                if written_tx.send(()).is_err() {
                    eprintln!("the reader stopped waiting before this write");
                }
            })
        };
        reader.join().unwrap();
        writer.join().unwrap();
        assert!(
            snapshots.get(stage).is_some(),
            "a heartbeat that met a reader must still publish"
        );
    }

    #[tokio::test]
    async fn dropping_heartbeat_cancels_work_that_is_not_polling_the_cancel_channel() {
        let (cancel, _cancel_rx) = watch::channel(false);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (terminated_tx, terminated_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _termination = terminated_tx;
            started_tx.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        let handle = HeartbeatHandle {
            state: HeartbeatState::new(Vec::new()),
            cancel,
            task: task.abort_handle(),
        };
        started_rx.await.unwrap();
        drop(handle);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), terminated_rx)
                .await
                .expect("dropping the stage heartbeat must interrupt pending work")
                .is_err()
        );
        assert!(task.await.unwrap_err().is_cancelled());
    }

    /// Metadata-only archive stub; the resume strategy reads
    /// `max_recorded_generation` (default 0) and never touches readers here.
    struct StubArchive;

    #[async_trait]
    impl ReplayArchive for StubArchive {
        async fn open_source_reader(
            &self,
            _stage_key: &str,
            _expected_type: StageType,
        ) -> Result<Box<dyn JournalReader<ChainEvent>>, ReplayError> {
            unimplemented!("not used in heartbeat tests")
        }

        async fn open_effect_history(
            &self,
            _stage_key: &str,
        ) -> Result<Box<dyn JournalReader<ChainEvent>>, ReplayError> {
            unimplemented!("not used in heartbeat tests")
        }

        fn source_data_journal_path(&self, _stage_key: &str) -> Result<PathBuf, ReplayError> {
            unimplemented!("not used in heartbeat tests")
        }

        fn archive_flow_id(&self) -> &str {
            "flow_stub"
        }

        fn archived_stage_id(&self, _stage_key: &str) -> Result<StageId, ReplayError> {
            unimplemented!("not used in heartbeat tests")
        }

        fn archive_status(&self) -> ArchiveStatus {
            ArchiveStatus::Cancelled
        }

        fn status_derivation(&self) -> StatusDerivation {
            StatusDerivation {
                terminal_events_found: 1,
                chosen: ArchiveStatus::Cancelled,
                warning: None,
            }
        }

        fn allow_incomplete_archive(&self) -> bool {
            false
        }

        fn source_stage_keys(&self) -> Vec<String> {
            Vec::new()
        }

        fn recorded_source_eof(
            &self,
            _stage_key: &str,
        ) -> Option<obzenflow_core::event::payloads::flow_control_payload::EofKind> {
            unimplemented!("not used in heartbeat tests")
        }

        fn archive_path(&self) -> &Path {
            Path::new("stub-archive")
        }

        fn claim_continuation(
            &self,
            _: obzenflow_core::FlowId,
            _: &obzenflow_core::journal::factory::CurrentRunLocator,
        ) -> Result<(), ReplayError> {
            unimplemented!("not used in heartbeat tests")
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn processing_edge_stays_healthy_while_inflight_below_warn_threshold() {
        tokio::time::pause();

        let upstream = StageId::new();
        let stage_id = StageId::new();

        let state = HeartbeatState::new(vec![upstream]);
        let liveness_snapshots: LivenessSnapshots = new_liveness_snapshots();

        let config = HeartbeatConfig {
            interval: Duration::from_secs(1),
            handler_warn_threshold: Duration::from_secs(30),
            handler_stall_threshold: Duration::from_secs(120),
            idle_threshold: Duration::from_secs(6),
            enabled: true,
        };

        let handle = spawn_heartbeat(
            stage_id,
            "test_stage".to_string(),
            Arc::new(StageInstrumentation::new()),
            liveness_snapshots.clone(),
            state.clone(),
            config,
            live_execution(),
        );

        tokio::task::yield_now().await;

        let event_id = EventId::new();
        state.record_data_read(upstream, event_id);
        let _processing = HeartbeatProcessingGuard::new(state.clone(), Some(upstream), event_id);

        // Advance past idle_threshold but stay under warn threshold.
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::task::yield_now().await;

        let mut snapshot = None;
        for _ in 0..3 {
            snapshot = liveness_snapshots.get(stage_id);
            if snapshot.is_some() {
                break;
            }
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        let snapshot = snapshot.expect("stage liveness snapshot present");
        let edge = snapshot
            .edges
            .iter()
            .find(|e| e.upstream == upstream)
            .expect("edge snapshot present");

        assert_eq!(
            edge.state,
            EdgeLivenessState::Healthy,
            "active edge should remain Healthy while processing is in-flight"
        );

        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stage_activity_reflects_draining_mode_when_not_processing() {
        tokio::time::pause();

        let upstream = StageId::new();
        let stage_id = StageId::new();

        let state = HeartbeatState::new(vec![upstream]);
        let liveness_snapshots: LivenessSnapshots = new_liveness_snapshots();

        let config = HeartbeatConfig {
            interval: Duration::from_secs(1),
            handler_warn_threshold: Duration::from_secs(30),
            handler_stall_threshold: Duration::from_secs(120),
            idle_threshold: Duration::from_secs(6),
            enabled: true,
        };

        let handle = spawn_heartbeat(
            stage_id,
            "test_stage".to_string(),
            Arc::new(StageInstrumentation::new()),
            liveness_snapshots.clone(),
            state.clone(),
            config,
            live_execution(),
        );

        tokio::task::yield_now().await;

        state.mark_draining();
        let mut snapshot = None;
        for _ in 0..3 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            snapshot = liveness_snapshots.get(stage_id);
            if snapshot.is_some() {
                break;
            }
        }
        let snapshot = snapshot.expect("stage liveness snapshot present");
        assert!(
            matches!(snapshot.activity, StageActivity::Draining),
            "expected Draining when not processing in drain mode"
        );

        handle.cancel();
    }

    /// FLOWIP-120n: under resume the heartbeat task spawns dormant and emits
    /// nothing until the stage's frontier crosses to live.
    #[tokio::test(flavor = "current_thread")]
    async fn dormant_heartbeat_emits_only_after_stage_goes_live() {
        tokio::time::pause();

        let upstream = StageId::new();
        let stage_id = StageId::new();

        let state = HeartbeatState::new(vec![upstream]);
        let liveness_snapshots: LivenessSnapshots = new_liveness_snapshots();

        // StubArchive's max recorded generation is 0, so the run enters
        // generation 1 and every stage starts DormantUntilLive.
        let exec = RuntimeExecution::new(RuntimeMode::Resume, Some(Arc::new(StubArchive)));
        let control = exec.resume_control().expect("resume control").clone();
        assert_eq!(
            exec.heartbeat_policy_for(stage_id),
            HeartbeatExecutionPolicy::DormantUntilLive
        );

        let config = HeartbeatConfig {
            interval: Duration::from_secs(1),
            handler_warn_threshold: Duration::from_secs(30),
            handler_stall_threshold: Duration::from_secs(120),
            idle_threshold: Duration::from_secs(6),
            enabled: true,
        };

        let handle = spawn_heartbeat(
            stage_id,
            "test_stage".to_string(),
            Arc::new(StageInstrumentation::new()),
            liveness_snapshots.clone(),
            state.clone(),
            config,
            exec,
        );

        tokio::task::yield_now().await;

        // Dormant ticks emit nothing.
        for _ in 0..3 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert!(
            liveness_snapshots.get(stage_id).is_none(),
            "dormant heartbeat must not publish liveness"
        );

        // Crossing the frontier flips the per-tick answer to Active.
        control.record_generation_boundary(stage_id, ReaderGeneration(1));
        let mut snapshot = None;
        for _ in 0..3 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            snapshot = liveness_snapshots.get(stage_id);
            if snapshot.is_some() {
                break;
            }
        }
        assert!(
            snapshot.is_some(),
            "heartbeat must start emitting once the stage is live"
        );

        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_heartbeat_removes_liveness_entry() {
        tokio::time::pause();
        let stage_id = StageId::new();
        let liveness_snapshots = new_liveness_snapshots();
        let handle = spawn_heartbeat(
            stage_id,
            "test_stage".to_string(),
            Arc::new(StageInstrumentation::new()),
            liveness_snapshots.clone(),
            HeartbeatState::new(vec![StageId::new()]),
            HeartbeatConfig {
                interval: Duration::from_secs(1),
                handler_warn_threshold: Duration::from_secs(30),
                handler_stall_threshold: Duration::from_secs(120),
                idle_threshold: Duration::from_secs(6),
                enabled: true,
            },
            live_execution(),
        );
        for _ in 0..3 {
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        tokio::task::yield_now().await;
        assert!(liveness_snapshots.get(stage_id).is_some());
        handle.cancel();
        tokio::task::yield_now().await;
        assert!(liveness_snapshots.get(stage_id).is_none());
    }

    /// FLOWIP-095d: a canonical-merge quiet-input wait is idle-by-rule and
    /// names the awaited input; processing or polling clears it.
    #[test]
    fn waiting_on_quiet_input_names_the_awaited_upstream_and_clears() {
        let upstream = StageId::new();
        let state = HeartbeatState::new(vec![upstream]);

        state.mark_waiting_on_quiet_input(Some(upstream));
        match state.current_activity() {
            StageActivity::WaitingOnQuietInput { upstream: named } => {
                assert_eq!(named, Some(upstream));
            }
            other => panic!("expected WaitingOnQuietInput, got {other:?}"),
        }

        state.mark_polling();
        assert!(matches!(state.current_activity(), StageActivity::Polling));

        state.mark_waiting_on_quiet_input(Some(upstream));
        state.mark_processing(Some(upstream), EventId::default());
        assert!(matches!(
            state.current_activity(),
            StageActivity::Processing { .. }
        ));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn waiting_stage_reports_waiting_to_retry() {
        let upstream = StageId::new();
        let state = HeartbeatState::new(vec![upstream]);
        let _processing =
            HeartbeatProcessingGuard::new(state.clone(), Some(upstream), EventId::new());
        tokio::time::advance(Duration::from_secs(5)).await;
        let holds = crate::effects::InputHolds::new(Vec::new(), Some(state.clone()));
        let wait =
            tokio::spawn(async move { holds.wait_to_retry(Duration::from_secs(60), None).await });
        tokio::task::yield_now().await;

        assert!(matches!(
            state.current_activity(),
            StageActivity::WaitingToRetry
        ));
        tokio::time::advance(Duration::from_secs(30)).await;
        assert_eq!(state.handler_blocked_ms(), None);

        tokio::time::advance(Duration::from_secs(30)).await;
        wait.await.expect("the wait ends");
        assert!(matches!(
            state.current_activity(),
            StageActivity::Processing {
                elapsed_ms: DurationMs(5_000),
                ..
            }
        ));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn waiting_input_edge_reports_idle() {
        let upstream = StageId::new();
        let stage_id = StageId::new();
        let state = HeartbeatState::new(vec![upstream]);
        let snapshots = new_liveness_snapshots();
        let handle = spawn_heartbeat(
            stage_id,
            "waiting_stage".to_string(),
            Arc::new(StageInstrumentation::new()),
            snapshots.clone(),
            state.clone(),
            HeartbeatConfig {
                interval: Duration::from_secs(1),
                handler_warn_threshold: Duration::from_secs(30),
                handler_stall_threshold: Duration::from_secs(120),
                idle_threshold: Duration::from_secs(6),
                enabled: true,
            },
            live_execution(),
        );
        tokio::task::yield_now().await;
        let event_id = EventId::new();
        state.record_data_read(upstream, event_id);
        let _processing = HeartbeatProcessingGuard::new(state.clone(), Some(upstream), event_id);
        let holds = crate::effects::InputHolds::new(Vec::new(), Some(state.clone()));
        let wait =
            tokio::spawn(async move { holds.wait_to_retry(Duration::from_secs(150), None).await });

        for _ in 0..140 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }

        let snapshot = snapshots.get(stage_id).expect("liveness snapshot");
        assert!(matches!(snapshot.activity, StageActivity::WaitingToRetry));
        assert_eq!(snapshot.handler_blocked_ms, None);
        assert!(snapshot
            .edges
            .iter()
            .all(|edge| edge.state == EdgeLivenessState::Idle));
        wait.abort();
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn heartbeat_limiter_wait_counts_waiting_for_limiter() {
        let state = HeartbeatState::new(Vec::new());
        let _processing = HeartbeatProcessingGuard::new(state.clone(), None, EventId::new());
        tokio::time::advance(Duration::from_secs(1)).await;
        let holds = crate::effects::InputHolds::new(Vec::new(), Some(state.clone()));
        let wait = tokio::spawn(async move {
            holds
                .wait_for_limiter(
                    &"limited".into(),
                    &ControlSurface::SourcePoll,
                    tokio::time::sleep(Duration::from_secs(3)),
                )
                .await
        });
        tokio::task::yield_now().await;
        assert!(matches!(
            state.current_activity(),
            StageActivity::WaitingForLimiter
        ));

        tokio::time::advance(Duration::from_secs(3)).await;
        wait.await.expect("the wait ends");
        let seconds = state.activity_seconds();
        assert_eq!(seconds.get(StageActivityKind::WaitingForLimiter), 3.0);
        assert_eq!(seconds.get(StageActivityKind::Processing), 1.0);
        assert!(matches!(
            state.current_activity(),
            StageActivity::Processing {
                elapsed_ms: DurationMs(1_000),
                ..
            }
        ));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn call_ended_counts_calling_seconds() {
        let state = HeartbeatState::new(Vec::new());
        let _processing = HeartbeatProcessingGuard::new(state.clone(), None, EventId::new());
        tokio::time::advance(Duration::from_secs(1)).await;
        {
            let _calling = CallGuard::new(state.clone());
            tokio::time::advance(Duration::from_secs(3)).await;
        }
        tokio::time::advance(Duration::from_secs(1)).await;

        let seconds = state.activity_seconds();
        assert_eq!(seconds.get(StageActivityKind::Calling), 3.0);
        assert_eq!(seconds.get(StageActivityKind::Processing), 2.0);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn call_dropped_restores_processing() {
        let state = HeartbeatState::new(Vec::new());
        let _processing = HeartbeatProcessingGuard::new(state.clone(), None, EventId::new());
        let holds = crate::effects::InputHolds::new(Vec::new(), Some(state.clone()));
        let call = tokio::spawn(async move {
            crate::effects::RepeatableEffectOperation::new(std::future::pending)
                .with_input_holds(holds)
                .execute()
                .await
        });
        tokio::task::yield_now().await;
        assert!(matches!(
            state.current_activity(),
            StageActivity::Calling { .. }
        ));

        tokio::time::advance(Duration::from_secs(2)).await;
        call.abort();
        assert!(call.await.expect_err("the call is dropped").is_cancelled());
        assert!(matches!(
            state.current_activity(),
            StageActivity::Processing {
                elapsed_ms: DurationMs(2_000),
                ..
            }
        ));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn call_hold_past_warn_returns_suspect() {
        let upstream = StageId::new();
        let stage_id = StageId::new();
        let state = HeartbeatState::new(vec![upstream]);
        let snapshots = new_liveness_snapshots();
        let handle = spawn_heartbeat(
            stage_id,
            "calling_stage".to_string(),
            Arc::new(StageInstrumentation::new()),
            snapshots.clone(),
            state.clone(),
            HeartbeatConfig {
                interval: Duration::from_secs(1),
                handler_warn_threshold: Duration::from_secs(30),
                handler_stall_threshold: Duration::from_secs(120),
                idle_threshold: Duration::from_secs(6),
                enabled: true,
            },
            live_execution(),
        );
        tokio::task::yield_now().await;
        let event_id = EventId::new();
        state.record_data_read(upstream, event_id);
        let _processing = HeartbeatProcessingGuard::new(state.clone(), Some(upstream), event_id);
        let _calling = CallGuard::new(state.clone());

        for _ in 0..31 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }

        let snapshot = snapshots.get(stage_id).expect("liveness snapshot");
        assert!(matches!(snapshot.activity, StageActivity::Calling { .. }));
        assert_eq!(snapshot.liveness_state, StageLivenessState::Suspect);
        assert!(snapshot
            .edges
            .iter()
            .all(|edge| edge.state == EdgeLivenessState::Suspect));
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn credit_wait_during_call_moves_hold() {
        let state = HeartbeatState::new(Vec::new());
        let _processing = HeartbeatProcessingGuard::new(state.clone(), None, EventId::new());
        tokio::time::advance(Duration::from_secs(1)).await;
        let _calling = CallGuard::new(state.clone());
        tokio::time::advance(Duration::from_secs(2)).await;
        {
            let _credit = PolicyWaitGuard::new(state.clone(), PolicyWait::Credit);
            tokio::time::advance(Duration::from_secs(10)).await;
        }

        assert!(matches!(
            state.current_activity(),
            StageActivity::Calling {
                elapsed_ms: DurationMs(3_000),
                ..
            }
        ));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn heartbeat_ended_keeps_activity_seconds() {
        let stage_id = StageId::new();
        let state = HeartbeatState::new(Vec::new());
        let snapshots = new_liveness_snapshots();
        let handle = spawn_heartbeat(
            stage_id,
            "sink".to_string(),
            Arc::new(StageInstrumentation::new()),
            snapshots.clone(),
            state.clone(),
            HeartbeatConfig {
                interval: Duration::from_secs(1),
                ..HeartbeatConfig::default()
            },
            live_execution(),
        );
        tokio::task::yield_now().await;
        let processing = HeartbeatProcessingGuard::new(state.clone(), None, EventId::new());
        tokio::time::advance(Duration::from_millis(1_500)).await;
        tokio::task::yield_now().await;
        assert!(snapshots.get(stage_id).is_some());
        tokio::time::advance(Duration::from_millis(500)).await;
        drop(processing);
        state.mark_completed();
        drop(handle);
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        assert!(snapshots.get(stage_id).is_none());
        let kept = snapshots
            .with_finished(|finished| finished.get(&stage_id).copied())
            .expect("the ended stage keeps its activity seconds");
        assert_eq!(
            kept.activity_seconds.get(StageActivityKind::Processing),
            2.0
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn edge_after_stall_reports_healthy() {
        let upstream = StageId::new();
        let stage_id = StageId::new();
        let state = HeartbeatState::new(vec![upstream]);
        let snapshots = new_liveness_snapshots();
        let handle = spawn_heartbeat(
            stage_id,
            "reader".to_string(),
            Arc::new(StageInstrumentation::new()),
            snapshots.clone(),
            state.clone(),
            HeartbeatConfig {
                interval: Duration::from_secs(1),
                handler_warn_threshold: Duration::from_secs(30),
                handler_stall_threshold: Duration::from_secs(120),
                idle_threshold: Duration::from_secs(6),
                enabled: true,
            },
            live_execution(),
        );
        tokio::task::yield_now().await;
        let event_id = EventId::new();
        state.record_data_read(upstream, event_id);
        let processing = HeartbeatProcessingGuard::new(state.clone(), Some(upstream), event_id);
        let edge_state = || snapshots.get(stage_id).expect("liveness snapshot").edges[0].state;
        let mut states = Vec::new();
        for _ in 0..125 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            states.push(edge_state());
        }
        drop(processing);
        state.record_data_read(upstream, EventId::new());
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        states.push(edge_state());
        states.dedup();

        assert_eq!(
            states,
            [
                EdgeLivenessState::Healthy,
                EdgeLivenessState::Suspect,
                EdgeLivenessState::Stalled,
                EdgeLivenessState::Healthy,
            ]
        );
        handle.cancel();
    }

    fn ticking_heartbeat(
        stage_id: StageId,
        snapshots: &LivenessSnapshots,
    ) -> (Arc<HeartbeatState>, HeartbeatHandle) {
        ticking_heartbeat_in(stage_id, snapshots, live_execution())
    }

    fn ticking_heartbeat_in(
        stage_id: StageId,
        snapshots: &LivenessSnapshots,
        execution: RuntimeExecution,
    ) -> (Arc<HeartbeatState>, HeartbeatHandle) {
        let state = HeartbeatState::new(Vec::new());
        let handle = spawn_heartbeat(
            stage_id,
            "source".to_string(),
            Arc::new(StageInstrumentation::new()),
            snapshots.clone(),
            state.clone(),
            HeartbeatConfig {
                interval: Duration::from_secs(1),
                handler_warn_threshold: Duration::from_secs(30),
                handler_stall_threshold: Duration::from_secs(120),
                idle_threshold: Duration::from_secs(6),
                enabled: true,
            },
            execution,
        );
        (state, handle)
    }

    async fn ticks(count: u32) {
        for _ in 0..count {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn source_hold_past_warn_returns_suspect() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (state, handle) = ticking_heartbeat(stage_id, &snapshots);
        tokio::task::yield_now().await;
        let _poll = HeartbeatProcessingGuard::source_poll(state);

        ticks(31).await;

        let snapshot = snapshots.get(stage_id).expect("liveness snapshot");
        assert_eq!(snapshot.liveness_state, StageLivenessState::Suspect);
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn source_hold_past_stall_returns_stalled() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (state, handle) = ticking_heartbeat(stage_id, &snapshots);
        tokio::task::yield_now().await;
        let _poll = HeartbeatProcessingGuard::source_poll(state);

        ticks(121).await;

        let snapshot = snapshots.get(stage_id).expect("liveness snapshot");
        assert_eq!(snapshot.liveness_state, StageLivenessState::Stalled);
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn heartbeat_ended_keeps_tick_count() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (_state, handle) = ticking_heartbeat(stage_id, &snapshots);
        tokio::task::yield_now().await;
        ticks(3).await;

        drop(handle);
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }

        let kept = snapshots
            .with_finished(|finished| finished.get(&stage_id).copied())
            .expect("the ended stage keeps its heartbeat");
        assert_eq!(kept.heartbeat_seq, Some(SeqNo(3)));
    }

    fn effect_surface(effect_type: &str) -> ControlSurface {
        ControlSurface::of_call(
            StageType::Transform,
            &obzenflow_core::event::EffectType::new(effect_type),
        )
    }

    fn unit_reading(
        snapshots: &LivenessSnapshots,
        stage_id: StageId,
        surface: &ControlSurface,
        activity: UnitActivity,
    ) -> Option<bool> {
        let unit = ControlUnit::of_fact(stage_id, Some("source"), &"source".into(), surface);
        snapshots
            .get(stage_id)?
            .unit_activity
            .get(&(unit, activity))
            .copied()
    }

    async fn ticking_holds(
        stage_id: StageId,
        snapshots: &LivenessSnapshots,
    ) -> (crate::effects::InputHolds, HeartbeatHandle) {
        let (state, handle) = ticking_heartbeat(stage_id, snapshots);
        tokio::task::yield_now().await;
        (
            crate::effects::InputHolds::new(Vec::new(), Some(state)),
            handle,
        )
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn limiter_wait_across_tick_returns_waiting() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (holds, handle) = ticking_holds(stage_id, &snapshots).await;
        let wait = tokio::spawn(async move {
            let permit = tokio::time::sleep(Duration::from_secs(5));
            holds
                .wait_for_limiter(&"source".into(), &ControlSurface::SourcePoll, permit)
                .await
        });
        tokio::task::yield_now().await;

        ticks(2).await;

        assert_eq!(
            unit_reading(
                &snapshots,
                stage_id,
                &ControlSurface::SourcePoll,
                UnitActivity::WaitingForLimiter
            ),
            Some(true)
        );
        wait.abort();
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn short_wait_between_ticks_published() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (state, handle) = ticking_heartbeat(stage_id, &snapshots);
        tokio::task::yield_now().await;
        let _poll = HeartbeatProcessingGuard::source_poll(state.clone());
        tokio::time::advance(Duration::from_millis(200)).await;
        let limiter = PolicyWaitGuard::new(state.clone(), PolicyWait::Limiter);
        tokio::time::advance(Duration::from_millis(500)).await;
        drop(limiter);

        tokio::time::advance(Duration::from_millis(300)).await;
        tokio::task::yield_now().await;

        let snapshot = snapshots.get(stage_id).expect("liveness snapshot");
        assert!(!matches!(
            snapshot.activity,
            StageActivity::WaitingForLimiter
        ));
        assert_eq!(
            snapshot
                .activity_seconds
                .get(StageActivityKind::WaitingForLimiter),
            0.5
        );
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn limiter_ready_permit_skips_mark() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (holds, handle) = ticking_holds(stage_id, &snapshots).await;
        holds
            .wait_for_limiter(
                &"source".into(),
                &ControlSurface::SourcePoll,
                std::future::ready(()),
            )
            .await;

        ticks(1).await;

        let snapshot = snapshots.get(stage_id).expect("liveness snapshot");
        assert!(
            snapshot.unit_activity.is_empty(),
            "{:?}",
            snapshot.unit_activity
        );
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn probe_mark_after_drop_returns_zero() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (holds, handle) = ticking_holds(stage_id, &snapshots).await;
        drop(holds.mark_probe(&"source".into(), &ControlSurface::SourcePoll));

        ticks(1).await;

        assert_eq!(
            unit_reading(
                &snapshots,
                stage_id,
                &ControlSurface::SourcePoll,
                UnitActivity::ProbeInProgress
            ),
            Some(false)
        );
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn other_unit_during_wait_returns_zero() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (holds, handle) = ticking_holds(stage_id, &snapshots).await;
        let email = holds.clone();
        let sms = tokio::spawn(async move {
            let permit = tokio::time::sleep(Duration::from_secs(10));
            holds
                .wait_for_limiter(&"source".into(), &effect_surface("notify.sms"), permit)
                .await
        });
        let email = tokio::spawn(async move {
            let permit = tokio::time::sleep(Duration::from_millis(500));
            email
                .wait_for_limiter(&"source".into(), &effect_surface("notify.email"), permit)
                .await
        });
        tokio::task::yield_now().await;

        ticks(2).await;

        assert_eq!(
            unit_reading(
                &snapshots,
                stage_id,
                &effect_surface("notify.email"),
                UnitActivity::WaitingForLimiter
            ),
            Some(false)
        );
        assert_eq!(
            unit_reading(
                &snapshots,
                stage_id,
                &effect_surface("notify.sms"),
                UnitActivity::WaitingForLimiter
            ),
            Some(true)
        );
        email.await.expect("the email wait ends");
        sms.abort();
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn unit_activity_ended_heartbeat_removed() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (holds, handle) = ticking_holds(stage_id, &snapshots).await;
        let _probe = holds.mark_probe(&"source".into(), &ControlSurface::SourcePoll);
        ticks(1).await;
        assert!(snapshots.get(stage_id).is_some());

        drop(handle);
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }

        assert!(snapshots.get(stage_id).is_none());
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn unit_activity_suppressed_heartbeat_omitted() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let replay = RuntimeExecution::new(RuntimeMode::Replay, None);
        let (state, handle) = ticking_heartbeat_in(stage_id, &snapshots, replay);
        tokio::task::yield_now().await;
        let holds = crate::effects::InputHolds::new(Vec::new(), Some(state));
        let _probe = holds.mark_probe(&"source".into(), &ControlSurface::SourcePoll);

        ticks(3).await;

        assert!(snapshots.get(stage_id).is_none());
        handle.cancel();
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn stage_breaker_wait_reports_waiting_to_retry() {
        let stage_id = StageId::new();
        let snapshots = new_liveness_snapshots();
        let (holds, handle) = ticking_holds(stage_id, &snapshots).await;
        let wait = tokio::spawn(async move {
            holds
                .wait_for_breaker(
                    &"source".into(),
                    &ControlSurface::SourcePoll,
                    Duration::from_secs(10),
                )
                .await
        });
        tokio::task::yield_now().await;

        ticks(2).await;

        let snapshot = snapshots.get(stage_id).expect("liveness snapshot");
        assert!(
            matches!(snapshot.activity, StageActivity::WaitingToRetry),
            "{:?}",
            snapshot.activity
        );
        wait.abort();
        handle.cancel();
    }

    fn ended_heartbeat_seconds(
        execution: RuntimeExecution,
        crossed: Option<&ResumeControl>,
    ) -> (StageId, LivenessSnapshots) {
        let stage_id = StageId::new();
        let state = HeartbeatState::new(Vec::new());
        let snapshots = new_liveness_snapshots();
        let handle = spawn_heartbeat(
            stage_id,
            "sink".to_string(),
            Arc::new(StageInstrumentation::new()),
            snapshots.clone(),
            state.clone(),
            HeartbeatConfig {
                interval: Duration::from_secs(2),
                ..HeartbeatConfig::default()
            },
            execution,
        );
        if let Some(control) = crossed {
            control.record_generation_boundary(stage_id, ReaderGeneration(1));
        }
        let processing = HeartbeatProcessingGuard::new(state.clone(), None, EventId::new());
        drop(processing);
        state.mark_completed();
        drop(handle);
        (stage_id, snapshots)
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn heartbeat_ended_before_tick_keeps_seconds() {
        let (stage_id, snapshots) = ended_heartbeat_seconds(live_execution(), None);
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        assert!(snapshots.get(stage_id).is_none());
        assert!(snapshots.with_finished(|finished| finished.contains_key(&stage_id)));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn dormant_heartbeat_ended_keeps_nothing() {
        let execution = RuntimeExecution::new(RuntimeMode::Resume, Some(Arc::new(StubArchive)));
        let (stage_id, snapshots) = ended_heartbeat_seconds(execution, None);
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        assert!(!snapshots.with_finished(|finished| finished.contains_key(&stage_id)));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn dormant_heartbeat_crossed_keeps_seconds() {
        let execution = RuntimeExecution::new(RuntimeMode::Resume, Some(Arc::new(StubArchive)));
        let control = execution.resume_control().expect("resume control").clone();
        let (stage_id, snapshots) = ended_heartbeat_seconds(execution, Some(&control));
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        assert!(snapshots.with_finished(|finished| finished.contains_key(&stage_id)));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn heartbeat_nested_waits_restore_prior_state() {
        let state = HeartbeatState::new(Vec::new());
        let _processing = HeartbeatProcessingGuard::new(state.clone(), None, EventId::new());
        let retry = PolicyWaitGuard::new(state.clone(), PolicyWait::Retry);
        tokio::time::advance(Duration::from_secs(2)).await;
        let limiter = PolicyWaitGuard::new(state.clone(), PolicyWait::Limiter);
        tokio::time::advance(Duration::from_secs(1)).await;
        drop(limiter);
        assert!(matches!(
            state.current_activity(),
            StageActivity::WaitingToRetry
        ));

        tokio::time::advance(Duration::from_secs(1)).await;
        drop(retry);
        assert!(matches!(
            state.current_activity(),
            StageActivity::Processing { .. }
        ));
        let seconds = state.activity_seconds();
        assert_eq!(seconds.get(StageActivityKind::WaitingToRetry), 3.0);
        assert_eq!(seconds.get(StageActivityKind::WaitingForLimiter), 1.0);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn heartbeat_credit_wait_counts_backpressured() {
        let state = HeartbeatState::new(Vec::new());
        tokio::time::advance(Duration::from_secs(1)).await;
        let credit = PolicyWaitGuard::new(state.clone(), PolicyWait::Credit);
        assert!(matches!(
            state.current_activity(),
            StageActivity::Backpressured
        ));

        tokio::time::advance(Duration::from_secs(2)).await;
        drop(credit);
        assert!(matches!(state.current_activity(), StageActivity::Polling));
        let seconds = state.activity_seconds();
        assert_eq!(seconds.get(StageActivityKind::Backpressured), 2.0);
        assert_eq!(seconds.get(StageActivityKind::Polling), 1.0);
    }

    #[test]
    fn end_wait_concurrent_tick_excludes_wait() {
        let state = HeartbeatState::new(Vec::new());
        let _poll = HeartbeatProcessingGuard::source_poll(state.clone());
        let retry = PolicyWaitGuard::new(state.clone(), PolicyWait::Retry);
        std::thread::sleep(Duration::from_millis(50));
        let tick = state
            .handler_entered_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let ending = std::thread::spawn(move || drop(retry));
        while state.waits[PolicyWait::Retry.index()].try_lock().is_ok() {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(20));
        let activity = state.handler_activity.load(Ordering::Acquire);
        drop(tick);
        ending.join().expect("the wait ends");
        assert_eq!(activity, HANDLER_ACTIVITY_WAITING_TO_RETRY);
        let held = state
            .handler_blocked_ms()
            .expect("the poll holds its input");
        assert!(held < DurationMs(50), "{held:?}");
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn heartbeat_snapshot_includes_open_state() {
        let state = HeartbeatState::new(Vec::new());
        let _poll = HeartbeatProcessingGuard::source_poll(state.clone());
        tokio::time::advance(Duration::from_millis(1_500)).await;
        assert_eq!(
            state.activity_seconds().get(StageActivityKind::Processing),
            1.5
        );
        assert!(matches!(
            state.current_activity(),
            StageActivity::Processing { .. }
        ));
    }
}
