// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::backpressure_drain::{drain_one_pending, DrainOutcome, DrainRequest, PendingOutput};
use super::control_resolution::{
    await_signal_gate, resolve_control_event, resolve_forward_control_event, ControlAction,
    ControlResolution, ControlResolutionInputs,
};
use super::flow_context_factory::make_flow_context;
use crate::backpressure::{
    BackpressurePlan, BackpressureReader, BackpressureRegistry, BackpressureWriter, StallEpisode,
};
use crate::feed_plan::{FactVisibility, OutcomeContract, PayloadTypeDescriptor};
use crate::id_conversions::StageIdExt;
use crate::messaging::upstream_subscription::EofOutcome;
use crate::metrics::instrumentation::StageInstrumentation;
use crate::pipeline::config::CycleGuardConfig;
use crate::pipeline::MaxIterations;
use crate::stages::common::backpressure_activity_pulse::BackpressureActivityPulse;
use crate::stages::common::control_strategies::{ProcessingContext, SignalDecision, SignalGate};
use crate::stages::common::cycle_guard::CycleGuard;
use crate::supervised_base::publication;
use async_trait::async_trait;
use obzenflow_core::event::identity::JournalWriterId;
use obzenflow_core::event::payloads::execution_payload::{
    BackpressureFact, CircuitBreakerFact, ExecutionPayload,
};
use obzenflow_core::event::{ChainEvent, ChainEventFactory, ChainPayload, JournalEvent};
use obzenflow_core::id::JournalId;
use obzenflow_core::journal::journal_error::JournalError;
use obzenflow_core::journal::journal_owner::JournalOwner;
use obzenflow_core::journal::reader::JournalReader;
use obzenflow_core::journal::AppendOptions;
use obzenflow_core::journal::Journal;
use obzenflow_core::{FlowId, JournalRecord, MiddlewareExecutionScope, SccId, StageId, WriterId};
use obzenflow_topology::{TopologyBuilder, TypeHintInfo};
use serde_json::json;
use std::collections::VecDeque;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use ulid::Ulid;

#[derive(Debug)]
struct FixedActionStrategy {
    eof: SignalDecision,
    drain: SignalDecision,
    other: SignalDecision,
}

impl SignalGate for FixedActionStrategy {
    fn handle_eof(
        &self,
        _envelope: &JournalRecord<ChainPayload>,
        _ctx: &mut ProcessingContext,
    ) -> SignalDecision {
        self.eof.clone()
    }

    fn handle_watermark(
        &self,
        _envelope: &JournalRecord<ChainPayload>,
        _ctx: &mut ProcessingContext,
    ) -> SignalDecision {
        self.other.clone()
    }

    fn handle_checkpoint(
        &self,
        _envelope: &JournalRecord<ChainPayload>,
        _ctx: &mut ProcessingContext,
    ) -> SignalDecision {
        self.other.clone()
    }

    fn handle_drain(
        &self,
        _envelope: &JournalRecord<ChainPayload>,
        _ctx: &mut ProcessingContext,
    ) -> SignalDecision {
        self.drain.clone()
    }
}

#[derive(Debug)]
struct PauseEofOnceStrategy;

impl SignalGate for PauseEofOnceStrategy {
    fn handle_eof(
        &self,
        _envelope: &JournalRecord<ChainPayload>,
        ctx: &mut ProcessingContext,
    ) -> SignalDecision {
        if ctx.custom_state.contains_key("paused_eof_once") {
            return SignalDecision::Continue;
        }

        ctx.custom_state
            .insert("paused_eof_once".to_string(), "true".to_string());
        SignalDecision::Pause(Duration::from_millis(1))
    }
}

fn entry_point_config(external: StageId) -> CycleGuardConfig {
    CycleGuardConfig {
        max_iterations: MaxIterations::new(30),
        scc_id: SccId::from_ulid(Ulid::from(0u128)),
        external_upstreams: [external].into_iter().collect(),
        internal_upstreams: std::collections::HashSet::new(),
        is_entry_point: true,
        scc_internal_edges: Vec::new(),
    }
}

#[test]
fn resolve_control_event_entry_point_suppresses_non_terminal_forwarded_eof() {
    let upstream = StageId::new_const(1);
    let forwarded_origin = StageId::new_const(2);

    let eof = ChainEventFactory::eof_event(WriterId::from(forwarded_origin), true);
    let envelope = JournalRecord::new(JournalWriterId::new(), eof);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let strategy = FixedActionStrategy {
        eof: SignalDecision::Continue,
        drain: SignalDecision::Continue,
        other: SignalDecision::Continue,
    };

    let cfg = entry_point_config(upstream);
    let mut guard = CycleGuard::new(MaxIterations::new(30), cfg.scc_id, true, "t");

    let resolution = resolve_control_event(
        signal,
        &envelope,
        &strategy,
        &mut crate::stages::common::control_strategies::ProcessingContext::new(),
        ControlResolutionInputs {
            cycle_config: Some(&cfg),
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(upstream),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );

    assert_eq!(
        resolution,
        ControlResolution::Ready(ControlAction::Suppress)
    );
}

#[test]
fn resolve_control_event_entry_point_buffers_external_terminal_eof() {
    let upstream = StageId::new_const(1);

    let eof = ChainEventFactory::eof_event(WriterId::from(upstream), true);
    let envelope = JournalRecord::new(JournalWriterId::new(), eof);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let strategy = FixedActionStrategy {
        eof: SignalDecision::Continue,
        drain: SignalDecision::Continue,
        other: SignalDecision::Continue,
    };

    let cfg = entry_point_config(upstream);
    let mut guard = CycleGuard::new(MaxIterations::new(30), cfg.scc_id, true, "t");

    let resolution = resolve_control_event(
        signal,
        &envelope,
        &strategy,
        &mut crate::stages::common::control_strategies::ProcessingContext::new(),
        ControlResolutionInputs {
            cycle_config: Some(&cfg),
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(upstream),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );

    assert_eq!(
        resolution,
        ControlResolution::Ready(ControlAction::BufferAtEntryPoint { is_drain: false })
    );
}

#[test]
fn resolve_control_event_entry_point_suppresses_internal_terminal_eof() {
    let external = StageId::new_const(1);
    let internal = StageId::new_const(2);

    let eof = ChainEventFactory::eof_event(WriterId::from(internal), true);
    let envelope = JournalRecord::new(JournalWriterId::new(), eof);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let strategy = FixedActionStrategy {
        eof: SignalDecision::Continue,
        drain: SignalDecision::Continue,
        other: SignalDecision::Continue,
    };

    let cfg = entry_point_config(external);
    let mut guard = CycleGuard::new(MaxIterations::new(30), cfg.scc_id, true, "t");

    let resolution = resolve_control_event(
        signal,
        &envelope,
        &strategy,
        &mut crate::stages::common::control_strategies::ProcessingContext::new(),
        ControlResolutionInputs {
            cycle_config: Some(&cfg),
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(internal),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );

    assert_eq!(
        resolution,
        ControlResolution::Ready(ControlAction::Suppress)
    );
}

#[test]
fn resolve_control_event_drain_respects_stage_policy() {
    let stage = StageId::new_const(1);

    let drain = ChainEventFactory::drain_event(WriterId::from(stage));
    let envelope = JournalRecord::new(JournalWriterId::new(), drain);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let strategy = FixedActionStrategy {
        eof: SignalDecision::Continue,
        drain: SignalDecision::Continue,
        other: SignalDecision::Continue,
    };

    let mut guard = CycleGuard::new(
        MaxIterations::new(30),
        SccId::from_ulid(Ulid::from(0u128)),
        false,
        "t",
    );

    let terminal = resolve_control_event(
        signal,
        &envelope,
        &strategy,
        &mut crate::stages::common::control_strategies::ProcessingContext::new(),
        ControlResolutionInputs {
            cycle_config: None,
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(stage),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );
    assert_eq!(
        terminal,
        ControlResolution::Ready(ControlAction::ForwardAndDrain)
    );

    let non_terminal = resolve_control_event(
        signal,
        &envelope,
        &strategy,
        &mut crate::stages::common::control_strategies::ProcessingContext::new(),
        ControlResolutionInputs {
            cycle_config: None,
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(stage),
            contract_reader_count: 1,
            drain_is_terminal: false,
        },
    );
    assert_eq!(
        non_terminal,
        ControlResolution::Ready(ControlAction::Forward)
    );
}

#[test]
fn resolve_forward_control_event_notes_cycle_eof_before_resolving() {
    let upstream = StageId::new_const(1);
    let eof = ChainEventFactory::eof_event(WriterId::from(upstream), true);
    let envelope = JournalRecord::new(JournalWriterId::new(), eof);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let eof_outcome = EofOutcome {
        stage_id: upstream,
        stage_name: "u".to_string(),
        reader_index: 0,
        eof_count: 1,
        total_readers: 2,
        is_final: false,
        worst_kind: None,
        worst_cause: None,
    };

    let mut guard = CycleGuard::new(
        MaxIterations::new(30),
        SccId::from_ulid(Ulid::from(0u128)),
        false,
        "t",
    );

    let resolution = resolve_forward_control_event(
        signal,
        &envelope,
        ControlResolutionInputs {
            cycle_config: None,
            cycle_guard: Some(&mut guard),
            eof_outcome: Some(&eof_outcome),
            upstream_stage: Some(upstream),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );

    assert_eq!(resolution, ControlAction::ForwardAndDrain);
    assert!(guard.has_seen_all_upstream_eofs(1));
}

#[test]
fn resolve_forward_control_event_does_not_note_non_terminal_forwarded_eof() {
    let upstream = StageId::new_const(1);
    let forwarded_origin = StageId::new_const(2);

    let eof = ChainEventFactory::eof_event(WriterId::from(forwarded_origin), true);
    let envelope = JournalRecord::new(JournalWriterId::new(), eof);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let mut guard = CycleGuard::new(
        MaxIterations::new(30),
        SccId::from_ulid(Ulid::from(0u128)),
        false,
        "t",
    );

    let resolution = resolve_forward_control_event(
        signal,
        &envelope,
        ControlResolutionInputs {
            cycle_config: None,
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(upstream),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );

    assert_eq!(resolution, ControlAction::Forward);
    assert!(!guard.has_seen_all_upstream_eofs(1));
}

#[tokio::test]
async fn the_signal_gate_can_only_delay_a_signal() {
    let upstream = StageId::new_const(1);
    let eof = ChainEventFactory::eof_event(WriterId::from(upstream), true);
    let envelope = JournalRecord::new(JournalWriterId::new(), eof);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let mut processing_ctx = crate::stages::common::control_strategies::ProcessingContext::new();
    let started = std::time::Instant::now();
    await_signal_gate(
        signal,
        &envelope,
        &PauseEofOnceStrategy,
        &mut processing_ctx,
        "gated",
    )
    .await;
    assert!(started.elapsed() >= Duration::from_millis(1));
    assert!(processing_ctx.custom_state.contains_key("paused_eof_once"));

    let continuing = FixedActionStrategy {
        eof: SignalDecision::Continue,
        drain: SignalDecision::Continue,
        other: SignalDecision::Continue,
    };
    await_signal_gate(
        signal,
        &envelope,
        &continuing,
        &mut crate::stages::common::control_strategies::ProcessingContext::new(),
        "gated",
    )
    .await;
}

#[test]
fn resolve_control_event_delay_does_not_note_cycle_guard() {
    let upstream = StageId::new_const(1);

    let eof = ChainEventFactory::eof_event(WriterId::from(upstream), true);
    let envelope = JournalRecord::new(JournalWriterId::new(), eof);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let strategy = FixedActionStrategy {
        eof: SignalDecision::Pause(Duration::from_millis(1)),
        drain: SignalDecision::Continue,
        other: SignalDecision::Continue,
    };

    let mut guard = CycleGuard::new(
        MaxIterations::new(30),
        SccId::from_ulid(Ulid::from(0u128)),
        false,
        "t",
    );

    let resolution = resolve_control_event(
        signal,
        &envelope,
        &strategy,
        &mut crate::stages::common::control_strategies::ProcessingContext::new(),
        ControlResolutionInputs {
            cycle_config: None,
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(upstream),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );

    assert_eq!(
        resolution,
        ControlResolution::Pause(Duration::from_millis(1))
    );
    assert!(!guard.has_seen_all_upstream_eofs(1));
}

#[test]
fn resolve_control_event_delay_then_reconsult_notes_cycle_guard_on_second_pass() {
    let upstream = StageId::new_const(1);

    let eof = ChainEventFactory::eof_event(WriterId::from(upstream), true);
    let envelope = JournalRecord::new(JournalWriterId::new(), eof);
    let signal = match &envelope.payload {
        ChainPayload::FlowControl(payload) => payload,
        _ => unreachable!(),
    };

    let strategy = PauseEofOnceStrategy;

    let mut guard = CycleGuard::new(
        MaxIterations::new(30),
        SccId::from_ulid(Ulid::from(0u128)),
        false,
        "t",
    );

    let mut processing_ctx = crate::stages::common::control_strategies::ProcessingContext::new();

    let first_pass = resolve_control_event(
        signal,
        &envelope,
        &strategy,
        &mut processing_ctx,
        ControlResolutionInputs {
            cycle_config: None,
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(upstream),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );
    assert_eq!(
        first_pass,
        ControlResolution::Pause(Duration::from_millis(1))
    );
    assert!(
        !guard.has_seen_all_upstream_eofs(1),
        "Delay pass must not note upstream EOF"
    );

    let second_pass = resolve_control_event(
        signal,
        &envelope,
        &strategy,
        &mut processing_ctx,
        ControlResolutionInputs {
            cycle_config: None,
            cycle_guard: Some(&mut guard),
            eof_outcome: None,
            upstream_stage: Some(upstream),
            contract_reader_count: 1,
            drain_is_terminal: true,
        },
    );
    assert_eq!(
        second_pass,
        ControlResolution::Ready(ControlAction::ForwardAndDrain)
    );
    assert!(
        guard.has_seen_all_upstream_eofs(1),
        "forward pass must note upstream EOF"
    );
}

#[derive(Debug)]
struct CreditCheckingJournal {
    records: Mutex<Vec<JournalRecord<ChainPayload>>>,
    id: JournalId,
    owner: JournalOwner,
    writer: BackpressureWriter,
    expected_credit_at_append: u64,
    appended: Mutex<Vec<ChainEvent>>,
    gate: Option<Arc<CommitGate>>,
}

#[derive(Clone, Copy, Debug)]
enum CommitResult {
    Committed,
    Rejected,
    Indeterminate,
}

#[derive(Debug)]
struct CommitGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    result: CommitResult,
}

impl CreditCheckingJournal {
    fn new(
        owner: JournalOwner,
        writer: BackpressureWriter,
        expected_credit_at_append: u64,
    ) -> Self {
        Self {
            id: JournalId::new(),
            owner,
            writer,
            expected_credit_at_append,
            records: Mutex::new(Vec::new()),
            appended: Mutex::new(Vec::new()),
            gate: None,
        }
    }

    fn appended(&self) -> Vec<ChainEvent> {
        self.appended
            .lock()
            .expect("CreditCheckingJournal: poisoned lock")
            .clone()
    }
}

#[async_trait]
impl obzenflow_core::journal::JournalStorage<ChainEvent> for CreditCheckingJournal {
    fn storage_id(&self) -> &JournalId {
        &self.id
    }

    fn storage_owner(&self) -> Option<&JournalOwner> {
        Some(&self.owner)
    }

    async fn storage_append_group(
        &self,
        _group_id: &str,
        events: Vec<ChainEvent>,
        mut options: AppendOptions<ChainEvent>,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        let events = events
            .into_iter()
            .enumerate()
            .map(|(index, event)| options.capture.prepare(index, event))
            .collect::<Vec<_>>();
        assert_eq!(
            self.writer.min_downstream_credit(),
            self.expected_credit_at_append
        );
        if let Some(gate) = &self.gate {
            gate.entered.notify_one();
            gate.release.notified().await;
            match gate.result {
                CommitResult::Committed => {}
                CommitResult::Rejected => return Err(JournalError::Full),
                CommitResult::Indeterminate => {
                    return Err(JournalError::CommitIndeterminate {
                        source: std::io::Error::other("uncertain physical commit").into(),
                    })
                }
            }
        }
        self.appended.lock().unwrap().extend(events.clone());
        let mut records = self.records.lock().unwrap();
        let mut written = Vec::new();
        for event in events {
            let record =
                crate::testing::causal_fixture::commit(self.id, event, &options, &records)?;
            records.push(record.clone());
            written.push(record);
        }
        Ok(written)
    }

    async fn storage_append(
        &self,
        event: ChainEvent,
        mut options: AppendOptions<ChainEvent>,
    ) -> Result<JournalRecord<ChainPayload>, JournalError> {
        let event = options.capture.prepare(0, event);
        let credit = self.writer.min_downstream_credit();
        assert_eq!(credit, self.expected_credit_at_append);

        if let Some(gate) = &self.gate {
            gate.entered.notify_one();
            gate.release.notified().await;
            match gate.result {
                CommitResult::Committed => {}
                CommitResult::Rejected => return Err(JournalError::Full),
                CommitResult::Indeterminate => {
                    return Err(JournalError::CommitIndeterminate {
                        source: std::io::Error::other("uncertain physical commit").into(),
                    })
                }
            }
        }

        self.appended
            .lock()
            .expect("CreditCheckingJournal: poisoned lock")
            .push(event.clone());

        let mut records = self.records.lock().unwrap();
        let record = crate::testing::causal_fixture::commit(self.id, event, &options, &records)?;
        records.push(record.clone());
        Ok(record)
    }

    async fn storage_read_all_unordered(
        &self,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        Ok(Vec::new())
    }

    async fn storage_read_event(
        &self,
        _event_id: &obzenflow_core::event::types::EventId,
    ) -> Result<Option<JournalRecord<ChainPayload>>, JournalError> {
        Ok(None)
    }

    async fn storage_reader_from(
        &self,
        _position: u64,
    ) -> Result<Box<dyn JournalReader<ChainEvent>>, JournalError> {
        Ok(Box::new(NoopReader::<ChainEvent>::default()))
    }

    async fn storage_read_last_n(
        &self,
        _count: usize,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        Ok(Vec::new())
    }
}

struct NoopReader<T: JournalEvent> {
    _marker: std::marker::PhantomData<T>,
}

impl<T: JournalEvent> Default for NoopReader<T> {
    fn default() -> Self {
        Self {
            _marker: std::marker::PhantomData,
        }
    }
}

#[async_trait]
impl<T: JournalEvent> obzenflow_core::journal::JournalStorageReader<T> for NoopReader<T> {
    async fn storage_next(&mut self) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
        Ok(None)
    }

    fn storage_position(&self) -> u64 {
        0
    }
}

#[derive(Debug)]
struct NoopJournal<T: JournalEvent> {
    records: Mutex<Vec<JournalRecord<T::Payload>>>,
    id: JournalId,
    owner: JournalOwner,
    _marker: std::marker::PhantomData<T>,
    append_gate: Option<Arc<CommitGate>>,
}

impl<T: JournalEvent> NoopJournal<T> {
    fn new(owner: JournalOwner) -> Self {
        Self {
            id: JournalId::new(),
            owner,
            _marker: std::marker::PhantomData,
            records: Mutex::new(Vec::new()),
            append_gate: None,
        }
    }
}

#[async_trait]
impl<T: JournalEvent + 'static> obzenflow_core::journal::JournalStorage<T> for NoopJournal<T> {
    fn storage_id(&self) -> &JournalId {
        &self.id
    }

    fn storage_owner(&self) -> Option<&JournalOwner> {
        Some(&self.owner)
    }

    async fn storage_append(
        &self,
        event: T,
        mut options: AppendOptions<T>,
    ) -> Result<JournalRecord<T::Payload>, JournalError> {
        let event = options.capture.prepare(0, event);
        if let Some(gate) = &self.append_gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let mut records = self.records.lock().unwrap();
        let record = crate::testing::causal_fixture::commit(self.id, event, &options, &records)?;
        records.push(record.clone());
        Ok(record)
    }

    async fn storage_read_all_unordered(
        &self,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        Ok(Vec::new())
    }

    async fn storage_read_event(
        &self,
        _event_id: &obzenflow_core::event::types::EventId,
    ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
        Ok(None)
    }

    async fn storage_reader_from(
        &self,
        _position: u64,
    ) -> Result<Box<dyn JournalReader<T>>, JournalError> {
        Ok(Box::new(NoopReader::<T>::default()))
    }

    async fn storage_read_last_n(
        &self,
        _count: usize,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        Ok(Vec::new())
    }
}

fn make_writer_with_window(window: NonZeroU64) -> (StageId, BackpressureWriter) {
    let mut builder = TopologyBuilder::new();
    let s_top = builder.add_stage(Some("s".to_string()));
    builder.add_stage(Some("d".to_string()));
    let topology = builder.build_unchecked().expect("topology");

    let s = StageId::from_topology_id(s_top);

    let plan = BackpressurePlan::disabled().with_stage_enforced(s, window, Duration::from_secs(30));
    let registry = BackpressureRegistry::new(&topology, &plan);

    let writer = registry.writer(s);

    (s, writer)
}

#[tokio::test]
async fn missing_or_saturated_observations_do_not_gate_fact_commit_or_terminal_accounting() {
    use super::output_committer::{CommitOptions, OutputCommitter};
    use crate::execution::{RuntimeExecution, RuntimeMode};
    use crate::metrics::instrumentation::snapshot_stage_accounting;
    use obzenflow_core::event::observability::RuntimeObservability;
    use obzenflow_core::event::observability::*;

    let stage = StageId::new();
    let flow = FlowId::new();
    let event = ChainEventFactory::data_event(
        stage.into(),
        "business.null",
        NonZeroU32::MIN,
        serde_json::Value::Null,
    );
    let journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(NoopJournal::new(JournalOwner::stage(stage)));
    let mut protected = Vec::new();
    for saturated in [false, true] {
        let instrumentation = Arc::new(StageInstrumentation::new());
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        if saturated {
            let scope = CaptureScope {
                flow_id: flow,
                resume_generation: Default::default(),
            };
            execution.observations().activate_scope(scope);
            // Exhaust the bounded retained view using independent owners.
            for _ in 0..4096 {
                let mut packet = ObservabilityContext::new(CaptureStamp {
                    capture_scope: scope,
                    observer: StageId::new().into(),
                    capture_seq: CaptureSeq(1),
                    capture_reason: CaptureReason::Record,
                    observed_at_ms: 1,
                });
                packet.runtime = Some(RuntimeObservability {
                    in_flight: Some(0),
                    ..Default::default()
                });
                assert_eq!(
                    execution.observations().offer(packet),
                    ObservationOffer::Accepted
                );
            }
            instrumentation.bind_observations(flow, stage.into(), &execution);
        }
        let committer = OutputCommitter {
            data_journal: &journal,
            flow_context: None,

            instrumentation: Some(&instrumentation),
            heartbeat_state: None,
            output_contract: None,
            backpressure_writer: None,
            observer_scope: MiddlewareExecutionScope::LiveHandler,
            recovery_unit: None,
        };
        let written = tokio::time::timeout(
            Duration::from_secs(1),
            committer.commit_prebuilt(
                event.clone(),
                None,
                CommitOptions {
                    count_output: true,
                    validate_output_contract: false,
                },
            ),
        )
        .await
        .expect("optional capture cannot delay append acknowledgement")
        .unwrap();
        assert_eq!(written.id(), &event.id);
        assert_eq!(written.payload(), serde_json::Value::Null);
        let before = snapshot_stage_accounting(&instrumentation);
        instrumentation.offer_capture(CaptureReason::Final);
        let after = snapshot_stage_accounting(&instrumentation);
        assert_eq!(
            serde_json::to_value(&before).unwrap(),
            serde_json::to_value(&after).unwrap()
        );
        protected.push(serde_json::to_value(&written.envelope.provenance.event).unwrap());
        assert_eq!(
            execution.observations().snapshot().len(),
            if saturated { 4096 } else { 0 }
        );
    }
    assert_eq!(protected[0], protected[1]);
}

#[tokio::test]
async fn the_data_journal_refuses_an_error_marked_row_under_any_commit_options() {
    use super::output_committer::{CommitOptions, OutputCommitter};
    use obzenflow_core::event::payloads::effect_payload::EffectRecord;
    use obzenflow_core::event::status::processing_status::ErrorKind;

    let stage = StageId::new();
    let journal_impl = Arc::new(NoopJournal::<ChainEvent>::new(JournalOwner::stage(stage)));
    let journal: Arc<dyn Journal<ChainEvent>> = journal_impl.clone();
    let instrumentation = Arc::new(StageInstrumentation::new());
    let committer = OutputCommitter {
        data_journal: &journal,
        flow_context: None,

        instrumentation: Some(&instrumentation),
        heartbeat_state: None,
        output_contract: None,
        backpressure_writer: None,
        observer_scope: MiddlewareExecutionScope::LiveHandler,
        recovery_unit: None,
    };
    let rejected = ChainEventFactory::data_event(
        stage.into(),
        "probe.order",
        NonZeroU32::MIN,
        json!({"customer": null, "id": 2}),
    )
    .mark_as_error("order 2 has no customer", ErrorKind::Validation);
    let failed_call: EffectRecord = serde_json::from_value(json!({
        "cursor": {
            "recorded_flow_id": FlowId::new(),
            "stage_key": "score",
            "input_seq": 1,
            "effect_ordinal": 0
        },
        "descriptor_hash": "fixture",
        "descriptor": {
            "effect_type": "risk.score",
            "label": "score",
            "schema_version": 1,
            "stage_logic_version": "v1",
            "canonical_input_hash": "fixture",
            "binding": {"mode": "portless"}
        },
        "observation": {
            "observation": "execution_failed",
            "authority": "port_return",
            "external_completion": "unknown"
        },
        "outcome": {
            "outcome": "failed",
            "error_type": "timeout",
            "error_message": "risk engine unavailable",
            "retry": "retryable"
        }
    }))
    .expect("effect record");
    let marked_call = ChainEventFactory::execution_event(
        stage.into(),
        ExecutionPayload::EffectRecord(Box::new(failed_call)),
    )
    .mark_as_error("risk engine unavailable", ErrorKind::Remote);

    for event in [rejected, marked_call] {
        for options in [
            CommitOptions::default(),
            CommitOptions {
                count_output: true,
                validate_output_contract: true,
            },
            CommitOptions {
                count_output: false,
                validate_output_contract: false,
            },
        ] {
            let error = committer
                .commit_prebuilt(event.clone(), None, options)
                .await
                .expect_err("an error-marked row is refused");
            assert_eq!(
                error.to_string(),
                format!(
                    "data journal refused error-marked `{}`; a rejected record belongs in the error journal of the stage that rejected it",
                    event.event_type()
                )
            );
        }
    }
    assert!(journal_impl.records.lock().unwrap().is_empty());
    assert_eq!(
        instrumentation
            .events_emitted_total
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

#[tokio::test(start_paused = true)]
async fn fan_out_trickle_acks_never_reset_the_stall_deadline() {
    // One healthy downstream trickling acks, one wedged: the spurious wakes
    // from the healthy edge must not extend the stall episode, and the fact
    // fires at the configured ceiling naming the wedged (limiting) edge.
    let mut builder = TopologyBuilder::new();
    let t_top = builder.add_stage(Some("t".to_string()));
    let k1_top = builder.add_stage(Some("k1".to_string()));
    builder.set_current(t_top);
    let k2_top = builder.add_stage(Some("k2".to_string()));
    let topology = builder.build_unchecked().expect("topology");

    let t = StageId::from_topology_id(t_top);
    let k1 = StageId::from_topology_id(k1_top);
    let k2 = StageId::from_topology_id(k2_top);

    let stall_timeout = Duration::from_secs(30);
    let window = NonZeroU64::new(1).expect("window");
    let plan = BackpressurePlan::disabled()
        .with_edge_enforced(t, k1, window, stall_timeout)
        .with_edge_enforced(t, k2, window, stall_timeout);
    let registry = BackpressureRegistry::new(&topology, &plan);
    let writer = registry.writer(t);
    let healthy_reader = registry.reader(t, k1);

    // Exhaust credit on both edges.
    writer.reserve(1).expect("seed reserve").commit(1);

    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "t",
        t,
        obzenflow_core::event::context::StageType::Transform,
    );
    let data_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(NoopJournal::new(JournalOwner::stage(t)));
    let instrumentation = Arc::new(StageInstrumentation::new());
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();
    let output_contract = output_contract_for_event_type("x");
    pending_outputs.push_back(PendingOutput {
        causal: publication::capture(),
        event: ChainEventFactory::data_event(
            WriterId::from(t),
            "x",
            NonZeroU32::MIN,
            json!({"n": 1}),
        ),
        scope: MiddlewareExecutionScope::LiveHandler,
        held: None,
    });

    let started = tokio::time::Instant::now();
    let mut iterations = 0u32;
    let error = loop {
        iterations += 1;
        assert!(
            iterations < 400,
            "stall never fired: spurious wakes must not reset the anchored deadline"
        );
        if iterations.is_multiple_of(4) {
            // Healthy-edge ack: a spurious wake, since k2 stays at zero credit.
            healthy_reader.ack_consumed(1);
        }
        let pending = pending_outputs.pop_front().expect("requeued pending");
        match drain_one_pending(DrainRequest {
            pending,
            flow_context: &flow_context,
            stage_id: t,
            heartbeat_state: None,
            data_journal: &data_journal,
            pending_parent: None,
            instrumentation: &instrumentation,
            backpressure_writer: &writer,
            backpressure_pulse: &mut pulse,
            backpressure_stall: &mut stall,
            output_contract: Some(&output_contract),
            pending_outputs: &mut pending_outputs,
        })
        .await
        {
            Ok(DrainOutcome::BackedOff) => continue,
            Ok(DrainOutcome::Committed { .. }) => panic!("the wedged edge never frees credit"),
            Err(error) => break error,
        }
    };

    let message = error.to_string();
    assert!(
        message.contains("backpressure.stalled"),
        "unexpected error: {message}"
    );
    assert!(
        message.contains(&k2.to_string()),
        "the fact names the wedged limiting edge: {message}"
    );

    // The episode ran exactly one ceiling: healthy-edge acks neither reset
    // nor extended the anchored deadline.
    let elapsed = started.elapsed();
    assert!(
        elapsed >= stall_timeout && elapsed < stall_timeout + Duration::from_secs(2),
        "continuous stall measured against the anchor, got {elapsed:?}"
    );
}

fn output_contract_for_event_type(event_type: &str) -> OutcomeContract {
    OutcomeContract {
        outputs: vec![PayloadTypeDescriptor {
            event_kind: Some(obzenflow_core::event::payloads::chain_payload::EventKind::Fact),
            type_hint: TypeHintInfo::exact("test::Declared"),
            event_type: Some(event_type.to_string()),
            schema_version: Some(1),
            visibility: FactVisibility::Unrouted,
        }],
    }
}

#[tokio::test]
async fn atomic_group_accounts_every_member_in_its_owned_history() {
    use super::output_committer::{
        AtomicCommitEntry, CommitOptions, OutputCommitter, StageAppendIntent,
    };
    use crate::execution::{RuntimeExecution, RuntimeMode};
    use crate::supervised_base::publication::PublicationScope;
    use obzenflow_core::event::observability::ObservationSource;

    use std::sync::atomic::Ordering;
    let (stage, writer) = make_writer_with_window(NonZeroU64::new(2).unwrap());
    let journal = Arc::new(CreditCheckingJournal::new(
        JournalOwner::stage(stage),
        writer.clone(),
        0,
    ));
    let data_journal: Arc<dyn Journal<ChainEvent>> = journal.clone();
    let instrumentation = Arc::new(StageInstrumentation::new());
    let execution = RuntimeExecution::new(RuntimeMode::Live, None);
    instrumentation.bind_observations(FlowId::new(), stage.into(), &execution);
    let retained = instrumentation.clone();
    let scope = PublicationScope::new();
    let stage_scope = scope.clone();
    let stage_writer = writer.clone();
    let caller = tokio::spawn(async move {
        stage_scope
            .enter(async move {
                let flow_context = make_flow_context(
                    "flow",
                    "flow_id",
                    "stage",
                    stage,
                    obzenflow_core::event::context::StageType::Transform,
                );
                let committer = OutputCommitter {
                    data_journal: &data_journal,
                    flow_context: Some(&flow_context),

                    instrumentation: Some(&retained),
                    heartbeat_state: None,
                    output_contract: None,
                    backpressure_writer: Some(&stage_writer),
                    observer_scope: MiddlewareExecutionScope::LiveHandler,
                    recovery_unit: None,
                };
                let mut entries = vec![AtomicCommitEntry {
                    event: ChainEventFactory::execution_event(
                        stage.into(),
                        ExecutionPayload::CircuitBreaker(CircuitBreakerFact::Closed {
                            unit: "stage".into(),
                            surface: obzenflow_core::metrics::ControlSurface::SourcePoll,
                            success_count: 1,
                            recovery_duration_ms: 1,
                        }),
                    ),
                    options: CommitOptions::default(),
                    intent: StageAppendIntent::FrameworkObservability,
                }];
                for n in 0..2 {
                    entries.push(AtomicCommitEntry {
                        event: ChainEventFactory::data_event(
                            stage.into(),
                            "x",
                            NonZeroU32::MIN,
                            json!({"n":n}),
                        ),
                        options: CommitOptions {
                            count_output: true,
                            validate_output_contract: false,
                        },
                        intent: StageAppendIntent::NormalStageData,
                    });
                }
                entries.push(AtomicCommitEntry {
                    event: ChainEventFactory::eof_event(stage.into(), true),
                    options: CommitOptions::default(),
                    intent: StageAppendIntent::NonDataStageFact,
                });
                committer
                    .commit_atomic_group("atomic-accounting", entries, None)
                    .await
            })
            .await
    });
    caller.await.unwrap().unwrap();
    assert_eq!(journal.appended().len(), 4);
    let rows = journal.appended();
    let selected = crate::metrics::observations::LatestObservationMap::default();
    let mut previous_capture = None;
    for (index, row) in rows.iter().enumerate() {
        let packet = row.envelope.observability.as_ref().unwrap();
        let snapshot = packet.runtime_snapshot.as_ref().unwrap();
        assert_eq!(snapshot.progress.writer_seq, index.min(2) as u64);
        if index > 0 {
            assert_eq!(
                snapshot.progress.last_emitted_event_id,
                Some(rows[index.min(2)].id)
            );
        }
        if let Some(previous) = previous_capture {
            assert!(snapshot.capture.capture_seq > previous);
        }
        previous_capture = Some(snapshot.capture.capture_seq);
        let accounting = &row.runtime.as_ref().unwrap().accounting;
        assert_eq!(accounting.events_emitted_total, index.min(2) as u64);
        selected.select_recorded(packet.clone()).unwrap();
    }
    let snapshot = selected
        .snapshot()
        .into_iter()
        .find_map(|packet| packet.runtime_snapshot)
        .unwrap();
    assert_eq!(snapshot.progress.writer_seq, 2);
    assert_eq!(snapshot.progress.last_emitted_event_id, Some(rows[2].id));
    assert!(execution
        .observations()
        .snapshot()
        .iter()
        .all(|packet| packet.runtime_snapshot.is_none()));
    assert_eq!(
        instrumentation.events_emitted_total.load(Ordering::Relaxed),
        2
    );
    assert_eq!(
        instrumentation.data_writer_seq_by_event_type()
            [&crate::testing::causal_fixture::fact_descriptor("x", 1)]
            .0,
        2
    );
    assert_eq!(writer.min_downstream_credit(), 0);
    scope.close();
    scope.join().await.unwrap();
    assert_eq!(
        instrumentation.events_emitted_total.load(Ordering::Relaxed),
        2
    );
}

fn retry_group(stage: StageId) -> Vec<super::output_committer::AtomicCommitEntry> {
    use super::output_committer::{AtomicCommitEntry, CommitOptions, StageAppendIntent};
    use obzenflow_core::event::payloads::effect_payload::EffectCursor;
    use obzenflow_core::event::payloads::execution_payload::{RecoveryFact, RetryStopReason};

    let cursor = EffectCursor::new("flow", "stage", 1, 0);
    [
        RecoveryFact::RetryScheduled {
            cursor: cursor.clone(),
            next_attempt: 2,
            delay_ms: 250,
        },
        RecoveryFact::RetryScheduled {
            cursor: cursor.clone(),
            next_attempt: 3,
            delay_ms: 250,
        },
        RecoveryFact::RetryExhausted {
            cursor: cursor.clone(),
            total_attempts: 3,
            reason: RetryStopReason::AttemptLimit,
        },
        RecoveryFact::RecoveryCompleted {
            cursor,
            total_attempts: 3,
            backoff_elapsed_ms: 500,
            recovery_elapsed_ms: 900,
        },
    ]
    .into_iter()
    .map(|fact| AtomicCommitEntry {
        event: ChainEventFactory::execution_event(stage.into(), ExecutionPayload::Recovery(fact)),
        options: CommitOptions::default(),
        intent: StageAppendIntent::FrameworkObservability,
    })
    .collect()
}

#[tokio::test]
async fn recovery_group_commit_carries_cumulative_counts() {
    use super::output_committer::OutputCommitter;
    use obzenflow_core::event::payloads::execution_payload::RetryStopReason;
    use obzenflow_core::event::provenance::RetryCallOutcome;

    let unit = obzenflow_core::metrics::ControlSurface::of_call(
        obzenflow_core::event::context::StageType::Transform,
        &"payment.authorize".into(),
    );
    for scope in [
        MiddlewareExecutionScope::LiveEffectBoundary,
        MiddlewareExecutionScope::StrictReplayHandler,
    ] {
        let (stage, writer) = make_writer_with_window(NonZeroU64::new(2).unwrap());
        let journal = Arc::new(CreditCheckingJournal::new(
            JournalOwner::stage(stage),
            writer,
            2,
        ));
        let data_journal: Arc<dyn Journal<ChainEvent>> = journal.clone();
        let instrumentation = Arc::new(StageInstrumentation::new());
        let committer = OutputCommitter {
            data_journal: &data_journal,
            flow_context: None,
            instrumentation: Some(&instrumentation),
            heartbeat_state: None,
            output_contract: None,
            backpressure_writer: None,
            observer_scope: scope,
            recovery_unit: Some(&unit),
        };
        committer
            .commit_atomic_group("retry-progress", retry_group(stage), None)
            .await
            .unwrap();

        let rows = journal.appended();
        let retry = |row: &ChainEvent| {
            row.runtime
                .as_ref()
                .unwrap()
                .accounting
                .control_by_unit
                .iter()
                .find(|entry| entry.surface == unit)
                .map(|counts| counts.retry.clone())
                .unwrap_or_default()
        };
        assert_eq!(
            rows.iter()
                .map(|row| retry(row).scheduled_total)
                .collect::<Vec<_>>(),
            [1, 2, 2, 2],
            "{scope:?}"
        );
        let whole = retry(rows.last().unwrap());
        assert_eq!(
            whole.calls(RetryCallOutcome::GaveUp(RetryStopReason::AttemptLimit)),
            1
        );
        assert_eq!(whole.backoff_ms_total, 500);
        assert_eq!(
            instrumentation
                .snapshot()
                .accounting
                .control_by_unit
                .iter()
                .find(|entry| entry.surface == unit)
                .map(|counts| counts.retry.clone()),
            Some(whole)
        );
    }
}

#[tokio::test]
async fn failed_recovery_append_counts_nothing() {
    use super::output_committer::OutputCommitter;

    let stage = StageId::new();
    let journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(NoopJournal::<ChainEvent>::new(JournalOwner::stage(stage)));
    let instrumentation = Arc::new(StageInstrumentation::new());
    let unit = obzenflow_core::metrics::ControlSurface::of_call(
        obzenflow_core::event::context::StageType::Transform,
        &"payment.authorize".into(),
    );
    let committer = OutputCommitter {
        data_journal: &journal,
        flow_context: None,
        instrumentation: Some(&instrumentation),
        heartbeat_state: None,
        output_contract: None,
        backpressure_writer: None,
        observer_scope: MiddlewareExecutionScope::LiveEffectBoundary,
        recovery_unit: Some(&unit),
    };
    committer
        .commit_atomic_group("retry-progress", retry_group(stage), None)
        .await
        .expect_err("this journal refuses a multi-row group");
    assert!(instrumentation
        .snapshot()
        .accounting
        .control_by_unit
        .is_empty());
}

#[tokio::test]
async fn cancelled_pending_output_retains_commit_accounting_and_reservation() {
    use crate::execution::{RuntimeExecution, RuntimeMode};
    use crate::supervised_base::publication::{is_indeterminate, PublicationScope};
    use obzenflow_core::event::observability::ObservationSource;
    use std::sync::atomic::Ordering;
    for result in [
        CommitResult::Committed,
        CommitResult::Rejected,
        CommitResult::Indeterminate,
    ] {
        let (stage_id, writer) = make_writer_with_window(NonZeroU64::new(1).unwrap());
        let gate = Arc::new(CommitGate {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            result,
        });
        let mut journal =
            CreditCheckingJournal::new(JournalOwner::stage(stage_id), writer.clone(), 0);
        journal.gate = Some(gate.clone());
        let journal = Arc::new(journal);
        let data_journal: Arc<dyn Journal<ChainEvent>> = journal.clone();
        let scope = PublicationScope::new();
        let instrumentation = Arc::new(StageInstrumentation::new());
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        instrumentation.bind_observations(FlowId::new(), stage_id.into(), &execution);
        let stage_scope = scope.clone();
        let stage_instrumentation = instrumentation.clone();
        let stage_writer = writer.clone();
        let caller = tokio::spawn(async move {
            stage_scope
                .enter(async move {
                    let flow_context = make_flow_context(
                        "flow",
                        "flow_id",
                        "stage",
                        stage_id,
                        obzenflow_core::event::context::StageType::Transform,
                    );
                    drain_one_pending(DrainRequest {
                        pending: PendingOutput {
                            causal: publication::capture(),
                            event: ChainEventFactory::data_event(
                                WriterId::from(stage_id),
                                "x",
                                NonZeroU32::MIN,
                                json!({"n":1}),
                            ),
                            scope: MiddlewareExecutionScope::LiveHandler,
                            held: None,
                        },
                        flow_context: &flow_context,
                        stage_id,
                        heartbeat_state: None,
                        data_journal: &data_journal,
                        pending_parent: None,
                        instrumentation: &stage_instrumentation,
                        backpressure_writer: &stage_writer,
                        backpressure_pulse: &mut BackpressureActivityPulse::new(),
                        backpressure_stall: &mut StallEpisode::default(),
                        output_contract: Some(&output_contract_for_event_type("x")),
                        pending_outputs: &mut VecDeque::new(),
                    })
                    .await
                })
                .await
        });
        gate.entered.notified().await;
        assert!(execution
            .observations()
            .snapshot()
            .iter()
            .all(|packet| packet.runtime_snapshot.is_none()));
        scope.close();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert_eq!(writer.min_downstream_credit(), 0);
        assert_eq!(
            instrumentation.events_emitted_total.load(Ordering::Relaxed),
            0
        );
        let mut abandoned_join = Box::pin(scope.join());
        assert!(futures::poll!(abandoned_join.as_mut()).is_pending());
        drop(abandoned_join);
        gate.release.notify_one();
        let settled = scope.join().await;
        match result {
            CommitResult::Committed => {
                settled.unwrap();
                assert_eq!(journal.appended().len(), 1);
                let rows = journal.appended();
                let snapshot = rows[0]
                    .envelope
                    .observability
                    .as_ref()
                    .unwrap()
                    .runtime_snapshot
                    .as_ref()
                    .unwrap();
                assert_eq!(snapshot.progress.writer_seq, 1);
                assert_eq!(snapshot.progress.last_emitted_event_id, Some(rows[0].id));
                assert_eq!(
                    instrumentation.events_emitted_total.load(Ordering::Relaxed),
                    1
                );
                assert_eq!(
                    instrumentation.data_writer_seq_by_event_type()
                        [&crate::testing::causal_fixture::fact_descriptor("x", 1)]
                        .0,
                    1
                );
                assert_eq!(writer.min_downstream_credit(), 0);
            }
            CommitResult::Rejected => {
                assert!(settled.is_err());
                assert!(journal.appended().is_empty());
                assert_eq!(writer.min_downstream_credit(), 1);
            }
            CommitResult::Indeterminate => {
                assert!(is_indeterminate(&settled.unwrap_err()));
                assert_eq!(
                    writer.min_downstream_credit(),
                    0,
                    "uncertain commits cannot refund credit"
                );
            }
        }
    }
}

#[tokio::test]
async fn drain_one_pending_reserves_before_journal_append_and_records_output_for_data() {
    let (stage_id, writer) = make_writer_with_window(NonZeroU64::new(1).expect("window"));

    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        stage_id,
        obzenflow_core::event::context::StageType::Transform,
    );

    let data_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(CreditCheckingJournal::new(
        JournalOwner::stage(stage_id),
        writer.clone(),
        /* expected_credit_at_append */ 0,
    ));

    let instrumentation = Arc::new(StageInstrumentation::new());
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();
    let output_contract = output_contract_for_event_type("x");

    let event = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        "x",
        NonZeroU32::MIN,
        json!({"n": 1}),
    );

    let outcome = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event,
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: Some(&output_contract),
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect("drain_one_pending");

    assert_eq!(outcome, DrainOutcome::Committed { was_data: true });
    assert_eq!(
        instrumentation
            .events_emitted_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn drain_one_pending_accepts_semantic_event_for_versioned_output_contract() {
    let (stage_id, writer) = make_writer_with_window(NonZeroU64::new(1).expect("window"));

    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        stage_id,
        obzenflow_core::event::context::StageType::Transform,
    );

    let data_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(CreditCheckingJournal::new(
        JournalOwner::stage(stage_id),
        writer.clone(),
        /* expected_credit_at_append */ 0,
    ));

    let instrumentation = Arc::new(StageInstrumentation::new());
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();
    let output_contract = output_contract_for_event_type("semantic.test");

    let event = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        "semantic.test",
        NonZeroU32::MIN,
        json!({"n": 1}),
    );

    let outcome = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event,
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: Some(&output_contract),
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect("semantic event should satisfy versioned contract");

    assert_eq!(outcome, DrainOutcome::Committed { was_data: true });
    assert_eq!(
        instrumentation
            .events_emitted_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn drain_one_pending_rejects_undeclared_data_output() {
    let (stage_id, writer) = make_writer_with_window(NonZeroU64::new(1).expect("window"));

    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        stage_id,
        obzenflow_core::event::context::StageType::Transform,
    );

    let data_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(NoopJournal::new(JournalOwner::stage(stage_id)));

    let instrumentation = Arc::new(StageInstrumentation::new());
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();
    let output_contract = output_contract_for_event_type("declared");

    let event = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        "undeclared",
        NonZeroU32::MIN,
        json!({"n": 1}),
    );

    let err = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event,
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: Some(&output_contract),
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect_err("undeclared output must fail closed");

    assert!(
        err.to_string().contains("undeclared"),
        "error should identify undeclared event type: {err}"
    );
    assert_eq!(writer.min_downstream_credit(), 1);
    assert_eq!(
        instrumentation
            .events_emitted_total
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn drain_one_pending_does_not_reserve_for_non_data() {
    let (stage_id, writer) = make_writer_with_window(NonZeroU64::new(1).expect("window"));

    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        stage_id,
        obzenflow_core::event::context::StageType::Transform,
    );

    let data_journal: Arc<dyn Journal<ChainEvent>> = Arc::new(CreditCheckingJournal::new(
        JournalOwner::stage(stage_id),
        writer.clone(),
        /* expected_credit_at_append */ 1,
    ));

    let instrumentation = Arc::new(StageInstrumentation::new());
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();

    let event = ChainEventFactory::drain_event(WriterId::from(stage_id));

    let outcome = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event,
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: None,
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect("drain_one_pending");

    assert_eq!(outcome, DrainOutcome::Committed { was_data: false });
    assert_eq!(
        instrumentation
            .events_emitted_total
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn drain_one_pending_seals_a_local_terminal_at_the_committed_data_frontier() {
    let (stage_id, writer) = make_writer_with_window(NonZeroU64::new(1).expect("window"));
    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        stage_id,
        obzenflow_core::event::context::StageType::Join,
    );
    let journal = Arc::new(CreditCheckingJournal::new(
        JournalOwner::stage(stage_id),
        writer.clone(),
        1,
    ));
    let data_journal: Arc<dyn Journal<ChainEvent>> = journal.clone();
    let instrumentation = Arc::new(StageInstrumentation::new());

    let mut last_fact_id = None;
    for n in 0..5 {
        let fact = ChainEventFactory::data_event(
            WriterId::from(stage_id),
            "test.joined",
            NonZeroU32::MIN,
            json!({"n": n}),
        );
        last_fact_id = Some(fact.id);
        instrumentation
            .record_output_event(&JournalRecord::new(JournalWriterId::new(), fact.clone()));
    }

    let terminal = ChainEventFactory::eof_event_with_kind(
        WriterId::from(stage_id),
        obzenflow_core::event::payloads::flow_control_payload::EofKind::Poison,
    );
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();
    let outcome = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event: terminal,
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: None,
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect("local terminal should seal");
    assert_eq!(outcome, DrainOutcome::Committed { was_data: false });

    let appended = journal.appended();
    assert_eq!(appended.len(), 1);
    let ChainPayload::FlowControl(
        obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::Eof {
            writer_id,
            writer_seq,
            writer_seq_by_event_type,
            last_event_id,
            kind,
            ..
        },
    ) = &appended[0].payload
    else {
        panic!("expected sealed EOF")
    };
    assert_eq!(
        *kind,
        obzenflow_core::event::payloads::flow_control_payload::EofKind::Poison
    );
    assert_eq!(*writer_id, Some(WriterId::from(stage_id)));
    assert_eq!(*writer_seq, Some(obzenflow_core::event::types::SeqNo(5)));
    assert_eq!(
        writer_seq_by_event_type.get(&crate::testing::causal_fixture::fact_descriptor(
            "test.joined",
            1
        )),
        Some(&obzenflow_core::event::types::SeqNo(5))
    );
    assert_eq!(*last_event_id, last_fact_id);
}

#[tokio::test]
async fn drain_one_pending_rejects_conflicting_terminal_frontier_evidence() {
    let (stage_id, writer) = make_writer_with_window(NonZeroU64::new(1).expect("window"));
    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        stage_id,
        obzenflow_core::event::context::StageType::Join,
    );
    let journal = Arc::new(CreditCheckingJournal::new(
        JournalOwner::stage(stage_id),
        writer.clone(),
        1,
    ));
    let data_journal: Arc<dyn Journal<ChainEvent>> = journal.clone();
    let instrumentation = Arc::new(StageInstrumentation::new());
    let fact = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        "test.joined",
        NonZeroU32::MIN,
        json!({"n": 1}),
    );
    instrumentation.record_output_event(&JournalRecord::new(JournalWriterId::new(), fact.clone()));

    let mut terminal = ChainEventFactory::eof_event_with_kind(
        WriterId::from(stage_id),
        obzenflow_core::event::payloads::flow_control_payload::EofKind::Poison,
    );
    if let ChainPayload::FlowControl(
        obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::Eof {
            writer_seq,
            ..
        },
    ) = &mut terminal.payload
    {
        *writer_seq = Some(obzenflow_core::event::types::SeqNo(99));
    }

    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();
    let error = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event: terminal,
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: None,
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect_err("conflicting terminal evidence must fail closed");
    assert!(
        error
            .to_string()
            .contains("conflicts with committed frontier"),
        "unexpected error: {error}"
    );
    assert!(journal.appended().is_empty());

    // Classification is envelope-author based, so a conflicting payload
    // writer cannot disguise a locally authored terminal as forwarded control
    // and bypass the sealing check.
    let foreign_stage = StageId::new();
    let mut terminal = ChainEventFactory::eof_event_with_kind(
        WriterId::from(stage_id),
        obzenflow_core::event::payloads::flow_control_payload::EofKind::Poison,
    );
    if let ChainPayload::FlowControl(
        obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::Eof {
            writer_id,
            ..
        },
    ) = &mut terminal.payload
    {
        *writer_id = Some(WriterId::from(foreign_stage));
    }

    let error = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event: terminal,
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: None,
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect_err("conflicting terminal writer must fail closed");
    assert!(
        error
            .to_string()
            .contains("payload writer conflicts with its stage author"),
        "unexpected error: {error}"
    );
    assert!(journal.appended().is_empty());
}

#[tokio::test]
async fn drain_one_pending_requeues_and_returns_backed_off_when_reserve_fails() {
    if BackpressureWriter::is_bypass_enabled() {
        return;
    }

    let (stage_id, writer) = make_writer_with_window(NonZeroU64::new(1).expect("window"));
    writer.reserve(1).expect("reserve").commit(1);
    assert_eq!(writer.min_downstream_credit(), 0);

    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        stage_id,
        obzenflow_core::event::context::StageType::Transform,
    );

    let data_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(NoopJournal::new(JournalOwner::stage(stage_id)));

    let instrumentation = Arc::new(StageInstrumentation::new());
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();

    let event = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        "x",
        NonZeroU32::MIN,
        json!({"n": 1}),
    );
    let id = event.id;

    let outcome = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event,
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: None,
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect("drain_one_pending");

    assert_eq!(outcome, DrainOutcome::BackedOff);
    assert_eq!(pending_outputs.len(), 1);
    assert_eq!(pending_outputs.front().expect("front").event.id, id);
}

// C7: reconstruction never blocks. A reconstruction-scoped output reserves in
// track mode, so it commits with accounting advanced even at zero credit,
// never anchors a stall episode, and authors no stall fact or poison EOF.
async fn reconstruction_scoped_drain_commits_at_zero_credit(scope: MiddlewareExecutionScope) {
    assert!(scope.is_deterministic_replay());

    let mut builder = TopologyBuilder::new();
    let s_top = builder.add_stage(Some("s".to_string()));
    // The downstream stage exists only to give `s` an outgoing edge for
    // backpressure to gate; its id is never needed here.
    builder.add_stage(Some("d".to_string()));
    let topology = builder.build_unchecked().expect("topology");
    let s = StageId::from_topology_id(s_top);
    let plan = BackpressurePlan::disabled().with_stage_enforced(
        s,
        NonZeroU64::new(1).expect("window"),
        Duration::from_secs(30),
    );
    let registry = BackpressureRegistry::new(&topology, &plan);
    let writer = registry.writer(s);

    // Exhaust the single credit so a live output here would block.
    writer.reserve(1).expect("seed reserve").commit(1);
    assert_eq!(writer.min_downstream_credit(), 0);
    assert_eq!(
        registry
            .metrics_snapshot()
            .stage_writer_seq
            .get(&s)
            .copied(),
        Some(1)
    );

    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        s,
        obzenflow_core::event::context::StageType::Transform,
    );
    let checking = Arc::new(CreditCheckingJournal::new(
        JournalOwner::stage(s),
        writer.clone(),
        /* expected_credit_at_append */ 0,
    ));
    let data_journal: Arc<dyn Journal<ChainEvent>> = checking.clone();
    let instrumentation = Arc::new(StageInstrumentation::new());
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();
    let output_contract = output_contract_for_event_type("x");

    let outcome = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(s),
                "x",
                NonZeroU32::MIN,
                json!({"n": 1}),
            ),
            scope,
            held: None,
        },
        flow_context: &flow_context,
        stage_id: s,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: Some(&output_contract),
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect("reconstruction drain commits");

    // Committed, not requeued, and no stall episode was anchored.
    assert_eq!(outcome, DrainOutcome::Committed { was_data: true });
    assert!(pending_outputs.is_empty(), "reconstruction never requeues");
    assert!(!stall.is_open(), "reconstruction anchors no stall episode");

    // Accounting advanced past the window (track mode), so the resume handoff
    // sees the true in-flight backlog.
    assert_eq!(
        registry
            .metrics_snapshot()
            .stage_writer_seq
            .get(&s)
            .copied(),
        Some(2),
        "track-mode accounting advances even past the window"
    );

    // Only the data event was authored: no `backpressure.stalled` fact and no
    // poison EOF exist under a reconstruction scope.
    let appended = checking.appended();
    assert_eq!(appended.len(), 1, "exactly the data output");
    for event in &appended {
        assert!(
            !matches!(
                &event.payload,
                ChainPayload::Execution(ExecutionPayload::Backpressure(
                    BackpressureFact::Stalled { .. }
                ))
            ),
            "no stall fact under reconstruction"
        );
        assert!(
            !matches!(
                &event.payload,
                ChainPayload::FlowControl(
                    obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::Eof { .. }
                )
            ),
            "no poison EOF under reconstruction"
        );
    }

    // The gate is scope-driven, not credit-driven: a second reconstruction
    // output at still-zero live credit also commits without blocking.
    let outcome2 = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(s),
                "x",
                NonZeroU32::MIN,
                json!({"n": 2}),
            ),
            scope,
            held: None,
        },
        flow_context: &flow_context,
        stage_id: s,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: Some(&output_contract),
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect("second reconstruction drain commits");
    assert_eq!(outcome2, DrainOutcome::Committed { was_data: true });
}

#[tokio::test]
async fn strict_replay_scoped_drain_never_blocks() {
    reconstruction_scoped_drain_commits_at_zero_credit(
        MiddlewareExecutionScope::StrictReplayHandler,
    )
    .await;
}

#[tokio::test]
async fn resume_catch_up_scoped_drain_never_blocks() {
    reconstruction_scoped_drain_commits_at_zero_credit(MiddlewareExecutionScope::ResumeHandler)
        .await;
}

// C7 resume handoff: catch-up-era track-mode commits advance the writer past
// the window, so the first live-scoped output gates on the true recorded
// backlog and starts the stall clock there, not at the handoff.
#[tokio::test]
async fn resume_handoff_first_live_output_gates_on_catch_up_backlog() {
    if BackpressureWriter::is_bypass_enabled() {
        return;
    }

    let mut builder = TopologyBuilder::new();
    let s_top = builder.add_stage(Some("s".to_string()));
    // Downstream stage: gives `s` an outgoing edge to gate. It never acks, so
    // its backlog stays in flight; no reader handle is needed here.
    builder.add_stage(Some("d".to_string()));
    let topology = builder.build_unchecked().expect("topology");
    let s = StageId::from_topology_id(s_top);
    let plan = BackpressurePlan::disabled().with_stage_enforced(
        s,
        NonZeroU64::new(2).expect("window"),
        Duration::from_secs(30),
    );
    let registry = BackpressureRegistry::new(&topology, &plan);
    let writer = registry.writer(s);

    let flow_context = make_flow_context(
        "flow",
        "flow_id",
        "stage",
        s,
        obzenflow_core::event::context::StageType::Transform,
    );
    let data_journal: Arc<dyn Journal<ChainEvent>> =
        Arc::new(NoopJournal::new(JournalOwner::stage(s)));
    let instrumentation = Arc::new(StageInstrumentation::new());
    let mut pulse = BackpressureActivityPulse::new();
    let mut stall = StallEpisode::default();
    let mut pending_outputs = VecDeque::new();
    let output_contract = output_contract_for_event_type("x");

    // Catch-up: three recorded outputs commit in track mode with a downstream
    // that never acks, building a backlog of 3 against a window of 2.
    for n in 0..3 {
        let outcome = drain_one_pending(DrainRequest {
            pending: PendingOutput {
                causal: publication::capture(),
                event: ChainEventFactory::data_event(
                    WriterId::from(s),
                    "x",
                    NonZeroU32::MIN,
                    json!({ "n": n }),
                ),
                scope: MiddlewareExecutionScope::ResumeHandler,
                held: None,
            },
            flow_context: &flow_context,
            stage_id: s,
            heartbeat_state: None,
            data_journal: &data_journal,
            pending_parent: None,
            instrumentation: &instrumentation,
            backpressure_writer: &writer,
            backpressure_pulse: &mut pulse,
            backpressure_stall: &mut stall,
            output_contract: Some(&output_contract),
            pending_outputs: &mut pending_outputs,
        })
        .await
        .expect("catch-up drain commits");
        assert_eq!(outcome, DrainOutcome::Committed { was_data: true });
    }
    assert_eq!(
        registry
            .metrics_snapshot()
            .stage_writer_seq
            .get(&s)
            .copied(),
        Some(3),
        "catch-up accounting reflects the recorded backlog"
    );
    assert!(!stall.is_open(), "no stall episode during catch-up");

    // Handoff: the first live output gates on the true backlog (3 in flight
    // against a window of 2), returns BackedOff, and anchors the stall clock.
    let outcome = drain_one_pending(DrainRequest {
        pending: PendingOutput {
            causal: publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(s),
                "x",
                NonZeroU32::MIN,
                json!({ "n": 99 }),
            ),
            scope: MiddlewareExecutionScope::LiveHandler,
            held: None,
        },
        flow_context: &flow_context,
        stage_id: s,
        heartbeat_state: None,
        data_journal: &data_journal,
        pending_parent: None,
        instrumentation: &instrumentation,
        backpressure_writer: &writer,
        backpressure_pulse: &mut pulse,
        backpressure_stall: &mut stall,
        output_contract: Some(&output_contract),
        pending_outputs: &mut pending_outputs,
    })
    .await
    .expect("handoff drain");
    assert_eq!(
        outcome,
        DrainOutcome::BackedOff,
        "the first live output gates on the catch-up backlog"
    );
    assert!(
        stall.is_open(),
        "the stall clock starts at the first live-scoped block, not the handoff"
    );
}

struct RecordedBacklogHandoff {
    stage: StageId,
    writer: BackpressureWriter,
    reader: BackpressureReader,
    flow_context: obzenflow_core::event::provenance::FlowContext,
    data_journal: Arc<dyn Journal<ChainEvent>>,
    instrumentation: Arc<StageInstrumentation>,
    pulse: BackpressureActivityPulse,
    stall: StallEpisode,
    pending_outputs: VecDeque<PendingOutput>,
    output_contract: OutcomeContract,
}

impl RecordedBacklogHandoff {
    async fn new(recorded: u64) -> Self {
        let mut builder = TopologyBuilder::new();
        let stage_top = builder.add_stage(Some("s".to_string()));
        let downstream_top = builder.add_stage(Some("d".to_string()));
        let topology = builder.build_unchecked().expect("topology");
        let stage = StageId::from_topology_id(stage_top);
        let downstream = StageId::from_topology_id(downstream_top);
        let plan = BackpressurePlan::disabled().with_stage_enforced(
            stage,
            NonZeroU64::new(2).expect("window"),
            Duration::from_secs(30),
        );
        let registry = BackpressureRegistry::new(&topology, &plan);
        let mut handoff = Self {
            stage,
            writer: registry.writer(stage),
            reader: registry.reader(stage, downstream),
            flow_context: make_flow_context(
                "flow",
                "flow_id",
                "stage",
                stage,
                obzenflow_core::event::context::StageType::Transform,
            ),
            data_journal: Arc::new(NoopJournal::new(JournalOwner::stage(stage))),
            instrumentation: Arc::new(StageInstrumentation::new()),
            pulse: BackpressureActivityPulse::new(),
            stall: StallEpisode::default(),
            pending_outputs: VecDeque::new(),
            output_contract: output_contract_for_event_type("x"),
        };
        for n in 0..recorded {
            handoff.pending_outputs.push_back(Self::output(
                stage,
                n,
                MiddlewareExecutionScope::ResumeHandler,
            ));
            let outcome = handoff.drain().await.expect("catch-up drain commits");
            assert_eq!(outcome, DrainOutcome::Committed { was_data: true });
        }
        handoff
    }

    fn output(stage: StageId, n: u64, scope: MiddlewareExecutionScope) -> PendingOutput {
        PendingOutput {
            causal: publication::capture(),
            event: ChainEventFactory::data_event(
                WriterId::from(stage),
                "x",
                NonZeroU32::MIN,
                json!({ "n": n }),
            ),
            scope,
            held: None,
        }
    }

    async fn drain(&mut self) -> Result<DrainOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let pending = self.pending_outputs.pop_front().expect("a queued output");
        drain_one_pending(DrainRequest {
            pending,
            flow_context: &self.flow_context,
            stage_id: self.stage,
            heartbeat_state: None,
            data_journal: &self.data_journal,
            pending_parent: None,
            instrumentation: &self.instrumentation,
            backpressure_writer: &self.writer,
            backpressure_pulse: &mut self.pulse,
            backpressure_stall: &mut self.stall,
            output_contract: Some(&self.output_contract),
            pending_outputs: &mut self.pending_outputs,
        })
        .await
    }

    async fn drain_live(
        &mut self,
    ) -> Result<DrainOutcome, Box<dyn std::error::Error + Send + Sync>> {
        if self.pending_outputs.is_empty() {
            self.pending_outputs.push_back(Self::output(
                self.stage,
                u64::MAX,
                MiddlewareExecutionScope::LiveHandler,
            ));
        }
        self.drain().await
    }
}

#[tokio::test(start_paused = true)]
async fn resume_handoff_waits_while_the_reader_works_through_the_backlog() {
    if BackpressureWriter::is_bypass_enabled() {
        return;
    }

    let mut handoff = RecordedBacklogHandoff::new(40).await;
    let started = tokio::time::Instant::now();
    let mut next_ack = started + Duration::from_secs(20);
    let outcome = loop {
        let outcome = handoff
            .drain_live()
            .await
            .expect("the writer waits while its reader makes progress");
        if outcome != DrainOutcome::BackedOff {
            break outcome;
        }
        if tokio::time::Instant::now() >= next_ack {
            handoff.reader.ack_consumed(5);
            next_ack += Duration::from_secs(20);
        }
    };

    assert_eq!(outcome, DrainOutcome::Committed { was_data: true });
    assert!(
        started.elapsed() >= Duration::from_secs(160),
        "the first live output waited for the whole recorded backlog"
    );
}

#[tokio::test(start_paused = true)]
async fn resume_handoff_stalls_one_ceiling_after_the_reader_stops() {
    if BackpressureWriter::is_bypass_enabled() {
        return;
    }

    let mut handoff = RecordedBacklogHandoff::new(40).await;
    let started = tokio::time::Instant::now();
    let mut next_ack = started + Duration::from_secs(20);
    let mut acks = 0;
    let error = loop {
        match handoff.drain_live().await {
            Ok(DrainOutcome::BackedOff) => {}
            Ok(outcome) => panic!("the reader stopped inside its backlog, yet {outcome:?}"),
            Err(error) => break error,
        }
        if acks < 3 && tokio::time::Instant::now() >= next_ack {
            handoff.reader.ack_consumed(5);
            acks += 1;
            next_ack += Duration::from_secs(20);
        }
    };

    assert!(
        error.to_string().starts_with("backpressure.stalled"),
        "{error}"
    );
    let waited = started.elapsed();
    assert!(
        (Duration::from_secs(90)..Duration::from_secs(91)).contains(&waited),
        "the stall comes one ceiling after the last ack, not after the first miss: {waited:?}"
    );
}

mod delivery_samples {
    use super::*;
    use crate::execution::{RuntimeExecution, RuntimeMode};
    use crate::messaging::DeliveredRecord;
    use crate::metrics::instrumentation::ByStatus;
    use crate::stages::common::supervision::output_committer::{
        AtomicCommitEntry, CommitOptions, OutputCommitter, StageAppendIntent,
    };
    use obzenflow_core::event::context::StageType;
    use obzenflow_core::event::observability::{
        CaptureReason, LatencyPopulation, ObservationSource,
    };
    use obzenflow_core::event::payloads::correlation_payload::CorrelationPayload;
    use obzenflow_core::event::payloads::effect_payload::{
        CallKind, EffectCursor, EffectDescriptor, EffectObservation, EffectOutcomePayload,
        EffectRecord, RetryDisposition,
    };
    use obzenflow_core::event::CorrelationId;
    use obzenflow_core::ingress::{IngressAttemptSeq, IngressContext};
    use std::time::{SystemTime, UNIX_EPOCH};

    type Settled =
        Result<Vec<JournalRecord<ChainPayload>>, Box<dyn std::error::Error + Send + Sync>>;

    struct Stage {
        id: StageId,
        instrumentation: Arc<StageInstrumentation>,
        execution: RuntimeExecution,
    }

    fn stage() -> Stage {
        let id = StageId::new();
        let instrumentation = Arc::new(StageInstrumentation::new());
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        instrumentation.bind_observations(FlowId::new(), id.into(), &execution);
        Stage {
            id,
            instrumentation,
            execution,
        }
    }

    fn journal(gate: Option<Arc<CommitGate>>) -> Arc<CreditCheckingJournal> {
        let (owner, writer) = make_writer_with_window(NonZeroU64::new(2).unwrap());
        let mut journal = CreditCheckingJournal::new(JournalOwner::stage(owner), writer, 2);
        journal.gate = gate;
        Arc::new(journal)
    }

    fn now_ns() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    fn input(entered: Option<Duration>) -> DeliveredRecord<ChainPayload> {
        let mut event = ChainEventFactory::data_event(
            WriterId::from(StageId::new()),
            "order",
            NonZeroU32::MIN,
            json!({}),
        );
        if let Some(ago) = entered {
            let origin = CorrelationPayload {
                entry_time_ns: now_ns() - ago.as_nanos() as u64,
                entry_event_id: event.id,
                metadata: None,
            };
            event.set_single_correlation(CorrelationId::new(), Some(origin));
        }
        DeliveredRecord::from(crate::testing::causal_fixture::committed_input(
            JournalWriterId::from(JournalId::new()),
            event,
        ))
    }

    fn delivered() -> EffectOutcomePayload {
        EffectOutcomePayload::Succeeded {
            output: json!({"ok": true}),
        }
    }

    fn refused() -> EffectOutcomePayload {
        EffectOutcomePayload::Failed {
            error_type: "remote".into(),
            error_message: "refused".to_string(),
            retry: RetryDisposition::NotRetryable,
            cause: None,
            detail: None,
        }
    }

    fn delivery(stage: StageId, input_seq: u64, outcome: EffectOutcomePayload) -> ChainEvent {
        let observation = match outcome {
            EffectOutcomePayload::Failed { .. } => EffectObservation::returned_failure(),
            _ => EffectObservation::returned_success(),
        };
        let record = EffectRecord {
            observation,
            cursor: EffectCursor::new("flow", "sink", input_seq, 0),
            descriptor_hash: "hash".into(),
            descriptor: EffectDescriptor::new("sink.deliver", "deliver", 1, "v1", "input"),
            outcome,
            origin: None,
            call: CallKind::Command,
            request: None,
        };
        ChainEventFactory::execution_event(
            stage.into(),
            ExecutionPayload::EffectRecord(Box::new(record)),
        )
    }

    async fn settle(
        journal: Arc<CreditCheckingJournal>,
        instrumentation: Arc<StageInstrumentation>,
        stage: StageId,
        stage_type: StageType,
        members: Vec<(ChainEvent, DeliveredRecord<ChainPayload>)>,
    ) -> Settled {
        let data_journal: Arc<dyn Journal<ChainEvent>> = journal;
        let flow_context = make_flow_context("flow", "flow_id", "sink", stage, stage_type);
        let committer = OutputCommitter {
            data_journal: &data_journal,
            flow_context: Some(&flow_context),
            instrumentation: Some(&instrumentation),
            heartbeat_state: None,
            output_contract: None,
            backpressure_writer: None,
            observer_scope: MiddlewareExecutionScope::LiveEffectBoundary,
            recovery_unit: None,
        };
        let members = members
            .into_iter()
            .map(|(event, parent)| {
                (
                    AtomicCommitEntry {
                        event,
                        options: CommitOptions::default(),
                        intent: StageAppendIntent::NonDataStageFact,
                    },
                    parent,
                )
            })
            .collect();
        committer
            .commit_group_with_parents("delivery".to_string(), members)
            .await
    }

    fn live(stage: &Stage) -> ByStatus<LatencyPopulation> {
        *stage.instrumentation.latency_samples.read().unwrap()
    }

    fn journaled(record: &ChainEvent) -> Option<LatencyPopulation> {
        record
            .envelope
            .observability
            .as_ref()?
            .runtime
            .as_ref()?
            .latency
            .as_ref()
            .map(|latency| latency.success)
    }

    fn latest_count(stage: &Stage) -> u64 {
        stage
            .execution
            .observations()
            .snapshot()
            .iter()
            .filter_map(|packet| packet.runtime.as_ref()?.latency.as_ref())
            .map(|latency| latency.success.flow_latency_count)
            .max()
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn sink_settlement_live_input_counts_sample() {
        let sink = stage();
        let journal = journal(None);
        let member = (
            delivery(sink.id, 1, delivered()),
            input(Some(Duration::from_millis(30))),
        );
        settle(
            journal.clone(),
            sink.instrumentation.clone(),
            sink.id,
            StageType::Sink,
            vec![member],
        )
        .await
        .unwrap();
        let counted = live(&sink);
        assert_eq!(counted.success.flow_latency_count, 1);
        assert_eq!(counted.error.flow_latency_count, 0);
        assert!(counted.success.flow_latency_sum_nanos >= 30_000_000);
        let record = &journal.appended()[0];
        assert_eq!(journaled(record).unwrap().flow_latency_count, 1);
        assert!(record
            .envelope
            .observability
            .as_ref()
            .unwrap()
            .processing_time
            .is_none());
    }

    #[tokio::test]
    async fn sink_group_settlement_counts_each_input() {
        let sink = stage();
        let journal = journal(None);
        let members = (1..=3)
            .map(|seq| {
                (
                    delivery(sink.id, seq, delivered()),
                    input(Some(Duration::from_millis(5))),
                )
            })
            .collect();
        settle(
            journal.clone(),
            sink.instrumentation.clone(),
            sink.id,
            StageType::Sink,
            members,
        )
        .await
        .unwrap();
        assert_eq!(live(&sink).success.flow_latency_count, 3);
        let counts: Vec<u64> = journal
            .appended()
            .iter()
            .map(|record| journaled(record).unwrap().flow_latency_count)
            .collect();
        assert_eq!(counts, [1, 2, 3]);
    }

    #[tokio::test]
    async fn sink_settlement_missing_payload_counts_nothing() {
        let sink = stage();
        let journal = journal(None);
        settle(
            journal.clone(),
            sink.instrumentation.clone(),
            sink.id,
            StageType::Sink,
            vec![(delivery(sink.id, 1, delivered()), input(None))],
        )
        .await
        .unwrap();
        assert!(live(&sink).is_empty());
        assert!(journaled(&journal.appended()[0]).is_none());
    }

    #[tokio::test]
    async fn transform_effect_record_counts_nothing() {
        let transform = stage();
        let journal = journal(None);
        settle(
            journal.clone(),
            transform.instrumentation.clone(),
            transform.id,
            StageType::Transform,
            vec![(
                delivery(transform.id, 1, delivered()),
                input(Some(Duration::from_millis(5))),
            )],
        )
        .await
        .unwrap();
        assert!(live(&transform).is_empty());
    }

    #[tokio::test]
    async fn sink_refused_delivery_counts_error_latency() {
        let sink = stage();
        let journal = journal(None);
        settle(
            journal.clone(),
            sink.instrumentation.clone(),
            sink.id,
            StageType::Sink,
            vec![(
                delivery(sink.id, 1, refused()),
                input(Some(Duration::from_millis(5))),
            )],
        )
        .await
        .unwrap();
        let counted = live(&sink);
        assert_eq!(counted.success.flow_latency_count, 0);
        assert_eq!(counted.error.flow_latency_count, 1);
        let latency = sink
            .instrumentation
            .capture_observability(CaptureReason::Record)
            .unwrap()
            .runtime
            .unwrap()
            .latency
            .unwrap();
        assert_eq!(latency.error.unwrap().flow_latency_count, 1);
    }

    #[tokio::test]
    async fn sink_failed_append_counts_nothing() {
        for (inputs, result) in [
            (1, CommitResult::Rejected),
            (1, CommitResult::Indeterminate),
            (3, CommitResult::Rejected),
            (3, CommitResult::Indeterminate),
        ] {
            let sink = stage();
            settle(
                journal(None),
                sink.instrumentation.clone(),
                sink.id,
                StageType::Sink,
                vec![(
                    delivery(sink.id, 1, delivered()),
                    input(Some(Duration::from_millis(5))),
                )],
            )
            .await
            .unwrap();
            sink.instrumentation.offer_capture(CaptureReason::Periodic);
            assert_eq!(latest_count(&sink), 1);

            let gate = Arc::new(CommitGate {
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
                result,
            });
            let held = journal(Some(gate.clone()));
            let members = (2..2 + inputs)
                .map(|seq| {
                    (
                        delivery(sink.id, seq, delivered()),
                        input(Some(Duration::from_millis(5))),
                    )
                })
                .collect();
            let append = tokio::spawn(settle(
                held.clone(),
                sink.instrumentation.clone(),
                sink.id,
                StageType::Sink,
                members,
            ));
            gate.entered.notified().await;
            assert_eq!(
                latest_count(&sink),
                1,
                "a pending sample reached the latest map"
            );
            assert_eq!(live(&sink).success.flow_latency_count, 1);
            gate.release.notify_one();
            assert!(append.await.unwrap().is_err());

            assert_eq!(live(&sink).success.flow_latency_count, 1);
            assert_eq!(latest_count(&sink), 1);
            let last = sink
                .instrumentation
                .capture_observability(CaptureReason::Final)
                .unwrap()
                .runtime
                .unwrap()
                .latency
                .unwrap();
            assert_eq!(last.success.flow_latency_count, 1);
        }
    }

    #[tokio::test]
    async fn ingress_record_commit_keeps_acceptance_time() {
        let source = stage();
        let journal = journal(None);
        let data_journal: Arc<dyn Journal<ChainEvent>> = journal.clone();
        let flow_context = make_flow_context(
            "flow",
            "flow_id",
            "orders",
            source.id,
            StageType::InfiniteSource,
        );
        let committer = OutputCommitter {
            data_journal: &data_journal,
            flow_context: Some(&flow_context),
            instrumentation: Some(&source.instrumentation),
            heartbeat_state: None,
            output_contract: None,
            backpressure_writer: None,
            observer_scope: MiddlewareExecutionScope::LiveHandler,
            recovery_unit: None,
        };
        let accepted =
            ChainEventFactory::data_event(source.id.into(), "order", NonZeroU32::MIN, json!({}))
                .with_ingress_context(IngressContext {
                    accepted_at_ns: 1_789_512_042_500_000_000,
                    ingress_key: "orders".into(),
                    batch_index: None,
                    attempt_seq: IngressAttemptSeq(0),
                    request: None,
                });
        let read =
            ChainEventFactory::data_event(source.id.into(), "order", NonZeroU32::MIN, json!({}));
        for event in [accepted, read] {
            committer
                .commit_prebuilt(event, None, CommitOptions::default())
                .await
                .unwrap();
        }
        let records = journal.appended();
        let origin = records[0].correlation_payload().unwrap();
        assert_eq!(origin.entry_time_ns, 1_789_512_042_500_000_000);
        assert_eq!(origin.entry_event_id, records[0].id);
        let committed = records[1].correlation_payload().unwrap();
        assert!(committed.entry_time_ns > 1_789_512_042_500_000_000);
    }
}
