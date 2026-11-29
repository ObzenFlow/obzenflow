// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::identity::OutputPosition;
use super::*;
use crate::backpressure::{BackpressurePlan, BackpressureRegistry};
use crate::commands::AnswersEffect;
use crate::id_conversions::StageIdExt;
use crate::stages::common::handler_error::HandlerError;
use crate::stages::observer::{
    EffectObserver, EffectObserverContext, EffectObserverOutcome, ObserverBinding, ObserverTarget,
    StageObserverBindings, StageObserverBundle,
};
use obzenflow_core::config::LineagePolicy;
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::payloads::execution_payload::ExecutionPayload;
use obzenflow_core::event::provenance::JournalGroupMember;
use obzenflow_core::event::status::processing_status::ProcessingStatus;
use obzenflow_core::event::{ChainPayload, EventKind, JournalEvent, JournalRecord};
use obzenflow_core::journal::AppendOptions;
use obzenflow_core::journal::{ArchiveStatus, JournalError, JournalReader, StatusDerivation};
use obzenflow_core::{
    BoundedBindingEvidence, EventType, JournalId, JournalOwner, JournalWriterId, StageKey,
    TypedPayload,
};
use obzenflow_topology::{TopologyBuilder, TypeHintInfo};
use serde_json::json;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

mod call;
mod current_run;
mod recovery;

#[derive(Debug)]
struct TestAllowAllEffectBoundary;

#[async_trait]
impl EffectBoundary for TestAllowAllEffectBoundary {
    fn supports_sink_groups(&self) -> bool {
        true
    }

    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }
}

fn test_allow_all_effect_boundary() -> Arc<dyn EffectBoundary> {
    Arc::new(TestAllowAllEffectBoundary)
}

#[derive(Debug, Default)]
struct BoundaryEntryCounts {
    repeatable: AtomicUsize,
    single_use: AtomicUsize,
    affine: AtomicUsize,
}

#[derive(Debug)]
struct RecordingEntryPointBoundary {
    counts: Arc<BoundaryEntryCounts>,
}

#[async_trait]
impl EffectBoundary for RecordingEntryPointBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        self.counts.repeatable.fetch_add(1, Ordering::SeqCst);
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        self.counts.single_use.fetch_add(1, Ordering::SeqCst);
        operation.execute().await.into_report(Vec::new())
    }

    async fn around_affine_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: AffineEffectOperation,
    ) -> AffineEffectBoundaryReport {
        self.counts.affine.fetch_add(1, Ordering::SeqCst);
        operation.execute().await.into_report(Vec::new())
    }
}

fn recording_entry_point_boundary() -> (Arc<dyn EffectBoundary>, Arc<BoundaryEntryCounts>) {
    let counts = Arc::new(BoundaryEntryCounts::default());
    (
        Arc::new(RecordingEntryPointBoundary {
            counts: counts.clone(),
        }),
        counts,
    )
}

#[derive(Debug)]
struct CountingAbortBoundary {
    consults: Arc<AtomicUsize>,
}

#[async_trait]
impl EffectBoundary for CountingAbortBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        self.consults.fetch_add(1, Ordering::SeqCst);
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Aborted(EffectAbortReason {
                cause: EffectFailureCause {
                    source: "circuit_breaker".into(),
                    code: "circuit_open".into(),
                },
                message: "reserve path is open".to_string(),
                retry: RetryDisposition::Retryable,
            }),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }
}

type MemoryRecords<T> = Arc<Mutex<Vec<JournalRecord<<T as JournalEvent>::Payload>>>>;

struct MemoryJournal<T: JournalEvent> {
    id: JournalId,
    owner: Option<JournalOwner>,
    events: MemoryRecords<T>,
    fail_group_prefixes: Mutex<Vec<String>>,
    fail_event_types: Mutex<Vec<String>>,
}

impl<T: JournalEvent> MemoryJournal<T> {
    fn new(owner: JournalOwner) -> Self {
        Self {
            id: JournalId::new(),
            owner: Some(owner),
            events: Arc::new(Mutex::new(Vec::new())),
            fail_group_prefixes: Mutex::new(Vec::new()),
            fail_event_types: Mutex::new(Vec::new()),
        }
    }

    fn failing_group(owner: JournalOwner, prefix: impl Into<String>) -> Self {
        Self {
            id: JournalId::new(),
            owner: Some(owner),
            events: Arc::new(Mutex::new(Vec::new())),
            fail_group_prefixes: Mutex::new(vec![prefix.into()]),
            fail_event_types: Mutex::new(Vec::new()),
        }
    }

    fn failing_event(owner: JournalOwner, event_type: impl Into<String>) -> Self {
        Self {
            id: JournalId::new(),
            owner: Some(owner),
            events: Arc::new(Mutex::new(Vec::new())),
            fail_group_prefixes: Mutex::new(Vec::new()),
            fail_event_types: Mutex::new(vec![event_type.into()]),
        }
    }

    fn events(&self) -> Vec<JournalRecord<T::Payload>> {
        self.events.lock().expect("events lock poisoned").clone()
    }
}

struct MemoryJournalReader<T: JournalEvent> {
    events: MemoryRecords<T>,
    position: usize,
}

#[async_trait]
impl<T: JournalEvent + 'static> obzenflow_core::journal::JournalStorageReader<T>
    for MemoryJournalReader<T>
{
    async fn storage_next(&mut self) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
        let next = self
            .events
            .lock()
            .expect("events lock poisoned")
            .get(self.position)
            .cloned();
        if next.is_some() {
            self.position += 1;
        }
        Ok(next)
    }

    fn storage_position(&self) -> u64 {
        self.position as u64
    }

    fn storage_is_at_end(&self) -> bool {
        self.position >= self.events.lock().expect("events lock poisoned").len()
    }
}

struct EmptyJournalReader;

#[async_trait]
impl obzenflow_core::journal::JournalStorageReader<ChainEvent> for EmptyJournalReader {
    async fn storage_next(&mut self) -> Result<Option<JournalRecord<ChainPayload>>, JournalError> {
        Ok(None)
    }

    fn storage_position(&self) -> u64 {
        0
    }

    fn storage_is_at_end(&self) -> bool {
        true
    }
}

#[async_trait]
impl<T: JournalEvent + 'static> obzenflow_core::journal::JournalStorage<T> for MemoryJournal<T> {
    fn storage_id(&self) -> &JournalId {
        &self.id
    }

    fn storage_owner(&self) -> Option<&JournalOwner> {
        self.owner.as_ref()
    }

    async fn storage_append(
        &self,
        event: T,
        mut options: AppendOptions<T>,
    ) -> Result<JournalRecord<T::Payload>, JournalError> {
        let event = options.capture.prepare(0, event);
        let mut failures = self
            .fail_event_types
            .lock()
            .expect("event failures lock poisoned");
        if failures
            .first()
            .is_some_and(|event_type| event_type == event.event_type_name())
        {
            let event_type = failures.remove(0);
            return Err(JournalError::Implementation {
                message: format!("injected append failure for '{event_type}'"),
                source: "test journal rejected event type".into(),
            });
        }
        drop(failures);
        let mut records = self.events.lock().expect("events lock poisoned");
        let envelope = crate::testing::causal_fixture::commit(self.id, event, &options, &records)?;
        records.push(envelope.clone());
        Ok(envelope)
    }

    async fn storage_append_group(
        &self,
        group_id: &str,
        events: Vec<T>,
        mut options: AppendOptions<T>,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        let events = events
            .into_iter()
            .enumerate()
            .map(|(index, event)| options.capture.prepare(index, event))
            .collect::<Vec<_>>();
        let mut failures = self
            .fail_group_prefixes
            .lock()
            .expect("group failures lock poisoned");
        if failures
            .first()
            .is_some_and(|prefix| group_id.starts_with(prefix))
        {
            let prefix = failures.remove(0);
            return Err(JournalError::Implementation {
                message: format!("injected atomic-group failure for '{group_id}'"),
                source: format!("test journal rejected group prefix '{prefix}'").into(),
            });
        }
        drop(failures);
        let size = u32::try_from(events.len()).map_err(|_| JournalError::Implementation {
            message: format!("test group '{group_id}' exceeds u32 member capacity"),
            source: "test group too large".into(),
        })?;
        let mut records = self.events.lock().expect("events lock poisoned");
        let mut prepared = records.clone();
        let mut envelopes = Vec::new();
        for (index, event) in events.into_iter().enumerate() {
            let mut envelope = crate::testing::causal_fixture::commit_member(
                self.id,
                event,
                options.frontier.member(index)?,
                &prepared,
            )?;
            envelope.envelope.provenance.journal.journal_group_id = Some(group_id.to_string());
            envelope.envelope.provenance.journal.journal_group_member = Some(JournalGroupMember {
                index: index as u32,
                size,
            });
            prepared.push(envelope.clone());
            envelopes.push(envelope);
        }
        *records = prepared;
        Ok(envelopes)
    }

    async fn storage_read_all_unordered(
        &self,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        Ok(self.events())
    }

    async fn storage_read_event(
        &self,
        event_id: &EventId,
    ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
        Ok(self
            .events()
            .into_iter()
            .find(|envelope| *envelope.id() == *event_id))
    }

    async fn storage_reader_from(
        &self,
        position: u64,
    ) -> Result<Box<dyn JournalReader<T>>, JournalError> {
        Ok(Box::new(MemoryJournalReader {
            events: self.events.clone(),
            position: position as usize,
        }))
    }

    async fn storage_read_last_n(
        &self,
        count: usize,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        let events = self.events();
        let start = events.len().saturating_sub(count);
        Ok(events[start..].iter().rev().cloned().collect())
    }
}

struct InspectingFailJournal {
    id: JournalId,
    owner: JournalOwner,
    registry: BackpressureRegistry,
    upstream: StageId,
    downstream: StageId,
}

struct FailingStartJournal {
    id: JournalId,
    owner: JournalOwner,
    attempted_event_types: Mutex<Vec<String>>,
}

impl FailingStartJournal {
    fn new(owner: JournalOwner) -> Self {
        Self {
            id: JournalId::new(),
            owner,
            attempted_event_types: Mutex::new(Vec::new()),
        }
    }

    fn attempted_event_types(&self) -> Vec<String> {
        self.attempted_event_types
            .lock()
            .expect("attempted event types lock poisoned")
            .clone()
    }
}

#[async_trait]
impl obzenflow_core::journal::JournalStorage<ChainEvent> for FailingStartJournal {
    fn storage_id(&self) -> &JournalId {
        &self.id
    }

    fn storage_owner(&self) -> Option<&JournalOwner> {
        Some(&self.owner)
    }

    async fn storage_append(
        &self,
        event: ChainEvent,
        mut options: AppendOptions<ChainEvent>,
    ) -> Result<JournalRecord<ChainPayload>, JournalError> {
        let event = options.capture.prepare(0, event);
        self.attempted_event_types
            .lock()
            .expect("attempted event types lock poisoned")
            .push(event.event_type());
        Err(JournalError::Implementation {
            message: "injected Start append failure".to_string(),
            source: "test journal rejected Start".into(),
        })
    }

    async fn storage_read_all_unordered(
        &self,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        Ok(Vec::new())
    }

    async fn storage_read_event(
        &self,
        _event_id: &EventId,
    ) -> Result<Option<JournalRecord<ChainPayload>>, JournalError> {
        Ok(None)
    }

    async fn storage_reader_from(
        &self,
        _position: u64,
    ) -> Result<Box<dyn JournalReader<ChainEvent>>, JournalError> {
        Ok(Box::new(EmptyJournalReader))
    }

    async fn storage_read_last_n(
        &self,
        _count: usize,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        Ok(Vec::new())
    }
}

#[async_trait]
impl obzenflow_core::journal::JournalStorage<ChainEvent> for InspectingFailJournal {
    fn storage_id(&self) -> &JournalId {
        &self.id
    }

    fn storage_owner(&self) -> Option<&JournalOwner> {
        Some(&self.owner)
    }

    async fn storage_append(
        &self,
        event: ChainEvent,
        mut options: AppendOptions<ChainEvent>,
    ) -> Result<JournalRecord<ChainPayload>, JournalError> {
        let event = options.capture.prepare(0, event);
        assert!(event.consumes_data_credit());
        assert_eq!(
            self.registry.edge_in_flight(self.upstream, self.downstream),
            Some(1),
            "direct Data must reserve its physical row before append"
        );
        Err(JournalError::Implementation {
            message: "injected append failure".to_string(),
            source: "test journal rejected append".into(),
        })
    }

    async fn storage_read_all_unordered(
        &self,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        Ok(Vec::new())
    }

    async fn storage_read_event(
        &self,
        _event_id: &EventId,
    ) -> Result<Option<JournalRecord<ChainPayload>>, JournalError> {
        Ok(None)
    }

    async fn storage_reader_from(
        &self,
        _position: u64,
    ) -> Result<Box<dyn JournalReader<ChainEvent>>, JournalError> {
        Ok(Box::new(EmptyJournalReader))
    }

    async fn storage_read_last_n(
        &self,
        _count: usize,
    ) -> Result<Vec<JournalRecord<ChainPayload>>, JournalError> {
        Ok(Vec::new())
    }
}

fn effect_backpressure_fixture(window: u64) -> (BackpressureRegistry, StageId, StageId) {
    let mut builder = TopologyBuilder::new();
    let upstream_top = builder.add_stage(Some("effect_stage".to_string()));
    let downstream_top = builder.add_stage(Some("downstream".to_string()));
    let topology = builder.build_unchecked().expect("topology");
    let upstream = StageId::from_topology_id(upstream_top);
    let downstream = StageId::from_topology_id(downstream_top);
    let plan = BackpressurePlan::disabled().with_stage_enforced(
        upstream,
        NonZeroU64::new(window).expect("window"),
        std::time::Duration::from_secs(30),
    );
    (
        BackpressureRegistry::new(&topology, &plan),
        upstream,
        downstream,
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FixtureEvidence(&'static str);

impl EffectBindingEvidence for FixtureEvidence {
    const SCHEMA_VERSION: u32 = 1;

    fn canonical_bytes(&self) -> BoundedBindingEvidence {
        BoundedBindingEvidence::try_new(self.0.as_bytes().to_vec()).unwrap()
    }
}

trait FixtureEffect: NamedEffect<BindingEvidence = FixtureEvidence> {
    fn fixture_binding(fixtures: &FixtureBindings) -> &EffectBinding<Self>;
}

macro_rules! fixture_effect {
    ($effect:ty, $field:ident) => {
        impl BoundEffect for $effect {
            type BindingEvidence = FixtureEvidence;

            fn binding_use(&self) -> &EffectBindingUse<Self> {
                &self.binding
            }

            fn required_slots() -> EffectPortSlotSet {
                EffectPortSlotSet::new()
            }
        }

        impl FixtureEffect for $effect {
            fn fixture_binding(fixtures: &FixtureBindings) -> &EffectBinding<Self> {
                &fixtures.$field
            }
        }

        impl EffectName for $effect {
            type Effect = Self;
        }
    };
}

struct FixtureBindings {
    counting: EffectBinding<CountingEffect>,
    recorded_reply: EffectBinding<RecordedReplyEffect>,
    affine_counting: EffectBinding<AffineCountingEffect>,
    at_most_once_counting: EffectBinding<AtMostOnceCountingEffect>,
    invariant_affine: EffectBinding<InvariantAffineEffect>,
    failing: EffectBinding<FailingEffect>,
    multi_fact: EffectBinding<MultiFactEffect>,
    keyless: EffectBinding<KeylessEffect>,
    keyed: EffectBinding<KeyedEffect>,
    alternating_outcome: EffectBinding<AlternatingOutcomeEffect>,
    preparation_failure: EffectBinding<PreparationFailureEffect>,
    registry: EffectPortRegistry,
}

fn fixture_binding<E>(name: &'static str) -> EffectBinding<E>
where
    E: NamedEffect<BindingEvidence = FixtureEvidence>,
{
    EffectRegistrationBuilder::<E>::new(
        LogicalEffectBindingName::new(name).unwrap(),
        FixtureEvidence(name),
    )
    .finish()
    .unwrap()
}

fn fixtures() -> &'static FixtureBindings {
    static FIXTURES: std::sync::OnceLock<FixtureBindings> = std::sync::OnceLock::new();
    FIXTURES.get_or_init(|| {
        let counting = fixture_binding("counting");
        let recorded_reply = fixture_binding("recorded_reply");
        let affine_counting = fixture_binding("affine_counting");
        let at_most_once_counting = fixture_binding("at_most_once_counting");
        let invariant_affine = fixture_binding("invariant_affine");
        let failing = fixture_binding("failing");
        let multi_fact = fixture_binding("multi_fact");
        let keyless = fixture_binding("keyless");
        let keyed = fixture_binding("keyed");
        let alternating_outcome = fixture_binding("alternating_outcome");
        let preparation_failure = fixture_binding("preparation_failure");
        let registry = EffectPortRegistry::collect_from_declarations(&[
            EffectDeclaration::named(&counting),
            EffectDeclaration::named(&recorded_reply),
            EffectDeclaration::named(&affine_counting),
            EffectDeclaration::named(&at_most_once_counting),
            EffectDeclaration::named(&invariant_affine),
            EffectDeclaration::named(&failing),
            EffectDeclaration::named(&multi_fact),
            EffectDeclaration::named(&keyless),
            EffectDeclaration::named(&keyed),
            EffectDeclaration::named(&alternating_outcome),
            EffectDeclaration::named(&preparation_failure),
        ])
        .unwrap();
        FixtureBindings {
            counting,
            recorded_reply,
            affine_counting,
            at_most_once_counting,
            invariant_affine,
            failing,
            multi_fact,
            keyless,
            keyed,
            alternating_outcome,
            preparation_failure,
            registry,
        }
    })
}

fn bound<E: FixtureEffect>() -> EffectBindingUse<E> {
    E::fixture_binding(fixtures()).invocation()
}

fn fixture_declarations() -> Vec<EffectDeclaration> {
    let fixtures = fixtures();
    vec![
        EffectDeclaration::named(&fixtures.counting),
        EffectDeclaration::named(&fixtures.recorded_reply),
        EffectDeclaration::named(&fixtures.affine_counting),
        EffectDeclaration::named(&fixtures.at_most_once_counting),
        EffectDeclaration::named(&fixtures.invariant_affine),
        EffectDeclaration::named(&fixtures.failing),
        EffectDeclaration::named(&fixtures.multi_fact),
        EffectDeclaration::named(&fixtures.keyless),
        EffectDeclaration::named(&fixtures.keyed),
    ]
}

#[derive(Clone, Debug)]
struct CountingEffect {
    value: u64,
    label: &'static str,
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

fixture_effect!(CountingEffect, counting);
fixture_effect!(RecordedReplyEffect, recorded_reply);
fixture_effect!(AffineCountingEffect, affine_counting);
fixture_effect!(AtMostOnceCountingEffect, at_most_once_counting);
fixture_effect!(InvariantAffineEffect, invariant_affine);
fixture_effect!(FailingEffect, failing);
fixture_effect!(MultiFactEffect, multi_fact);
fixture_effect!(KeylessEffect, keyless);
fixture_effect!(KeyedEffect, keyed);
fixture_effect!(AlternatingOutcomeEffect, alternating_outcome);
fixture_effect!(PreparationFailureEffect, preparation_failure);

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct CountingOutput {
    value: u64,
}

impl TypedPayload for CountingOutput {
    const EVENT_TYPE: &'static str = "test.counting_output";
}

#[async_trait]
impl Effect for CountingEffect {
    const EFFECT_TYPE: &'static str = "test.counting";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceIdempotent;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        self.label
    }

    fn canonical_input(&self) -> Value {
        json!({ "value": self.value })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CountingOutput {
            value: self.value + 1,
        })
    }
}

#[derive(Clone, Debug)]
struct RecordedReplyEffect {
    value: u64,
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct RecordedReplyValue {
    value: u64,
    provider_trace: String,
}

fn assert_effect_outcome_fits<E, Output, Proof>()
where
    E: EffectOutcomeFitsOutput<Output, Proof>,
    Output: obzenflow_core::Outcome,
{
}

#[async_trait]
impl Effect for RecordedReplyEffect {
    const EFFECT_TYPE: &'static str = "test.recorded_reply";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceIdempotent;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = RecordedReplyValue;
    type OutcomeSemantics = crate::effects::RecordedReply;

    fn label(&self) -> &str {
        "recorded-reply"
    }

    fn canonical_input(&self) -> Value {
        json!({ "value": self.value })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(RecordedReplyValue {
            value: self.value + 1,
            provider_trace: "integration-material".to_string(),
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum AdapterSettlement {
    Success,
    Nonfatal,
    Fatal,
}

type Allowed<Requests> = DeclaredEffectSet<<Requests as RequestList>::Members>;

#[derive(Clone, Debug)]
struct ConsumeOneEffectThenSettle {
    calls: Arc<AtomicUsize>,
    settlement: AdapterSettlement,
}

impl Command for ConsumeOneEffectThenSettle {
    type Ports = ();
    type AllowedEffects = Allowed<(CountingEffect, ())>;

    fn ports(&self) -> Self::Ports {}
}

#[derive(Clone, Debug)]
struct CatchBindingFaultThenSettle {
    invocation_binding: EffectBinding<ZeroSlotNamedEffect>,
    calls: Arc<AtomicUsize>,
    settlement: AdapterSettlement,
}

impl Command for CatchBindingFaultThenSettle {
    type Ports = ();
    type AllowedEffects = Allowed<(ZeroSlotNamedEffect, ())>;

    fn ports(&self) -> Self::Ports {}
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulTransformHandler for CatchBindingFaultThenSettle {
    type Input = FirstOutput;
    type Output = CountingOutput;

    async fn process(
        &self,
        input: Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        // Build the receipt before the authority fault, then deliberately
        // catch the effect error. Adapter postflight must still make false
        // success impossible.
        let prebuilt_receipt = fx.complete_empty().map_err(Into::<HandlerError>::into)?;
        fx.perform(ZeroSlotNamedEffect {
            value: input.value,
            calls: self.calls.clone(),
            binding: self.invocation_binding.invocation(),
        })
        .await
        .expect_err("the fixture intentionally mixes construction families");

        match self.settlement {
            AdapterSettlement::Success => Ok(prebuilt_receipt),
            AdapterSettlement::Nonfatal => {
                Err(HandlerError::Domain("caught binding fault".to_string()))
            }
            AdapterSettlement::Fatal => Err(HandlerError::Fatal(
                crate::stages::common::handler_error::StageFatal::new(
                    obzenflow_core::event::StageFatalCode::Protocol,
                    obzenflow_core::event::StageFatalReason::ProtocolInputIntegrity,
                    "handler fatal must lose to the binding latch",
                ),
            )),
        }
    }
}

#[derive(Clone, Debug)]
struct FoldThenCatchBindingFault {
    invocation_binding: EffectBinding<ZeroSlotNamedEffect>,
    valid_calls: Arc<AtomicUsize>,
    mismatched_calls: Arc<AtomicUsize>,
    apply_calls: Arc<AtomicUsize>,
    reject_fold: bool,
    settlement: AdapterSettlement,
}

impl Command for FoldThenCatchBindingFault {
    type Ports = ();
    type AllowedEffects = Allowed<(CountingEffect, (ZeroSlotNamedEffect, ()))>;

    fn ports(&self) -> Self::Ports {}
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulStatefulHandler for FoldThenCatchBindingFault {
    type State = u64;
    type Input = FirstOutput;
    type Output = CountingOutput;

    fn initial_state(&self) -> Self::State {
        0
    }

    async fn decide(
        &mut self,
        _state: &Self::State,
        input: &Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        fx.perform(CountingEffect {
            binding: bound(),
            value: input.value,
            label: "stateful-before-binding-fault",
            calls: self.valid_calls.clone(),
        })
        .await
        .map_err(HandlerError::from)?;
        let prebuilt_receipt = fx.complete().map_err(HandlerError::from)?;
        fx.perform(ZeroSlotNamedEffect {
            value: input.value,
            calls: self.mismatched_calls.clone(),
            binding: self.invocation_binding.invocation(),
        })
        .await
        .expect_err("the fixture intentionally mixes construction families");

        match self.settlement {
            AdapterSettlement::Success => Ok(prebuilt_receipt),
            AdapterSettlement::Nonfatal => Err(HandlerError::Domain(
                "caught binding fault after a committed fact".to_string(),
            )),
            AdapterSettlement::Fatal => Err(HandlerError::Fatal(
                crate::stages::common::handler_error::StageFatal::new(
                    obzenflow_core::event::StageFatalCode::Protocol,
                    obzenflow_core::event::StageFatalReason::ProtocolInputIntegrity,
                    "handler fatal must lose after the committed fact folds",
                ),
            )),
        }
    }

    fn apply(&mut self, state: &mut Self::State, fact: Self::Output) -> Result<(), HandlerError> {
        self.apply_calls.fetch_add(1, Ordering::SeqCst);
        if self.reject_fold {
            return Err(HandlerError::Domain("injected fold rejection".to_string()));
        }
        *state += fact.value;
        Ok(())
    }
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulTransformHandler for ConsumeOneEffectThenSettle {
    type Input = FirstOutput;
    type Output = CountingOutput;

    async fn process(
        &self,
        input: Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        fx.perform(CountingEffect {
            binding: bound(),
            value: input.value,
            label: "first",
            calls: self.calls.clone(),
        })
        .await
        .map_err(|error| HandlerError::Other(error.to_string()))?;
        match self.settlement {
            AdapterSettlement::Success => fx.complete().map_err(Into::into),
            AdapterSettlement::Nonfatal => Err(HandlerError::Domain(
                "failed between effect cursors".to_string(),
            )),
            AdapterSettlement::Fatal => Err(HandlerError::Fatal(
                crate::stages::common::handler_error::StageFatal::new(
                    obzenflow_core::event::StageFatalCode::Protocol,
                    obzenflow_core::event::StageFatalReason::ProtocolInputIntegrity,
                    "original fatal wins",
                ),
            )),
        }
    }
}

#[derive(Clone, Debug)]
struct AffineCountingEffect {
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for AffineCountingEffect {
    const EFFECT_TYPE: &'static str = "test.affine_counting";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::AtLeastOnce;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        "affine-counting"
    }

    fn canonical_input(&self) -> Value {
        json!({ "kind": "affine-counting" })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CountingOutput { value: 1 })
    }
}

#[derive(Clone, Debug)]
struct AtMostOnceCountingEffect {
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for AtMostOnceCountingEffect {
    const EFFECT_TYPE: &'static str = "test.at_most_once_counting";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::AtMostOnce;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        "at-most-once-counting"
    }

    fn canonical_input(&self) -> Value {
        json!({ "kind": "at-most-once-counting" })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CountingOutput { value: 1 })
    }
}

#[derive(Clone, Debug)]
struct RepeatableBoundaryStateful {
    calls: Arc<AtomicUsize>,
}

impl Command for RepeatableBoundaryStateful {
    type Ports = ();
    type AllowedEffects = Allowed<(CountingEffect, ())>;

    fn ports(&self) -> Self::Ports {}
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulStatefulHandler for RepeatableBoundaryStateful {
    type State = Vec<u64>;
    type Input = FirstOutput;
    type Output = CountingOutput;

    fn initial_state(&self) -> Self::State {
        Vec::new()
    }

    async fn decide(
        &mut self,
        _state: &Self::State,
        input: &Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        fx.perform(CountingEffect {
            binding: bound(),
            value: input.value,
            label: "stateful-repeatable",
            calls: self.calls.clone(),
        })
        .await?;
        Ok(fx.complete()?)
    }

    fn apply(&mut self, state: &mut Self::State, fact: Self::Output) -> Result<(), HandlerError> {
        state.push(fact.value);
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct AffineBoundaryStateful {
    calls: Arc<AtomicUsize>,
}

impl Command for AffineBoundaryStateful {
    type Ports = ();
    type AllowedEffects = Allowed<(AffineCountingEffect, ())>;

    fn ports(&self) -> Self::Ports {}
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulStatefulHandler for AffineBoundaryStateful {
    type State = Vec<u64>;
    type Input = FirstOutput;
    type Output = CountingOutput;

    fn initial_state(&self) -> Self::State {
        Vec::new()
    }

    async fn decide(
        &mut self,
        _state: &Self::State,
        _input: &Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        fx.perform(AffineCountingEffect {
            binding: bound(),
            calls: self.calls.clone(),
        })
        .await?;
        Ok(fx.complete()?)
    }

    fn apply(&mut self, state: &mut Self::State, fact: Self::Output) -> Result<(), HandlerError> {
        state.push(fact.value);
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct InvariantAffineEffect {
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for InvariantAffineEffect {
    const EFFECT_TYPE: &'static str = "test.invariant_affine";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::AtLeastOnce;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        "invariant-affine"
    }

    fn canonical_input(&self) -> Value {
        json!({ "kind": "invariant-affine" })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(EffectError::target_invariant_violation(
            EffectPortSlot::<()>::new("chat"),
        ))
    }
}

#[derive(Clone, Debug)]
struct FailingEffect {
    label: &'static str,
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for FailingEffect {
    const EFFECT_TYPE: &'static str = "test.failing";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceIdempotent;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        self.label
    }

    fn canonical_input(&self) -> Value {
        json!({ "kind": "failing" })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(EffectError::Execution("simulated_failure".to_string()))
    }
}

#[crate::effects::port]
#[async_trait]
trait TransactionalLedger: Send + Sync {
    async fn write(
        &self,
        value: u64,
        tx: EffectCommitHandle<CountingOutput>,
    ) -> Result<CountingOutput, EffectError>;
}

#[derive(Clone, Debug, serde::Serialize)]
struct TransactionalCounting {
    value: u64,
}

#[async_trait]
impl CallRequest for TransactionalCounting {
    const EFFECT_TYPE: &'static str = "test.transactional_counting";
    type Guarantee = ExactlyOnceTransactional;
    type Port = dyn TransactionalLedger;
    type Outcome = CountingOutput;
    type Records = DomainFacts;

    async fn call(
        &self,
        ledger: &dyn TransactionalLedger,
        ctx: &mut EffectContext,
    ) -> Result<CountingOutput, EffectError> {
        let tx = ctx.transaction(self)?;
        ledger.write(self.value, tx).await
    }
}

type TransactionalCountingEffect = Call<TransactionalCounting>;

trait CallRequests {
    async fn call_request<R: CallRequest>(&mut self, request: R)
        -> Result<R::Outcome, EffectError>;
}

impl CallRequests for EffectsCore {
    async fn call_request<R: CallRequest>(
        &mut self,
        request: R,
    ) -> Result<R::Outcome, EffectError> {
        let projection = self.project_named_effect::<Call<R>>()?;
        self.perform(Call::new(request, projection)).await
    }
}

#[crate::effects::command]
#[derive(Clone, Debug)]
struct TransactionalBoundaryStateful {
    #[port(TransactionalCounting)]
    ledger: Port<dyn TransactionalLedger>,
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulStatefulHandler for TransactionalBoundaryStateful {
    type State = Vec<u64>;
    type Input = FirstOutput;
    type Output = CountingOutput;

    fn initial_state(&self) -> Self::State {
        Vec::new()
    }

    async fn decide(
        &mut self,
        _state: &Self::State,
        input: &Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        fx.call(TransactionalCounting { value: input.value })
            .await?;
        Ok(fx.complete()?)
    }

    fn apply(&mut self, state: &mut Self::State, fact: Self::Output) -> Result<(), HandlerError> {
        state.push(fact.value);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct VersionedBindingEvidence(u64);

impl EffectBindingEvidence for VersionedBindingEvidence {
    const SCHEMA_VERSION: u32 = 1;

    fn canonical_bytes(&self) -> BoundedBindingEvidence {
        BoundedBindingEvidence::try_new(self.0.to_be_bytes().to_vec()).unwrap()
    }
}

trait NamedAffinePort: Send + Sync {
    fn invoke(&self);
}

struct CountingNamedAffinePort {
    calls: Arc<AtomicUsize>,
}

impl NamedAffinePort for CountingNamedAffinePort {
    fn invoke(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }
}

const NAMED_AFFINE_PORT: EffectPortSlot<dyn NamedAffinePort> = EffectPortSlot::new("client");

#[derive(Clone, Debug)]
struct NamedAffineCountingEffect {
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for NamedAffineCountingEffect {
    const EFFECT_TYPE: &'static str = "test.named_affine_counting";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::AtLeastOnce;
    type BindingMode = Named<VersionedBindingEvidence>;
    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        "named-affine-counting"
    }

    fn canonical_input(&self) -> Value {
        json!({ "kind": "named-affine-counting" })
    }

    async fn execute(&self, ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        ctx.port(NAMED_AFFINE_PORT)?.invoke();
        Ok(CountingOutput { value: 1 })
    }
}

impl BoundEffect for NamedAffineCountingEffect {
    type BindingEvidence = VersionedBindingEvidence;

    fn binding_use(&self) -> &EffectBindingUse<Self> {
        &self.binding
    }

    fn required_slots() -> EffectPortSlotSet {
        EffectPortSlotSet::single(NAMED_AFFINE_PORT)
    }
}

#[derive(Clone, Debug)]
struct ZeroSlotNamedEffect {
    value: u64,
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

impl EffectName for ZeroSlotNamedEffect {
    type Effect = Self;
}

#[async_trait]
impl Effect for ZeroSlotNamedEffect {
    const EFFECT_TYPE: &'static str = "test.zero_slot_named";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceIdempotent;
    type BindingMode = Named<VersionedBindingEvidence>;
    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        "zero-slot-named"
    }

    fn canonical_input(&self) -> Value {
        json!({ "value": self.value })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CountingOutput {
            value: self.value + 1,
        })
    }
}

impl BoundEffect for ZeroSlotNamedEffect {
    type BindingEvidence = VersionedBindingEvidence;

    fn binding_use(&self) -> &EffectBindingUse<Self> {
        &self.binding
    }

    fn required_slots() -> EffectPortSlotSet {
        EffectPortSlotSet::new()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct FirstOutput {
    value: u64,
}

impl TypedPayload for FirstOutput {
    const EVENT_TYPE: &'static str = "test.first_output";
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct SecondOutput {
    value: String,
}

impl TypedPayload for SecondOutput {
    const EVENT_TYPE: &'static str = "test.second_output";
}

#[derive(Clone, Debug)]
struct PolicyTranslationStateful {
    effect_calls: Arc<AtomicUsize>,
}

impl Command for PolicyTranslationStateful {
    type Ports = ();
    type AllowedEffects = Allowed<(CountingEffect, ())>;

    fn ports(&self) -> Self::Ports {}
}

fn is_test_policy_rejection(error: &EffectError) -> bool {
    error.failure_cause().is_some_and(|cause| {
        cause.source.as_str() == "circuit_breaker" && cause.code.as_str() == "circuit_open"
    })
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulStatefulHandler for PolicyTranslationStateful {
    type State = Vec<u64>;
    type Input = FirstOutput;
    type Output = obzenflow_core::outcome![CountingOutput | SecondOutput];

    fn initial_state(&self) -> Self::State {
        Vec::new()
    }

    async fn decide(
        &mut self,
        _state: &Self::State,
        input: &Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        match fx
            .perform(CountingEffect {
                binding: bound(),
                value: input.value,
                label: "policy-translation",
                calls: self.effect_calls.clone(),
            })
            .await
        {
            Ok(_) => Ok(fx.complete()?),
            Err(error) if is_test_policy_rejection(&error) => {
                fx.emit(SecondOutput {
                    value: format!("reservation-failed:{}", input.value),
                })
                .await?;
                Ok(fx.complete()?)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn apply(&mut self, state: &mut Self::State, fact: Self::Output) -> Result<(), HandlerError> {
        obzenflow_core::fold!(match fact {
            CountingOutput { value } => {
                state.push(value)
            }
            _ => {}
        });
        Ok(())
    }
}

#[crate::effects::command]
#[derive(Clone, Debug)]
struct EmitThenErrorStateful;

#[async_trait]
impl crate::stages::common::handlers::EffectfulStatefulHandler for EmitThenErrorStateful {
    type State = Vec<String>;
    type Input = FirstOutput;
    type Output = obzenflow_core::outcome![FirstOutput | SecondOutput];

    fn initial_state(&self) -> Self::State {
        Vec::new()
    }

    async fn decide(
        &mut self,
        _state: &Self::State,
        input: &Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        fx.emit(FirstOutput { value: input.value }).await?;
        fx.emit(SecondOutput {
            value: format!("second-{}", input.value),
        })
        .await?;
        Err(HandlerError::Domain(
            "failure after committed facts".to_string(),
        ))
    }

    fn apply(&mut self, state: &mut Self::State, fact: Self::Output) -> Result<(), HandlerError> {
        obzenflow_core::fold!(match fact {
            FirstOutput { value } => {
                state.push(format!("first:{value}"))
            }
            SecondOutput { value } => {
                state.push(value)
            }
        });
        Ok(())
    }
}

#[crate::effects::command]
#[derive(Clone, Debug)]
struct SingleFactErrorStateful {
    emit: bool,
    fail_apply: bool,
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulStatefulHandler for SingleFactErrorStateful {
    type State = Vec<u64>;
    type Input = FirstOutput;
    type Output = FirstOutput;

    fn initial_state(&self) -> Self::State {
        Vec::new()
    }

    async fn decide(
        &mut self,
        _state: &Self::State,
        input: &Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        if self.emit {
            fx.emit(FirstOutput { value: input.value }).await?;
        }
        Err(HandlerError::Domain("decide failed".to_string()))
    }

    fn apply(&mut self, state: &mut Self::State, fact: Self::Output) -> Result<(), HandlerError> {
        if self.fail_apply {
            return Err(HandlerError::Validation("apply failed".to_string()));
        }
        state.push(fact.value);
        Ok(())
    }
}

#[crate::effects::command]
#[derive(Clone, Debug)]
struct SecondFactApplyErrorStateful;

#[async_trait]
impl crate::stages::common::handlers::EffectfulStatefulHandler for SecondFactApplyErrorStateful {
    type State = Vec<String>;
    type Input = FirstOutput;
    type Output = obzenflow_core::outcome![FirstOutput | SecondOutput];

    fn initial_state(&self) -> Self::State {
        Vec::new()
    }

    async fn decide(
        &mut self,
        _state: &Self::State,
        input: &Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        fx.emit(FirstOutput { value: input.value }).await?;
        fx.emit(SecondOutput {
            value: format!("second-{}", input.value),
        })
        .await?;
        Ok(fx.complete()?)
    }

    fn apply(&mut self, state: &mut Self::State, fact: Self::Output) -> Result<(), HandlerError> {
        obzenflow_core::fold!(match fact {
            FirstOutput { value } => {
                state.push(format!("first:{value}"));
                Ok(())
            }
            SecondOutput { .. } => {
                Err(HandlerError::Validation("second apply failed".to_string()))
            }
        })
    }
}

#[derive(Clone, Debug)]
struct MultiFactEffect {
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for MultiFactEffect {
    const EFFECT_TYPE: &'static str = "test.multi_fact";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceIdempotent;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = obzenflow_core::outcome![(FirstOutput, SecondOutput)];
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        "multi"
    }

    fn canonical_input(&self) -> Value {
        json!({ "kind": "multi" })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(obzenflow_core::outcome((
            FirstOutput { value: 10 },
            SecondOutput {
                value: "twenty".to_string(),
            },
        )))
    }
}

fn output_contract_for<T: TypedPayload>() -> OutcomeContract {
    OutcomeContract::single(crate::feed_plan::PayloadTypeDescriptor {
        event_kind: Some(T::EVENT_KIND),
        type_hint: TypeHintInfo::Exact {
            name: std::any::type_name::<T>().to_string(),
        },
        event_type: Some(T::event_type_name()),
        schema_version: Some(T::SCHEMA_VERSION),
        visibility: crate::feed_plan::FactVisibility::Routable,
    })
}

fn output_contract_for_many(
    outputs: Vec<crate::feed_plan::PayloadTypeDescriptor>,
) -> OutcomeContract {
    OutcomeContract { outputs }
}

fn output_descriptor_for<T: TypedPayload>() -> crate::feed_plan::PayloadTypeDescriptor {
    crate::feed_plan::PayloadTypeDescriptor {
        event_kind: Some(T::EVENT_KIND),
        type_hint: TypeHintInfo::Exact {
            name: std::any::type_name::<T>().to_string(),
        },
        event_type: Some(T::event_type_name()),
        schema_version: Some(T::SCHEMA_VERSION),
        visibility: crate::feed_plan::FactVisibility::Routable,
    }
}

#[test]
fn deterministic_typed_output_events_preserve_ordinals() {
    let writer_id = WriterId::from(StageId::new());
    let parent = ChainEventFactory::data_event(
        writer_id,
        "test.input",
        std::num::NonZeroU32::MIN,
        json!({ "id": 1 }),
    );

    let first = deterministic_typed_output_event(
        writer_id,
        &parent,
        FirstOutput { value: 1 },
        OutputPosition {
            recorded_flow_id: "flow-a",
            stage_key: "stage-a",
            input_seq: StageInputPosition(4),
            output_ordinal: 2.into(),
        },
        LineagePolicy::default(),
    )
    .expect("first output event");
    let second = deterministic_typed_output_event(
        writer_id,
        &parent,
        SecondOutput {
            value: "two".to_string(),
        },
        OutputPosition {
            recorded_flow_id: "flow-a",
            stage_key: "stage-a",
            input_seq: StageInputPosition(4),
            output_ordinal: 3.into(),
        },
        LineagePolicy::default(),
    )
    .expect("second output event");
    let events = [first, second];

    assert_eq!(events.len(), 2);
    assert!(events[0].is_fact());
    assert_eq!(events[0].event_type(), "test.first_output");
    assert!(events[1].is_fact());
    assert_eq!(events[1].event_type(), "test.second_output");
    assert_eq!(
        events[0].id,
        deterministic_payload_event_id(
            "flow-a",
            "stage-a",
            StageInputPosition(4),
            2,
            &FirstOutput::descriptor()
        )
    );
    assert_eq!(
        events[1].id,
        deterministic_payload_event_id(
            "flow-a",
            "stage-a",
            StageInputPosition(4),
            3,
            &SecondOutput::descriptor()
        )
    );
    assert_eq!(events[0].processing.event_time, 4_002);
    assert_eq!(events[1].processing.event_time, 4_003);
}

struct TransactionalCountingPort {
    calls: Arc<AtomicUsize>,
    commit: bool,
}

fn transactional_ledger<T>(port: Arc<T>) -> Port<dyn TransactionalLedger>
where
    T: TransactionalLedger + 'static,
{
    Port::to(port)
}

fn zero_slot_named_binding(evidence: u64) -> EffectBinding<ZeroSlotNamedEffect> {
    EffectRegistrationBuilder::<ZeroSlotNamedEffect>::new(
        LogicalEffectBindingName::new("zero_slot").unwrap(),
        VersionedBindingEvidence(evidence),
    )
    .finish()
    .unwrap()
}

fn deferred_named_affine_binding(
    evidence: u64,
    resolver_calls: Arc<AtomicUsize>,
    port_calls: Arc<AtomicUsize>,
) -> EffectBinding<NamedAffineCountingEffect> {
    let resolver: EffectPortResolver<dyn NamedAffinePort> = Arc::new(move || {
        resolver_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(CountingNamedAffinePort {
            calls: port_calls.clone(),
        }) as Arc<dyn NamedAffinePort>)
    });
    EffectRegistrationBuilder::<NamedAffineCountingEffect>::new(
        LogicalEffectBindingName::new("named_affine").unwrap(),
        VersionedBindingEvidence(evidence),
    )
    .bind_deferred(NAMED_AFFINE_PORT, resolver)
    .unwrap()
    .finish()
    .unwrap()
}

fn registry_with_binding<E: NamedEffect>(binding: &EffectBinding<E>) -> EffectPortRegistry {
    let declaration = EffectDeclaration::named(binding);
    EffectPortRegistry::collect_from_declarations([&declaration]).unwrap()
}

#[async_trait]
impl TransactionalLedger for TransactionalCountingPort {
    async fn write(
        &self,
        value: u64,
        tx: EffectCommitHandle<CountingOutput>,
    ) -> Result<CountingOutput, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let output = CountingOutput {
            value: value + 1_000,
        };
        if self.commit {
            tx.commit_success(&output).await?;
        }
        Ok(output)
    }
}

/// FLOWIP-120a: a deliberately misbehaving port that commits one value through
/// the handle but returns a different value, used to prove the runtime derives
/// the live return from the committed record rather than the port's return value.
struct DivergentTransactionalPort {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl TransactionalLedger for DivergentTransactionalPort {
    async fn write(
        &self,
        value: u64,
        tx: EffectCommitHandle<CountingOutput>,
    ) -> Result<CountingOutput, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let committed = CountingOutput {
            value: value + 1_000,
        };
        tx.commit_success(&committed).await?;
        // Return a value that disagrees with what was committed.
        Ok(CountingOutput {
            value: value + 9_999,
        })
    }
}

/// Commits a failure but returns an ordinary success value, proving that the
/// committed failure remains authoritative through a single-use boundary.
struct CommittedFailureTransactionalPort {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl TransactionalLedger for CommittedFailureTransactionalPort {
    async fn write(
        &self,
        value: u64,
        tx: EffectCommitHandle<CountingOutput>,
    ) -> Result<CountingOutput, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tx.commit_failure(&EffectError::Timeout(
            "committed transactional timeout".to_string(),
        ))
        .await?;
        Ok(CountingOutput {
            value: value + 9_999,
        })
    }
}

fn parent_envelope(writer_id: WriterId) -> JournalRecord<ChainPayload> {
    let event = ChainEventFactory::data_event(
        writer_id,
        "test.input",
        std::num::NonZeroU32::MIN,
        json!({"id": 1}),
    );
    crate::testing::causal_fixture::committed_input(JournalWriterId::new(), event)
}

fn invocation_context(
    journal: Arc<dyn Journal<ChainEvent>>,
    parent: JournalRecord<ChainPayload>,
    effect_history: Option<Arc<EffectHistory>>,
) -> EffectInvocationContext {
    let effect_runtime_mode = if effect_history.is_some() {
        EffectRuntimeMode::ReplayStrict
    } else {
        EffectRuntimeMode::Live
    };
    invocation_context_with_mode(
        journal,
        parent,
        effect_history,
        effect_runtime_mode,
        EffectPortRegistry::new(),
    )
}

fn invocation_context_with_mode(
    journal: Arc<dyn Journal<ChainEvent>>,
    parent: JournalRecord<ChainPayload>,
    effect_history: Option<Arc<EffectHistory>>,
    effect_runtime_mode: EffectRuntimeMode,
    effect_ports: EffectPortRegistry,
) -> EffectInvocationContext {
    let stage_id = StageId::new();
    let runtime_execution =
        crate::execution::RuntimeExecution::from_effect_runtime_mode(effect_runtime_mode, None);
    let catch_up = stage_catch_up(stage_id, journal.clone(), runtime_execution.clone());
    let current_run_history = CurrentRunHistory::new(journal.clone());
    EffectInvocationContext {
        stage: Arc::new(StageConstants {
            flow_id: FlowId::new(),
            stage_id,
            stage_key: "effect_stage".to_string(),
            writer_id: WriterId::from(stage_id),
            stage_logic_version: "test-v1".to_string(),
            data_journal: journal,
            flow_context: None,
            observers: None,
            instrumentation: None,
            heartbeat_state: None,
            effect_history,
            current_run_history,
            runtime_execution,
            effect_ports: fixtures().registry.merged_with(&effect_ports),
            effect_declarations: fixture_declarations(),
            output_contract: OutcomeContract::empty(),
            backpressure_readers: Vec::new(),
            lineage: LineagePolicy::default(),
            catch_up: Some(catch_up),
        }),
        input_seq: StageInputPosition(1),
        parent: parent.into(),
        backpressure_writer: BackpressureWriter::disabled(),
        emit_enabled: false,
        effect_boundary: None,
    }
}

pub(super) fn stage_mut(context: &mut EffectInvocationContext) -> &mut StageConstants {
    Arc::get_mut(&mut context.stage).expect("a test context holds its only stage handle")
}

fn stage_catch_up(
    stage_id: StageId,
    journal: Arc<dyn Journal<ChainEvent>>,
    execution: crate::execution::RuntimeExecution,
) -> crate::stages::common::supervision::catch_up::CatchUpHandle {
    crate::stages::common::supervision::catch_up::CatchUpHandle::producing(
        crate::stages::common::supervision::flow_context_factory::make_flow_context(
            "effect_flow",
            "effect_flow_id",
            "effect_stage",
            stage_id,
            StageType::Transform,
        ),
        journal,
        Arc::new(crate::metrics::instrumentation::StageInstrumentation::new()),
        execution,
    )
}

fn set_execution(ctx: &mut EffectInvocationContext, execution: crate::execution::RuntimeExecution) {
    let stage = stage_mut(ctx);
    stage.catch_up = Some(stage_catch_up(
        stage.stage_id,
        stage.data_journal.clone(),
        execution.clone(),
    ));
    stage.runtime_execution = execution;
}

fn transactional_invocation_context_with_mode(
    journal: Arc<dyn Journal<ChainEvent>>,
    parent: JournalRecord<ChainPayload>,
    effect_history: Option<Arc<EffectHistory>>,
    effect_runtime_mode: EffectRuntimeMode,
    effect_ports: EffectPortRegistry,
    ledger: &Port<dyn TransactionalLedger>,
) -> EffectInvocationContext {
    let declaration = transactional_declaration(ledger);
    let ledger_ports = EffectPortRegistry::collect_from_declarations([&declaration]).unwrap();
    let mut context = invocation_context_with_mode(
        journal,
        parent,
        effect_history,
        effect_runtime_mode,
        effect_ports.merged_with(&ledger_ports),
    );
    stage_mut(&mut context)
        .effect_declarations
        .push(declaration);
    context
}

fn transactional_declaration(ledger: &Port<dyn TransactionalLedger>) -> EffectDeclaration {
    <Port<dyn TransactionalLedger> as AnswersEffect<TransactionalCountingEffect>>::declaration(
        ledger,
    )
    .unwrap()
}

fn zero_slot_named_invocation_context_with_mode(
    journal: Arc<dyn Journal<ChainEvent>>,
    parent: JournalRecord<ChainPayload>,
    effect_history: Option<Arc<EffectHistory>>,
    effect_runtime_mode: EffectRuntimeMode,
    effect_ports: EffectPortRegistry,
    binding: &EffectBinding<ZeroSlotNamedEffect>,
) -> EffectInvocationContext {
    let mut context = invocation_context_with_mode(
        journal,
        parent,
        effect_history,
        effect_runtime_mode,
        effect_ports,
    );
    stage_mut(&mut context)
        .effect_declarations
        .push(EffectDeclaration::named(binding));
    context
}

fn named_affine_invocation_context_with_mode(
    journal: Arc<dyn Journal<ChainEvent>>,
    parent: JournalRecord<ChainPayload>,
    effect_history: Option<Arc<EffectHistory>>,
    effect_runtime_mode: EffectRuntimeMode,
    effect_ports: EffectPortRegistry,
    binding: &EffectBinding<NamedAffineCountingEffect>,
) -> EffectInvocationContext {
    let mut context = invocation_context_with_mode(
        journal,
        parent,
        effect_history,
        effect_runtime_mode,
        effect_ports,
    );
    stage_mut(&mut context)
        .effect_declarations
        .push(EffectDeclaration::named(binding));
    context
}

/// Metadata-only archive used to exercise the real resume strategy. Effect
/// history is supplied directly to the invocation context, so none of the
/// archive reader methods should be reached by these unit fixtures.
struct ScopeMatrixArchive;

#[async_trait]
impl obzenflow_core::journal::archive::ReplayArchive for ScopeMatrixArchive {
    async fn open_source_reader(
        &self,
        _stage_key: &str,
        _expected_type: StageType,
    ) -> Result<Box<dyn JournalReader<ChainEvent>>, obzenflow_core::journal::archive::ReplayError>
    {
        unreachable!("the execution-scope fixture does not open source readers")
    }

    async fn open_effect_history(
        &self,
        _stage_key: &str,
    ) -> Result<Box<dyn JournalReader<ChainEvent>>, obzenflow_core::journal::archive::ReplayError>
    {
        unreachable!("the execution-scope fixture supplies effect history directly")
    }

    fn source_data_journal_path(
        &self,
        _stage_key: &str,
    ) -> Result<PathBuf, obzenflow_core::journal::archive::ReplayError> {
        unreachable!("the execution-scope fixture does not resolve archive paths")
    }

    fn archive_flow_id(&self) -> &str {
        "scope-matrix-archive"
    }

    fn archived_stage_id(
        &self,
        _stage_key: &str,
    ) -> Result<StageId, obzenflow_core::journal::archive::ReplayError> {
        unreachable!("the execution-scope fixture does not resolve archived stage ids")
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
        unreachable!("the execution-scope fixture records no source journals")
    }

    fn archive_path(&self) -> &Path {
        Path::new("scope-matrix-archive")
    }

    fn claim_continuation(
        &self,
        _: obzenflow_core::FlowId,
        _: &obzenflow_core::journal::factory::CurrentRunLocator,
    ) -> Result<(), obzenflow_core::journal::archive::ReplayError> {
        unreachable!("the execution-scope fixture is never resumed")
    }
}

fn resume_execution() -> crate::execution::RuntimeExecution {
    crate::execution::RuntimeExecution::new(
        crate::execution::RuntimeMode::Resume,
        Some(Arc::new(ScopeMatrixArchive)),
    )
}

#[tokio::test]
async fn generated_pre_effect_terminal_keeps_reconstruction_track_only() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let admission = crate::backpressure::DirectFactAdmission::new(
        obzenflow_core::EventType::from("test.generated-terminal"),
        std::num::NonZeroU64::new(3).expect("non-zero generated bound"),
    );
    let mut ctx = invocation_context_with_mode(
        journal,
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
    );
    ctx.backpressure_writer =
        BackpressureWriter::disabled().with_direct_fact_admission(admission.clone());
    let effects = EffectsCore::new(ctx);

    effects
        .request_generated_live_admission()
        .await
        .expect("reconstruction must not cross the live admission barrier");

    assert!(
        !admission.is_requested(),
        "a reconstruction-authored pre-effect terminal must remain track-only"
    );
    assert_eq!(
        admission
            .close()
            .expect("the reconstruction lease remains closable"),
        0
    );
}

#[test]
fn lineage_histories_join_per_cursor_and_refuse_conflicting_terminals() {
    let record = |input_seq: u64, value: u64| EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: EffectCursor::new("archived_flow", "effect_stage", input_seq, 0_u32),
        descriptor_hash: EffectDescriptorHash::new("archived-descriptor"),
        descriptor: EffectDescriptor::new(
            CountingEffect::EFFECT_TYPE,
            "archived",
            CountingEffect::SCHEMA_VERSION,
            "test-v1",
            "archived-input",
        ),
        outcome: EffectOutcomePayload::Succeeded {
            output: json!({ "value": value }),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };
    let ancestor = EffectHistory::from_records("archived_flow", vec![record(1, 10), record(2, 20)])
        .expect("ancestor history indexes");
    let torn = EffectHistory::from_records("archived_flow", vec![record(1, 10)])
        .expect("torn history indexes");
    let joined = ancestor
        .clone()
        .joined_with(&torn, &StageKey::from("effect_stage"))
        .expect("agreeing histories join");
    assert_eq!(joined.actions().actions().len(), 2);

    let conflicting = EffectHistory::from_records("archived_flow", vec![record(1, 11)])
        .expect("conflicting history indexes");
    let refusal = ancestor
        .joined_with(&conflicting, &StageKey::from("effect_stage"))
        .expect_err("incomparable terminals refuse");
    assert!(matches!(
        refusal,
        EffectError::EffectProvenanceMismatch(ref message)
            if message.contains("conflicting archived and current-run terminals")
    ));
}

#[test]
fn a_torn_run_without_effects_keeps_its_ancestors_root() {
    let record = EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: EffectCursor::new("root_flow", "effect_stage", 1, 0_u32),
        descriptor_hash: EffectDescriptorHash::new("archived-descriptor"),
        descriptor: EffectDescriptor::new(
            CountingEffect::EFFECT_TYPE,
            "archived",
            CountingEffect::SCHEMA_VERSION,
            "test-v1",
            "archived-input",
        ),
        outcome: EffectOutcomePayload::Succeeded {
            output: json!({ "value": 10 }),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };
    let ancestor = EffectHistory::from_records("root_flow", vec![record.clone()])
        .expect("ancestor history indexes");
    let torn = EffectHistory::from_records("torn_flow", Vec::new()).expect("empty torn history");

    let joined = ancestor
        .joined_with(&torn, &StageKey::from("effect_stage"))
        .expect("histories join");

    assert_eq!(joined.recorded_flow_id().as_str(), "root_flow");
    assert!(joined.find_group(&record.cursor).is_some());

    let empty = EffectHistory::from_records("older_flow", Vec::new()).expect("empty ancestor");
    let unjoined = empty
        .joined_with(&torn, &StageKey::from("effect_stage"))
        .expect("empty histories join");
    assert_eq!(
        unjoined.recorded_flow_id().as_str(),
        "torn_flow",
        "with no evidence anywhere the head keeps naming the root"
    );
}

#[tokio::test]
async fn generated_pre_effect_preflight_distinguishes_miss_hit_and_in_doubt() {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));

    let fresh_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut fresh = EffectsCore::new(invocation_context_with_mode(
        fresh_journal.clone(),
        parent.clone(),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
    ));
    fresh
        .preflight_next_effect_cursor_is_empty()
        .await
        .expect("a fresh live position is a Miss");
    assert!(fresh_journal.events().is_empty());

    let completed_cursor = EffectCursor::new("archived_flow", "effect_stage", 1_u64, 0_u32);
    let completed_record = EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: completed_cursor,
        descriptor_hash: EffectDescriptorHash::new("archived-descriptor"),
        descriptor: EffectDescriptor::new(
            CountingEffect::EFFECT_TYPE,
            "archived",
            CountingEffect::SCHEMA_VERSION,
            "test-v1",
            "archived-input",
        ),
        outcome: EffectOutcomePayload::Succeeded {
            output: json!({"value": 10}),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };
    let completed_history = Arc::new(
        EffectHistory::from_records("archived_flow", vec![completed_record])
            .expect("completed history indexes"),
    );
    let completed_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut completed = EffectsCore::new(invocation_context_with_mode(
        completed_journal.clone(),
        parent.clone(),
        Some(completed_history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    ));
    let completed_error = completed
        .preflight_next_effect_cursor_is_empty()
        .await
        .expect_err("a pre-effect failure cannot replace an archived completion");
    assert!(matches!(
        completed_error,
        EffectError::EffectProvenanceMismatch(ref message)
            if message.contains("replace an existing terminal")
    ));
    assert!(
        completed_journal.events().is_empty(),
        "preflight is read-only and preserves the archived terminal"
    );

    let in_doubt_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut in_doubt_ctx = invocation_context_with_mode(
        in_doubt_journal.clone(),
        parent.clone(),
        None,
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    let cursor = EffectCursor::new(
        "archived_flow",
        in_doubt_ctx.stage.stage_key.clone(),
        in_doubt_ctx.input_seq.0,
        0_u32,
    );
    let affine = AffineCountingEffect {
        calls: Arc::new(AtomicUsize::new(0)),
        binding: bound(),
    };
    let descriptor = descriptor_for_effect(
        &affine,
        in_doubt_ctx.stage.stage_logic_version.clone(),
        AffineCountingEffect::EFFECT_TYPE,
        AffineCountingEffect::SCHEMA_VERSION,
        obzenflow_core::EffectBindingIdentity::Portless,
    )
    .expect("affine descriptor");
    let descriptor_hash = descriptor_hash(&descriptor).expect("affine descriptor hash");
    let started = EffectAttemptStarted {
        cursor: cursor.clone(),
        descriptor_hash,
        effect_type: EffectType::new(AffineCountingEffect::EFFECT_TYPE),
        attempt: EffectAttemptOrdinal::new(1),
        outcome_group_id: effect_outcome_group_id(&cursor),
        causal_input_id: parent.envelope.provenance.event.id,
    };
    let start = build_effect_attempt_started_event(
        in_doubt_ctx.stage.writer_id,
        &in_doubt_ctx.parent,
        started,
        descriptor,
        in_doubt_ctx.stage.lineage,
    )
    .expect("Start event");
    let archived_start = EffectHistory::from_cursor_history_for_test(
        "archived_flow",
        cursor,
        EffectCursorHistory {
            attempts: vec![EffectAttemptStarted::try_from_event(&start)
                .expect("archived Start payload decodes")],
            attempt_events: std::collections::BTreeMap::from([(
                EffectAttemptOrdinal::new(1),
                start,
            )]),
            ..EffectCursorHistory::default()
        },
    )
    .expect("archived in-doubt history is valid");
    stage_mut(&mut in_doubt_ctx).effect_history = Some(Arc::new(archived_start));
    let mut in_doubt = EffectsCore::new(in_doubt_ctx);
    let in_doubt_error = in_doubt
        .preflight_next_effect_cursor_is_empty()
        .await
        .expect_err("a pre-effect failure cannot erase an archived Start");
    assert!(matches!(
        in_doubt_error,
        EffectError::EffectProvenanceMismatch(ref message)
            if message.contains("erase in-doubt Start(1)")
    ));
    assert!(
        in_doubt_journal.events().is_empty(),
        "preflight preserves the archived Start without rematerialising or abandoning it"
    );
}

#[tokio::test]
async fn selected_effect_history_excludes_later_cursor_commitments() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let mut effects = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(stage.into()),
        None,
    ));
    let calls = Arc::new(AtomicUsize::new(0));
    effects
        .perform(AffineCountingEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .unwrap();
    let cursor = cursor_started_in(&journal);
    let erased: Arc<dyn Journal<ChainEvent>> = journal.clone();
    let selected = current_cursor_history(&erased, &cursor)
        .await
        .unwrap()
        .causal;
    assert!(!selected.clock().clocks.is_empty());
    effects
        .perform(AffineCountingEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let selected_after = current_cursor_history(&erased, &cursor)
        .await
        .unwrap()
        .causal;
    assert_eq!(
        selected_after, selected,
        "preloading later cursors is not causal admission"
    );
}

async fn affine_scope_matrix_histories(
    parent: &JournalRecord<ChainPayload>,
) -> (Arc<EffectHistory>, Arc<EffectHistory>) {
    let stage_id = StageId::new();
    let completed_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut completed = EffectsCore::new(invocation_context(
        completed_journal.clone(),
        parent.clone(),
        None,
    ));
    completed
        .perform(AffineCountingEffect {
            binding: bound(),
            calls: Arc::new(AtomicUsize::new(0)),
        })
        .await
        .expect("scope-matrix completed archive");
    let completed_cursor = cursor_started_in(&completed_journal);
    let completed_history = archive_current_cursor(&completed_journal, &completed_cursor).await;

    let in_doubt_journal = Arc::new(MemoryJournal::failing_group(
        JournalOwner::stage(stage_id),
        "effect-outcome:v1:",
    ));
    let mut in_doubt = EffectsCore::new(invocation_context(
        in_doubt_journal.clone(),
        parent.clone(),
        None,
    ));
    assert!(matches!(
        in_doubt
            .perform(AffineCountingEffect {
                binding: bound(),
                calls: Arc::new(AtomicUsize::new(0)),
            })
            .await,
        Err(EffectError::Journal(_))
    ));
    assert!(
        in_doubt.authoring_halt_fatal().is_none(),
        "a journal failure keeps its retry disposition (FLOWIP-010t B11)"
    );
    let in_doubt_cursor = cursor_started_in(&in_doubt_journal);
    let in_doubt_history = archive_current_cursor(&in_doubt_journal, &in_doubt_cursor).await;

    (completed_history, in_doubt_history)
}

fn effect_rows(journal: &MemoryJournal<ChainEvent>) -> usize {
    journal
        .events()
        .iter()
        .filter(|envelope| !matches!(envelope.payload, ChainPayload::FlowControl(_)))
        .count()
}

fn direct_fact_scope(
    runtime_execution: &crate::execution::RuntimeExecution,
    stage_id: StageId,
) -> obzenflow_core::MiddlewareExecutionScope {
    runtime_execution.handler_scope_for(crate::execution::ExecutionPositionSource::Data {
        stage_id,
        position: StageInputPosition(1),
        generation: None,
    })
}

async fn assert_scope_matrix_hit(
    runtime_execution: crate::execution::RuntimeExecution,
    history: Arc<EffectHistory>,
    parent: JournalRecord<ChainPayload>,
    expected_scope: obzenflow_core::MiddlewareExecutionScope,
) {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let admission = crate::backpressure::DirectFactAdmission::new(
        obzenflow_core::EventType::from("test.scope-matrix"),
        NonZeroU64::new(3).expect("non-zero direct-fact bound"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = invocation_context_with_mode(
        journal.clone(),
        parent,
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
    );
    set_execution(&mut ctx, runtime_execution.clone());
    ctx.backpressure_writer =
        BackpressureWriter::disabled().with_direct_fact_admission(admission.clone());
    assert_eq!(
        direct_fact_scope(&runtime_execution, ctx.stage.stage_id),
        expected_scope
    );

    let mut effects = EffectsCore::new(ctx);
    effects
        .perform(AffineCountingEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect("a history Hit reconstructs without live admission");

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(!admission.is_requested());
    assert_eq!(
        admission.close().expect("reconstruction lease closes"),
        2,
        "the archived Start and terminal are reconstructed track-only"
    );
    assert_eq!(journal.events().len(), 2);
}

async fn assert_scope_matrix_executable(
    runtime_execution: crate::execution::RuntimeExecution,
    history: Option<Arc<EffectHistory>>,
    parent: JournalRecord<ChainPayload>,
    expected_prefix_rows: usize,
) {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let admission = crate::backpressure::DirectFactAdmission::new(
        obzenflow_core::EventType::from("test.scope-matrix"),
        NonZeroU64::new(3).expect("non-zero direct-fact bound"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = invocation_context_with_mode(
        journal.clone(),
        parent,
        history,
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    set_execution(&mut ctx, runtime_execution.clone());
    ctx.backpressure_writer =
        BackpressureWriter::disabled().with_direct_fact_admission(admission.clone());
    assert_eq!(
        direct_fact_scope(&runtime_execution, ctx.stage.stage_id),
        obzenflow_core::MiddlewareExecutionScope::ResumeHandler
    );
    let effect_stage = ctx.stage.stage_id;

    let effect_calls = calls.clone();
    let mut effects = EffectsCore::new(ctx);
    let task = tokio::spawn(async move {
        effects
            .perform(AffineCountingEffect {
                binding: bound(),
                calls: effect_calls,
            })
            .await
    });

    for _ in 0..32 {
        if admission.is_requested() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        admission.is_requested(),
        "the executable branch must park at the live admission barrier"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        effect_rows(&journal),
        expected_prefix_rows,
        "only the reconstruction prefix may exist before live admission"
    );

    let lease = crate::backpressure::DirectFactLease::try_acquire(
        &BackpressureWriter::disabled(),
        NonZeroU64::new(3).expect("non-zero direct-fact bound"),
    )
    .expect("local-bound admission succeeds")
    .expect("off mode grants a local affine lease");
    admission.grant(lease).expect("single live grant");
    task.await
        .expect("scope-matrix task joins")
        .expect("admitted affine execution succeeds");

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        direct_fact_scope(&runtime_execution, effect_stage),
        obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        "the stage crossed before its first live action, so its later work is live \
         (FLOWIP-134k §3)"
    );
    assert_eq!(
        admission.close().expect("admitted lease closes"),
        expected_prefix_rows as u64 + 2,
        "one live Start and one terminal settle after any reconstructed prefix"
    );
}

async fn assert_scope_matrix_recording_ends(
    runtime_execution: crate::execution::RuntimeExecution,
    history: Option<Arc<EffectHistory>>,
    parent: JournalRecord<ChainPayload>,
) {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let admission = crate::backpressure::DirectFactAdmission::new(
        obzenflow_core::EventType::from("test.scope-matrix"),
        NonZeroU64::new(3).expect("non-zero direct-fact bound"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = invocation_context_with_mode(
        journal.clone(),
        parent,
        history,
        EffectRuntimeMode::ReplayIncomplete,
        EffectPortRegistry::new(),
    );
    set_execution(&mut ctx, runtime_execution);
    ctx.backpressure_writer =
        BackpressureWriter::disabled().with_direct_fact_admission(admission.clone());

    let mut effects = EffectsCore::new(ctx);
    assert!(matches!(
        effects
            .perform(AffineCountingEffect {
                binding: bound(),
                calls: calls.clone(),
            })
            .await,
        Err(EffectError::RecordingEnded { .. })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(
        !admission.is_requested(),
        "a replay never requests live admission"
    );
    assert!(
        journal.events().is_empty(),
        "a replay authors nothing past the end of its recording"
    );
    assert_eq!(
        effects.authoring_halt_fatal().map(|fatal| fatal.reason),
        Some(obzenflow_core::event::StageFatalReason::RecordingEnded)
    );
}

#[tokio::test]
async fn direct_fact_execution_scope_matrix_separates_reconstruction_from_live_admission() {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));
    let (completed_history, in_doubt_history) = affine_scope_matrix_histories(&parent).await;

    let strict = crate::execution::RuntimeExecution::from_effect_runtime_mode(
        EffectRuntimeMode::ReplayStrict,
        None,
    );
    assert_scope_matrix_hit(
        strict.clone(),
        completed_history.clone(),
        parent.clone(),
        obzenflow_core::MiddlewareExecutionScope::StrictReplayHandler,
    )
    .await;

    let strict_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let strict_admission = crate::backpressure::DirectFactAdmission::new(
        obzenflow_core::EventType::from("test.scope-matrix"),
        NonZeroU64::new(3).expect("non-zero direct-fact bound"),
    );
    let strict_calls = Arc::new(AtomicUsize::new(0));
    let mut strict_ctx = invocation_context_with_mode(
        strict_journal.clone(),
        parent.clone(),
        Some(in_doubt_history.clone()),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
    );
    set_execution(&mut strict_ctx, strict);
    strict_ctx.backpressure_writer =
        BackpressureWriter::disabled().with_direct_fact_admission(strict_admission.clone());
    let mut strict_effects = EffectsCore::new(strict_ctx);
    assert!(matches!(
        strict_effects
            .perform(AffineCountingEffect {
                binding: bound(),
                calls: strict_calls.clone(),
            })
            .await,
        Err(EffectError::RecordingEnded { .. })
    ));
    // FLOWIP-134i B13: the in-doubt attempt ends the replay whatever the
    // handler does with the error.
    assert_eq!(
        strict_effects
            .authoring_halt_fatal()
            .map(|fatal| fatal.reason),
        Some(obzenflow_core::event::StageFatalReason::RecordingEnded)
    );
    assert!(matches!(
        strict_effects.ensure_authoring_open(),
        Err(EffectError::RecordingEnded { .. })
    ));
    assert_eq!(strict_calls.load(Ordering::SeqCst), 0);
    assert!(!strict_admission.is_requested());
    assert!(strict_journal.events().is_empty());
    assert_eq!(
        strict_admission
            .close()
            .expect("strict reconstruction lease closes"),
        0
    );

    // FLOWIP-134i B13: an incomplete replay reconstructs a hit under strict
    // scope and ends at a miss or an in-doubt attempt without live admission.
    let incomplete = crate::execution::RuntimeExecution::from_effect_runtime_mode(
        EffectRuntimeMode::ReplayIncomplete,
        None,
    );
    assert_scope_matrix_hit(
        incomplete.clone(),
        completed_history.clone(),
        parent.clone(),
        obzenflow_core::MiddlewareExecutionScope::StrictReplayHandler,
    )
    .await;
    assert_scope_matrix_recording_ends(incomplete.clone(), None, parent.clone()).await;
    assert_scope_matrix_recording_ends(incomplete, Some(in_doubt_history.clone()), parent.clone())
        .await;

    let resume_hit = resume_execution();
    assert_scope_matrix_hit(
        resume_hit,
        completed_history,
        parent.clone(),
        obzenflow_core::MiddlewareExecutionScope::ResumeHandler,
    )
    .await;
    assert_scope_matrix_executable(resume_execution(), None, parent.clone(), 0).await;
    assert_scope_matrix_executable(resume_execution(), Some(in_doubt_history), parent, 1).await;
}

#[tokio::test]
async fn generated_resume_withheld_credit_precedes_named_port_resolution() {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));

    let archived_journal = Arc::new(MemoryJournal::failing_group(
        JournalOwner::stage(stage_id),
        "effect-outcome:v1:",
    ));
    let archived_binding = deferred_named_affine_binding(
        41,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let archived_registry = registry_with_binding(&archived_binding);
    let mut archived = EffectsCore::new(named_affine_invocation_context_with_mode(
        archived_journal.clone(),
        parent.clone(),
        None,
        EffectRuntimeMode::Live,
        archived_registry.into_run_registry(),
        &archived_binding,
    ));
    assert!(matches!(
        archived
            .perform(NamedAffineCountingEffect {
                binding: archived_binding.invocation(),
            })
            .await,
        Err(EffectError::Journal(_))
    ));
    let archived_cursor = cursor_started_in(&archived_journal);
    let in_doubt_history = archive_current_cursor(&archived_journal, &archived_cursor).await;

    for (history, expected_prefix_rows) in
        [(None, 0_usize), (Some(in_doubt_history.clone()), 1_usize)]
    {
        let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
        let resolver_calls = Arc::new(AtomicUsize::new(0));
        let port_calls = Arc::new(AtomicUsize::new(0));
        let binding = deferred_named_affine_binding(41, resolver_calls.clone(), port_calls.clone());
        let registry = registry_with_binding(&binding);
        let admission = crate::backpressure::DirectFactAdmission::new(
            obzenflow_core::EventType::from("test.named-affine-resume"),
            NonZeroU64::new(3).expect("non-zero direct-fact bound"),
        );
        let mut ctx = named_affine_invocation_context_with_mode(
            journal.clone(),
            parent.clone(),
            history,
            EffectRuntimeMode::Resume,
            registry.into_run_registry(),
            &binding,
        );
        set_execution(&mut ctx, resume_execution());
        ctx.backpressure_writer =
            BackpressureWriter::disabled().with_direct_fact_admission(admission.clone());
        let invocation = binding.invocation();
        let mut effects = EffectsCore::new(ctx);
        let task = tokio::spawn(async move {
            effects
                .perform(NamedAffineCountingEffect {
                    binding: invocation,
                })
                .await
        });

        for _ in 0..64 {
            if admission.is_requested() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            admission.is_requested(),
            "a resumed live continuation must park at generated admission"
        );
        assert_eq!(
            resolver_calls.load(Ordering::SeqCst),
            0,
            "withheld credit must prevent credential and client resolution"
        );
        assert_eq!(port_calls.load(Ordering::SeqCst), 0);
        assert_eq!(effect_rows(&journal), expected_prefix_rows);

        let lease = crate::backpressure::DirectFactLease::try_acquire(
            &BackpressureWriter::disabled(),
            NonZeroU64::new(3).expect("non-zero direct-fact bound"),
        )
        .expect("local admission succeeds")
        .expect("disabled global backpressure grants a local lease");
        admission.grant(lease).expect("single live grant");
        task.await
            .expect("resume task joins")
            .expect("admitted named affine effect succeeds");

        assert_eq!(resolver_calls.load(Ordering::SeqCst), 1);
        assert_eq!(port_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            admission.close().expect("admitted lease closes"),
            expected_prefix_rows as u64 + 2
        );
    }
}

#[tokio::test]
async fn affine_start_append_failure_authors_no_terminal_and_never_executes() {
    let stage_id = StageId::new();
    let journal = Arc::new(FailingStartJournal::new(JournalOwner::stage(stage_id)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));

    let error = effects
        .perform(AffineCountingEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect_err("injected Start append failure must escape");

    assert!(matches!(error, EffectError::Journal(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        journal.attempted_event_types(),
        vec![EffectAttemptStarted::event_type_name()],
        "a failed Start cut must not attempt an effect terminal"
    );
    assert!(journal
        .read_all_unordered()
        .await
        .expect("failed journal remains readable")
        .is_empty());
}

#[tokio::test]
async fn failed_start_commit_skips_call() {
    let stage_id = StageId::new();
    let journal = Arc::new(FailingStartJournal::new(JournalOwner::stage(stage_id)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));

    let error = effects
        .perform(AtMostOnceCountingEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect_err("a failed start commit escapes before the call");

    assert!(matches!(error, EffectError::Journal(_)), "{error:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        journal.attempted_event_types(),
        vec![EffectAttemptStarted::event_type_name()]
    );
}

#[tokio::test]
async fn at_most_once_in_doubt_attempt_records_abandonment() {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));
    let calls = Arc::new(AtomicUsize::new(0));
    let crashed_journal = Arc::new(MemoryJournal::failing_group(
        JournalOwner::stage(stage_id),
        "effect-outcome:v1:",
    ));
    let mut crashed = EffectsCore::new(invocation_context(
        crashed_journal.clone(),
        parent.clone(),
        None,
    ));
    assert!(matches!(
        crashed
            .perform(AtMostOnceCountingEffect {
                binding: bound(),
                calls: calls.clone(),
            })
            .await,
        Err(EffectError::Journal(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let cursor = cursor_started_in(&crashed_journal);
    let in_doubt = archive_current_cursor(&crashed_journal, &cursor).await;

    let resumed_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut resumed = EffectsCore::new(invocation_context_with_mode(
        resumed_journal.clone(),
        parent,
        Some(in_doubt),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    ));
    let error = resumed
        .perform(AtMostOnceCountingEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect_err("an in-doubt at-most-once call settles abandoned");

    assert!(
        matches!(
            &error,
            EffectError::RecoveryAbandoned { failure_source, code, .. }
                if failure_source.as_str() == "recovery"
                    && code.as_str() == "at_most_once_in_doubt"
        ),
        "{error:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "resume makes no second call"
    );
    assert_eq!(
        resumed_journal
            .events()
            .iter()
            .filter(|envelope| EffectRecoveryAbandoned::matches_event_type(&envelope.event_type()))
            .count(),
        1
    );
}

#[tokio::test]
async fn emit_rejects_contexts_without_output_emission_support() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut effects = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));

    let err = effects
        .emit(FirstOutput { value: 1 })
        .await
        .expect_err("perform-only contexts must reject emitted outputs");

    assert!(matches!(
        err,
        EffectError::EmitUnsupported { stage_key } if stage_key == "effect_stage"
    ));
    assert!(journal.events().is_empty());
}

#[tokio::test]
async fn emit_outside_outcome_contract_refused() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    ctx.emit_enabled = true;
    stage_mut(&mut ctx).output_contract = output_contract_for::<FirstOutput>();
    let mut effects = EffectsCore::new(ctx);

    let err = effects
        .emit(SecondOutput {
            value: "second".to_string(),
        })
        .await
        .expect_err("undeclared output fact types must fail closed");

    assert!(matches!(
        err,
        EffectError::UndeclaredOutput {
            stage_key,
            event_type,
        } if stage_key == "effect_stage" && event_type == SecondOutput::event_type_name()
    ));
    assert!(journal.events().is_empty());
}

#[tokio::test]
async fn emit_commits_declared_fact_type_immediately() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    ctx.emit_enabled = true;
    stage_mut(&mut ctx).output_contract = output_contract_for::<FirstOutput>();
    let mut effects = EffectsCore::new(ctx);

    effects
        .emit(FirstOutput { value: 7 })
        .await
        .expect("declared output fact should be accepted");

    let events = journal.events();
    assert_eq!(events.len(), 1);
    assert!(events[0].is_fact());
    assert_eq!(
        events[0].event_type(),
        FirstOutput::event_type_name().as_str()
    );
}

#[test]
fn typed_completion_requires_explicit_empty_success() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let ctx = invocation_context(journal, parent_envelope(WriterId::from(stage_id)), None);
    let effects = Effects::<FirstOutput, Allowed<()>>::new(ctx);

    assert!(matches!(
        effects.complete(),
        Err(EffectError::CompletedWithoutOutput { stage_key })
            if stage_key == "effect_stage"
    ));

    let receipt = effects
        .complete_empty()
        .expect("an explicitly empty invocation completes");
    assert_eq!(receipt.committed_fact_count(), 0);
    assert!(receipt.committed_fact_types().is_empty());
}

#[tokio::test]
async fn typed_completion_reports_direct_facts_in_commit_order() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(journal, parent_envelope(WriterId::from(stage_id)), None);
    ctx.emit_enabled = true;
    stage_mut(&mut ctx).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<FirstOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);
    let mut effects =
        Effects::<obzenflow_core::outcome![FirstOutput | SecondOutput], Allowed<()>>::new(ctx);

    effects.emit(FirstOutput { value: 1 }).await.unwrap();
    effects
        .emit(SecondOutput {
            value: "second".to_string(),
        })
        .await
        .unwrap();

    assert!(matches!(
        effects.complete_empty(),
        Err(EffectError::CompletedEmptyWithOutput {
            stage_key,
            committed: 2,
        }) if stage_key == "effect_stage"
    ));
    let receipt = effects
        .complete()
        .expect("committed facts complete normally");
    assert_eq!(receipt.committed_fact_count(), 2);
    assert_eq!(
        receipt.committed_fact_types(),
        &[FirstOutput::descriptor(), SecondOutput::descriptor()]
    );
}

#[tokio::test]
async fn typed_completion_counts_effect_outcome_facts() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(journal, parent_envelope(WriterId::from(stage_id)), None);
    stage_mut(&mut ctx).output_contract = output_contract_for::<CountingOutput>();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = Effects::<CountingOutput, Allowed<(CountingEffect, ())>>::new(ctx);

    effects
        .perform(CountingEffect {
            binding: bound(),
            value: 7,
            label: "completion",
            calls: calls.clone(),
        })
        .await
        .expect("effect succeeds");

    let receipt = effects.complete().expect("effect fact counts as output");
    assert_eq!(receipt.committed_fact_count(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        receipt.committed_fact_types()[0],
        CountingOutput::descriptor()
    );
}

/// Completion is a receipt, not a transaction: an authoring error after this
/// immediate emit cannot roll the fact back.
#[tokio::test]
async fn typed_emit_remains_durable_when_handler_later_errors() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    ctx.emit_enabled = true;
    stage_mut(&mut ctx).output_contract = output_contract_for::<FirstOutput>();
    let mut effects = Effects::<FirstOutput, Allowed<()>>::new(ctx);

    effects.emit(FirstOutput { value: 9 }).await.unwrap();
    let handler_result: Result<(), HandlerError> =
        Err(HandlerError::Domain("failure after emit".to_string()));
    assert!(handler_result.is_err());
    drop(effects);

    assert_eq!(journal.events().len(), 1, "the emitted fact stays durable");
}

#[tokio::test]
async fn effectful_stateful_folds_committed_facts_before_returning_decide_error() {
    use crate::stages::common::handlers::{
        EffectfulStatefulHandlerAdapter, UnifiedStatefulHandler,
    };

    let stage_id = StageId::new();
    let writer_id = WriterId::from(stage_id);
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let input = ChainEventFactory::data_event(
        writer_id,
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );
    let parent =
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone());
    let mut effect_context = invocation_context(journal.clone(), parent, None);
    effect_context.emit_enabled = true;
    stage_mut(&mut effect_context).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<FirstOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);

    let mut adapter = EffectfulStatefulHandlerAdapter::new(
        EmitThenErrorStateful,
        test_allow_all_effect_boundary(),
    );
    let mut state = Vec::new();

    let error = adapter
        .accumulate(
            &mut state,
            input,
            Some(effect_context),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await
        .expect_err("the original decide error must still propagate");

    assert!(
        matches!(
            &error,
            HandlerError::Domain(message)
                if message == "failure after committed facts"
        ),
        "unexpected adapter error: {error:?}"
    );
    assert_eq!(
        state,
        vec!["first:9".to_string(), "second-9".to_string()],
        "committed facts must fold in order"
    );

    let events = journal.events();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0].event_type(),
        FirstOutput::event_type_name().as_str()
    );
    assert_eq!(
        events[1].event_type(),
        SecondOutput::event_type_name().as_str()
    );
}

#[tokio::test]
async fn effectful_stateful_decide_error_without_commit_leaves_state_unchanged() {
    use crate::stages::common::handlers::{
        EffectfulStatefulHandlerAdapter, UnifiedStatefulHandler,
    };

    let stage_id = StageId::new();
    let writer_id = WriterId::from(stage_id);
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let input = ChainEventFactory::data_event(
        writer_id,
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );
    let parent =
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone());
    let mut effect_context = invocation_context(journal.clone(), parent, None);
    effect_context.emit_enabled = true;
    stage_mut(&mut effect_context).output_contract = output_contract_for::<FirstOutput>();

    let mut adapter = EffectfulStatefulHandlerAdapter::new(
        SingleFactErrorStateful {
            emit: false,
            fail_apply: false,
        },
        test_allow_all_effect_boundary(),
    );
    let mut state = vec![7];

    let error = adapter
        .accumulate(
            &mut state,
            input,
            Some(effect_context),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await
        .expect_err("the decide error must propagate");

    assert!(
        matches!(
            error,
            HandlerError::Domain(ref message)
                if message == "decide failed"
        ),
        "{error:?}"
    );
    assert_eq!(state, vec![7]);
    let events = journal.events();
    assert_eq!(
        events
            .iter()
            .map(|event| settlement_input(&event.authored()))
            .collect::<Vec<_>>(),
        [Some(1)],
        "the error records only its input's settlement (FLOWIP-134k B11)"
    );
}

fn settlement_input(event: &ChainEvent) -> Option<u64> {
    let provenance = event.effect_provenance.as_ref()?;
    (provenance.descriptor.effect_type.is_settlement() && event.event_type() == CAPTURE_EVENT_TYPE)
        .then(|| provenance.cursor.input_seq.get())
}

#[tokio::test]
async fn stateful_effect_guarantee_selects_entry_point() {
    use crate::stages::common::handlers::{
        EffectfulStatefulHandlerAdapter, UnifiedStatefulHandler,
    };

    let make_input = |stage_id: StageId| {
        ChainEventFactory::data_event(
            WriterId::from(stage_id),
            FirstOutput::event_type_name(),
            FirstOutput::payload_schema_version(),
            json!({ "value": 7 }),
        )
    };

    let repeatable_stage = StageId::new();
    let repeatable_input = make_input(repeatable_stage);
    let repeatable_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(repeatable_stage)));
    let mut repeatable_context = invocation_context(
        repeatable_journal,
        crate::testing::causal_fixture::committed_input(
            JournalWriterId::new(),
            repeatable_input.clone(),
        ),
        None,
    );
    repeatable_context.emit_enabled = true;
    stage_mut(&mut repeatable_context).output_contract = output_contract_for::<CountingOutput>();
    let repeatable_calls = Arc::new(AtomicUsize::new(0));
    let (repeatable_boundary, repeatable_entries) = recording_entry_point_boundary();
    let mut repeatable = EffectfulStatefulHandlerAdapter::new(
        RepeatableBoundaryStateful {
            calls: repeatable_calls.clone(),
        },
        repeatable_boundary,
    );
    let mut repeatable_state = Vec::new();
    repeatable
        .accumulate(
            &mut repeatable_state,
            repeatable_input,
            Some(repeatable_context),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await
        .expect("repeatable stateful effect succeeds");
    assert_eq!(repeatable_calls.load(Ordering::SeqCst), 1);
    assert_eq!(repeatable_state, vec![8]);
    assert_eq!(repeatable_entries.repeatable.load(Ordering::SeqCst), 1);
    assert_eq!(repeatable_entries.single_use.load(Ordering::SeqCst), 0);
    assert_eq!(repeatable_entries.affine.load(Ordering::SeqCst), 0);

    let transactional_stage = StageId::new();
    let transactional_input = make_input(transactional_stage);
    let transactional_journal =
        Arc::new(MemoryJournal::new(JournalOwner::stage(transactional_stage)));
    let transactional_calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: transactional_calls.clone(),
        commit: true,
    }));
    let mut transactional_context = transactional_invocation_context_with_mode(
        transactional_journal,
        crate::testing::causal_fixture::committed_input(
            JournalWriterId::new(),
            transactional_input.clone(),
        ),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    );
    transactional_context.emit_enabled = true;
    stage_mut(&mut transactional_context).output_contract = output_contract_for::<CountingOutput>();
    let (transactional_boundary, transactional_entries) = recording_entry_point_boundary();
    let mut transactional = EffectfulStatefulHandlerAdapter::new(
        TransactionalBoundaryStateful { ledger },
        transactional_boundary,
    );
    let mut transactional_state = Vec::new();
    transactional
        .accumulate(
            &mut transactional_state,
            transactional_input,
            Some(transactional_context),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await
        .expect("transactional stateful effect succeeds");
    assert_eq!(transactional_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transactional_state, vec![1_007]);
    assert_eq!(transactional_entries.repeatable.load(Ordering::SeqCst), 0);
    assert_eq!(transactional_entries.single_use.load(Ordering::SeqCst), 1);
    assert_eq!(transactional_entries.affine.load(Ordering::SeqCst), 0);

    let affine_stage = StageId::new();
    let affine_input = make_input(affine_stage);
    let affine_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(affine_stage)));
    let mut affine_context = invocation_context(
        affine_journal,
        crate::testing::causal_fixture::committed_input(
            JournalWriterId::new(),
            affine_input.clone(),
        ),
        None,
    );
    affine_context.emit_enabled = true;
    stage_mut(&mut affine_context).output_contract = output_contract_for::<CountingOutput>();
    let affine_calls = Arc::new(AtomicUsize::new(0));
    let (affine_boundary, affine_entries) = recording_entry_point_boundary();
    let mut affine = EffectfulStatefulHandlerAdapter::new(
        AffineBoundaryStateful {
            calls: affine_calls.clone(),
        },
        affine_boundary,
    );
    let mut affine_state = Vec::new();
    affine
        .accumulate(
            &mut affine_state,
            affine_input,
            Some(affine_context),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await
        .expect("affine stateful effect succeeds");
    assert_eq!(affine_calls.load(Ordering::SeqCst), 1);
    assert_eq!(affine_state, vec![1]);
    assert_eq!(affine_entries.repeatable.load(Ordering::SeqCst), 0);
    assert_eq!(affine_entries.single_use.load(Ordering::SeqCst), 0);
    assert_eq!(affine_entries.affine.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn effectful_stateful_resume_suppresses_catch_up_and_guards_a_live_miss() {
    use crate::stages::common::handlers::{
        EffectfulStatefulHandlerAdapter, UnifiedStatefulHandler,
    };

    let stage_id = StageId::new();
    let input = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );

    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live_context = invocation_context(
        live_journal.clone(),
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone()),
        None,
    );
    live_context.emit_enabled = true;
    stage_mut(&mut live_context).output_contract = output_contract_for::<CountingOutput>();
    let live_calls = Arc::new(AtomicUsize::new(0));
    let (live_boundary, live_entries) = recording_entry_point_boundary();
    let mut live = EffectfulStatefulHandlerAdapter::new(
        RepeatableBoundaryStateful {
            calls: live_calls.clone(),
        },
        live_boundary,
    );
    let mut live_state = Vec::new();
    live.accumulate(
        &mut live_state,
        input.clone(),
        Some(live_context),
        obzenflow_core::MiddlewareExecutionScope::LiveHandler,
    )
    .await
    .expect("live stateful effect succeeds");
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);
    assert_eq!(live_entries.repeatable.load(Ordering::SeqCst), 1);

    let records = effect_records(&live_journal);
    let recorded_flow_id = records[0].cursor.recorded_flow_id.clone();
    let history = Arc::new(
        EffectHistory::from_records(recorded_flow_id, records)
            .expect("live stateful effect history indexes"),
    );
    let catch_up_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut catch_up_context = invocation_context_with_mode(
        catch_up_journal,
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone()),
        Some(history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    catch_up_context.emit_enabled = true;
    stage_mut(&mut catch_up_context).output_contract = output_contract_for::<CountingOutput>();
    let catch_up_calls = Arc::new(AtomicUsize::new(0));
    let (catch_up_boundary, catch_up_entries) = recording_entry_point_boundary();
    let mut catch_up = EffectfulStatefulHandlerAdapter::new(
        RepeatableBoundaryStateful {
            calls: catch_up_calls.clone(),
        },
        catch_up_boundary,
    );
    let mut catch_up_state = Vec::new();
    catch_up
        .accumulate(
            &mut catch_up_state,
            input.clone(),
            Some(catch_up_context),
            obzenflow_core::MiddlewareExecutionScope::ResumeHandler,
        )
        .await
        .expect("resume catch-up reuses the recorded effect");
    assert_eq!(catch_up_calls.load(Ordering::SeqCst), 0);
    assert_eq!(catch_up_entries.repeatable.load(Ordering::SeqCst), 0);
    assert_eq!(catch_up_state, live_state);

    let miss_history = Arc::new(
        EffectHistory::from_records("archived_flow", Vec::new())
            .expect("empty resume history indexes"),
    );
    let miss_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut miss_context = invocation_context_with_mode(
        miss_journal,
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone()),
        Some(miss_history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    miss_context.emit_enabled = true;
    stage_mut(&mut miss_context).output_contract = output_contract_for::<CountingOutput>();
    let miss_calls = Arc::new(AtomicUsize::new(0));
    let (miss_boundary, miss_entries) = recording_entry_point_boundary();
    let mut miss = EffectfulStatefulHandlerAdapter::new(
        RepeatableBoundaryStateful {
            calls: miss_calls.clone(),
        },
        miss_boundary,
    );
    let mut miss_state = Vec::new();
    miss.accumulate(
        &mut miss_state,
        input,
        Some(miss_context),
        obzenflow_core::MiddlewareExecutionScope::ResumeHandler,
    )
    .await
    .expect("resume live miss executes through the boundary");
    assert_eq!(miss_calls.load(Ordering::SeqCst), 1);
    assert_eq!(miss_entries.repeatable.load(Ordering::SeqCst), 1);
    assert_eq!(miss_state, vec![10]);
}

#[tokio::test]
async fn stateful_policy_fact_append_failure_resumes_without_reconsulting_or_reexecuting() {
    use crate::stages::common::handlers::{
        EffectfulStatefulHandlerAdapter, UnifiedStatefulHandler,
    };

    let stage_id = StageId::new();
    let input = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 11 }),
    );
    let failing_journal = Arc::new(MemoryJournal::failing_event(
        JournalOwner::stage(stage_id),
        SecondOutput::event_type_name(),
    ));
    let mut live_context = invocation_context(
        failing_journal.clone(),
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone()),
        None,
    );
    live_context.emit_enabled = true;
    stage_mut(&mut live_context).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<CountingOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);
    let live_effect_calls = Arc::new(AtomicUsize::new(0));
    let live_consults = Arc::new(AtomicUsize::new(0));
    let mut live = EffectfulStatefulHandlerAdapter::new(
        PolicyTranslationStateful {
            effect_calls: live_effect_calls.clone(),
        },
        Arc::new(CountingAbortBoundary {
            consults: live_consults.clone(),
        }),
    );
    let mut live_state = Vec::new();
    let error = live
        .accumulate(
            &mut live_state,
            input.clone(),
            Some(live_context),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await
        .expect_err("the domain-fact append failure leaves the input unsettled");
    assert!(matches!(
        error,
        HandlerError::PermanentFailure(_) | HandlerError::Fatal(_)
    ));
    assert_eq!(live_consults.load(Ordering::SeqCst), 1);
    assert_eq!(live_effect_calls.load(Ordering::SeqCst), 0);
    assert!(live_state.is_empty());

    let records = effect_records(&failing_journal);
    assert_eq!(records.len(), 1, "the failed effect remains durable");
    assert!(matches!(
        records[0].outcome,
        EffectOutcomePayload::Failed { .. }
    ));
    assert_eq!(
        failing_journal
            .events()
            .iter()
            .filter(|event| event.event_type() == SecondOutput::event_type_name())
            .count(),
        0
    );

    let recorded_flow_id = records[0].cursor.recorded_flow_id.clone();
    let history = Arc::new(
        EffectHistory::from_records(recorded_flow_id, records).expect("recorded rejection indexes"),
    );
    let resume_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut resume_context = invocation_context_with_mode(
        resume_journal.clone(),
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone()),
        Some(history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    resume_context.emit_enabled = true;
    stage_mut(&mut resume_context).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<CountingOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);
    let resume_effect_calls = Arc::new(AtomicUsize::new(0));
    let resume_consults = Arc::new(AtomicUsize::new(0));
    let mut resume = EffectfulStatefulHandlerAdapter::new(
        PolicyTranslationStateful {
            effect_calls: resume_effect_calls.clone(),
        },
        Arc::new(CountingAbortBoundary {
            consults: resume_consults.clone(),
        }),
    );
    let mut resume_state = Vec::new();
    resume
        .accumulate(
            &mut resume_state,
            input,
            Some(resume_context),
            obzenflow_core::MiddlewareExecutionScope::ResumeHandler,
        )
        .await
        .expect("resume reuses the rejection and commits the domain fact");
    assert_eq!(resume_consults.load(Ordering::SeqCst), 0);
    assert_eq!(resume_effect_calls.load(Ordering::SeqCst), 0);
    assert!(resume_state.is_empty());
    assert_eq!(
        resume_journal
            .events()
            .iter()
            .filter(|event| event.event_type() == SecondOutput::event_type_name())
            .count(),
        1
    );
}

#[tokio::test]
async fn effectful_stateful_apply_error_takes_precedence() {
    use crate::stages::common::handlers::{
        EffectfulStatefulHandlerAdapter, UnifiedStatefulHandler,
    };

    let stage_id = StageId::new();
    let writer_id = WriterId::from(stage_id);
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let input = ChainEventFactory::data_event(
        writer_id,
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );
    let parent =
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone());
    let mut effect_context = invocation_context(journal.clone(), parent, None);
    effect_context.emit_enabled = true;
    stage_mut(&mut effect_context).output_contract = output_contract_for::<FirstOutput>();

    let mut adapter = EffectfulStatefulHandlerAdapter::new(
        SingleFactErrorStateful {
            emit: true,
            fail_apply: true,
        },
        test_allow_all_effect_boundary(),
    );
    let mut state = vec![7];

    let error = adapter
        .accumulate(
            &mut state,
            input,
            Some(effect_context),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await
        .expect_err("the apply error must supersede the pending decide error");

    let events = journal.events();
    assert_eq!(events.len(), 1, "the fact remains durable");
    let committed_fact = &events[0].authored();
    assert!(matches!(
        error,
        HandlerError::ContractViolation(ref message)
            if message.contains("effectful_stateful_apply")
                && message.contains(&committed_fact.id.to_string())
                && message.contains(&FirstOutput::event_type_name())
                && message.contains("Validation error: apply failed")
    ));
}

#[tokio::test]
async fn effectful_stateful_second_apply_error_names_the_second_committed_fact() {
    use crate::stages::common::handlers::{
        EffectfulStatefulHandlerAdapter, UnifiedStatefulHandler,
    };

    let stage_id = StageId::new();
    let writer_id = WriterId::from(stage_id);
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let input = ChainEventFactory::data_event(
        writer_id,
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );
    let parent =
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone());
    let mut effect_context = invocation_context(journal.clone(), parent, None);
    effect_context.emit_enabled = true;
    stage_mut(&mut effect_context).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<FirstOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);

    let mut adapter = EffectfulStatefulHandlerAdapter::new(
        SecondFactApplyErrorStateful,
        test_allow_all_effect_boundary(),
    );
    let mut state = vec!["installed".to_string()];

    let error = adapter
        .accumulate(
            &mut state,
            input,
            Some(effect_context),
            obzenflow_core::MiddlewareExecutionScope::LiveHandler,
        )
        .await
        .expect_err("the second apply error must be a contract violation");

    let events = journal.events();
    assert_eq!(events.len(), 2, "both facts remain durable");
    assert_eq!(
        events[0].event_type(),
        FirstOutput::event_type_name(),
        "facts remain in commit order"
    );
    assert_eq!(
        events[1].event_type(),
        SecondOutput::event_type_name(),
        "facts remain in commit order"
    );
    assert!(matches!(
        error,
        HandlerError::ContractViolation(ref message)
            if message.contains("effectful_stateful_apply")
                && message.contains(&events[1].envelope.provenance.event.id.to_string())
                && message.contains(&SecondOutput::event_type_name())
                && message.contains("Validation error: second apply failed")
    ));
}

#[tokio::test]
async fn direct_emit_tracks_honest_over_window_physical_debt() {
    let (registry, stage_id, downstream) = effect_backpressure_fixture(1);
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    stage_mut(&mut ctx).stage_id = stage_id;
    stage_mut(&mut ctx).writer_id = WriterId::from(stage_id);
    ctx.backpressure_writer = registry.writer(stage_id);
    ctx.emit_enabled = true;
    let mut effects = EffectsCore::new(ctx);

    for value in 0..3 {
        effects
            .emit(FirstOutput { value })
            .await
            .expect("direct emit does not wait after input admission");
    }

    assert_eq!(journal.events().len(), 3);
    let snapshot = registry.metrics_snapshot();
    assert_eq!(snapshot.stage_writer_seq.get(&stage_id), Some(&3));
    assert_eq!(
        snapshot.edge_in_flight.get(&(stage_id, downstream)),
        Some(&3)
    );
    assert_eq!(
        snapshot.edge_credits.get(&(stage_id, downstream)),
        Some(&0),
        "credits saturate at zero while direct debt remains visible"
    );

    registry.reader(stage_id, downstream).ack_consumed(3);
    assert_eq!(registry.edge_in_flight(stage_id, downstream), Some(0));
}

#[tokio::test]
async fn failed_direct_append_releases_tracked_position_without_writer_advance() {
    let (registry, stage_id, downstream) = effect_backpressure_fixture(2);
    let journal: Arc<dyn Journal<ChainEvent>> = Arc::new(InspectingFailJournal {
        id: JournalId::new(),
        owner: JournalOwner::stage(stage_id),
        registry: registry.clone(),
        upstream: stage_id,
        downstream,
    });
    let mut ctx = invocation_context(journal, parent_envelope(WriterId::from(stage_id)), None);
    stage_mut(&mut ctx).stage_id = stage_id;
    stage_mut(&mut ctx).writer_id = WriterId::from(stage_id);
    ctx.backpressure_writer = registry.writer(stage_id);
    ctx.emit_enabled = true;
    let mut effects = EffectsCore::new(ctx);

    let error = effects
        .emit(FirstOutput { value: 7 })
        .await
        .expect_err("injected append failure");
    assert!(matches!(error, EffectError::Journal(_)));

    let snapshot = registry.metrics_snapshot();
    assert_eq!(snapshot.stage_writer_seq.get(&stage_id), Some(&0));
    assert_eq!(
        snapshot.edge_in_flight.get(&(stage_id, downstream)),
        Some(&0)
    );
    assert_eq!(snapshot.edge_credits.get(&(stage_id, downstream)), Some(&2));
}

#[tokio::test]
async fn emit_rejects_routed_fanout_beyond_contract_member_bound() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    ctx.emit_enabled = true;
    stage_mut(&mut ctx).output_contract = output_contract_for::<FirstOutput>();
    let mut effects = EffectsCore::new(ctx);

    effects
        .emit(FirstOutput { value: 1 })
        .await
        .expect("first routed fact should be accepted");
    let err = effects
        .emit(FirstOutput { value: 2 })
        .await
        .expect_err("second routed fact should exceed strict v1 fanout bound");

    assert!(
        matches!(err, EffectError::Execution(message) if message.contains("bounded fanout limit"))
    );
    assert_eq!(journal.events().len(), 1);
}

fn effect_records(journal: &MemoryJournal<ChainEvent>) -> Vec<EffectRecord> {
    journal
        .events()
        .into_iter()
        .filter_map(|envelope| {
            effect_record_from_event(&envelope.authored()).expect("effect record decode")
        })
        .collect()
}

#[test]
fn effect_history_uses_record_root_over_archive_fallback() {
    let root_cursor = EffectCursor::new("root_flow", "effect_stage", 1, 0);
    let record = EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: root_cursor,
        descriptor_hash: "hash".into(),
        descriptor: EffectDescriptor::new(
            CountingEffect::EFFECT_TYPE,
            "same",
            CountingEffect::SCHEMA_VERSION,
            "test-v1",
            "input",
        ),
        outcome: EffectOutcomePayload::Succeeded {
            output: json!({ "value": 10 }),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };

    let history = EffectHistory::from_records("replay_flow".to_string(), vec![record])
        .expect("history should use record root");

    assert_eq!(history.recorded_flow_id().as_str(), "root_flow");
}

#[test]
fn effect_history_rejects_mixed_record_roots() {
    let descriptor = EffectDescriptor::new(
        CountingEffect::EFFECT_TYPE,
        "same",
        CountingEffect::SCHEMA_VERSION,
        "test-v1",
        "input",
    );
    let first = EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: EffectCursor::new("root_a", "effect_stage", 1, 0),
        descriptor_hash: "hash".into(),
        descriptor: descriptor.clone(),
        outcome: EffectOutcomePayload::Succeeded {
            output: json!({ "value": 10 }),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };
    let second = EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: EffectCursor::new("root_b", "effect_stage", 2, 0),
        descriptor_hash: "hash".into(),
        descriptor,
        outcome: EffectOutcomePayload::Succeeded {
            output: json!({ "value": 11 }),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };

    let err = EffectHistory::from_records("replay_flow".to_string(), vec![first, second])
        .expect_err("mixed roots must fail closed");

    assert!(matches!(err, EffectError::EffectProvenanceMismatch(_)));
}

#[tokio::test]
async fn live_perform_records_effect_data_fact() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));

    let output = effects
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "same",
            calls: calls.clone(),
        })
        .await
        .expect("effect should succeed");

    assert_eq!(output.value, 42);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let events = journal.events();
    assert!(matches!(events[0].payload, ChainPayload::Fact(_)));
    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].cursor.input_seq, 1);
    assert_eq!(records[0].cursor.effect_ordinal, 0);
    let provenance = events[0]
        .envelope
        .provenance
        .event
        .effect_provenance
        .as_ref()
        .expect("effect data fact should carry provenance");
    assert_eq!(
        provenance.group_id.as_ref(),
        Some(&effect_outcome_group_id(&records[0].cursor))
    );
}

#[tokio::test]
async fn recorded_reply_is_replay_authority_but_not_a_public_output_fact() {
    assert_effect_outcome_fits::<RecordedReplyEffect, CountingOutput, _>();

    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut live_ctx = invocation_context(live_journal.clone(), parent.clone(), None);
    live_ctx.emit_enabled = true;
    stage_mut(&mut live_ctx).output_contract =
        output_contract_for_many(vec![output_descriptor_for::<CountingOutput>()]);
    let live_flow_id = live_ctx.stage.flow_id.to_string();
    let mut live = EffectsCore::new(live_ctx);

    let declaration = EffectDeclaration::named(&fixtures().recorded_reply);
    assert_eq!(declaration.outcome_kind(), EffectOutcomeKind::RecordedReply);
    assert!(declaration.public_outcome_fact_types().is_empty());

    let reply = live
        .perform(RecordedReplyEffect {
            binding: bound(),
            value: 41,
            calls: calls.clone(),
        })
        .await
        .expect("recorded-reply effect succeeds");
    live.emit(CountingOutput { value: reply.value })
        .await
        .expect("domain translation commits");

    assert_eq!(
        reply,
        RecordedReplyValue {
            value: 42,
            provider_trace: "integration-material".to_string(),
        }
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(live.committed_fact_evidence().0, 1);

    let live_events = live_journal.events();
    assert_eq!(live_events.len(), 2);
    assert!(is_framework_effect_event_type(&live_events[0].event_type()));
    let reply_provenance = live_events[0]
        .envelope
        .provenance
        .event
        .effect_provenance
        .as_ref()
        .expect("recorded reply carries provenance");
    assert!(reply_provenance.fact_owner.is_framework());
    assert_eq!(
        live_events[1].envelope.provenance.event.id,
        deterministic_payload_event_id(
            &live_flow_id,
            "effect_stage",
            StageInputPosition(1),
            0,
            &CountingOutput::descriptor()
        ),
        "the recorded reply must not consume a user output ordinal"
    );

    let live_records = effect_records(&live_journal);
    assert_eq!(live_records.len(), 1);
    assert!(matches!(
        live_records[0].outcome,
        EffectOutcomePayload::Succeeded { .. }
    ));
    let history = Arc::new(
        EffectHistory::from_records(live_flow_id, live_records)
            .expect("recorded-reply history loads"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut replay_ctx = invocation_context(replay_journal.clone(), parent, Some(history));
    replay_ctx.emit_enabled = true;
    stage_mut(&mut replay_ctx).output_contract =
        output_contract_for_many(vec![output_descriptor_for::<CountingOutput>()]);
    let mut replay = EffectsCore::new(replay_ctx);

    let replayed_reply = replay
        .perform(RecordedReplyEffect {
            binding: bound(),
            value: 41,
            calls: calls.clone(),
        })
        .await
        .expect("recorded reply reconstructs");
    replay
        .emit(CountingOutput {
            value: replayed_reply.value,
        })
        .await
        .expect("replayed domain translation commits");

    assert_eq!(replayed_reply, reply);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "strict replay must not execute the integration effect"
    );
    let replay_events = replay_journal.events();
    assert_eq!(replay_events.len(), 2);
    assert_eq!(
        replay_events[0].envelope.provenance.event.id,
        live_events[0].envelope.provenance.event.id
    );
    assert_eq!(
        replay_events[1].envelope.provenance.event.id,
        live_events[1].envelope.provenance.event.id
    );
    assert_eq!(replay.committed_fact_evidence().0, 1);
}

async fn adapter_history_fixture(
    effect_count: usize,
) -> (JournalRecord<ChainPayload>, Arc<EffectHistory>) {
    let stage_id = StageId::new();
    let input = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );
    let parent = crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input);
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let live_ctx = invocation_context(journal.clone(), parent.clone(), None);
    let recorded_flow_id = live_ctx.stage.flow_id.to_string();
    let mut live = EffectsCore::new(live_ctx);
    live.perform(CountingEffect {
        binding: bound(),
        value: 9,
        label: "first",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("first archived effect");
    live.perform(CountingEffect {
        binding: bound(),
        value: 10,
        label: "second",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("second archived effect");
    let mut records = effect_records(&journal);
    records.truncate(effect_count);
    (
        parent,
        Arc::new(
            EffectHistory::from_records(recorded_flow_id, records)
                .expect("adapter history indexes"),
        ),
    )
}

#[tokio::test]
async fn exact_pass_through_requires_kind_name_and_payload_version() {
    use crate::stages::common::handlers::{
        EffectfulTransformHandlerAdapter, UnifiedTransformHandler,
    };

    let calls = Arc::new(AtomicUsize::new(0));
    let adapter = EffectfulTransformHandlerAdapter::new(
        ConsumeOneEffectThenSettle {
            calls: calls.clone(),
            settlement: AdapterSettlement::Success,
        },
        test_allow_all_effect_boundary(),
    )
    .with_exact_pass_through::<CountingOutput>();
    let event = ChainEventFactory::data_event(
        WriterId::from(StageId::new()),
        CountingOutput::event_type_name(),
        CountingOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );
    let forwarded = UnifiedTransformHandler::process(
        &adapter,
        event.clone(),
        None,
        obzenflow_core::MiddlewareExecutionScope::StrictReplayHandler,
    )
    .await
    .expect("the exact pass-through needs no effect context");
    assert_eq!(forwarded.len(), 1);
    assert_eq!(forwarded[0].id, event.id);
    assert_eq!(forwarded[0].descriptor(), event.descriptor());

    for changed_field in 0..3 {
        let mut changed = event.clone();
        match changed_field {
            0 => changed.payload_schema_version = std::num::NonZeroU32::new(2).unwrap(),
            1 => changed.event_kind = EventKind::Execution,
            2 => changed.event_type = "different.name".to_owned(),
            _ => unreachable!(),
        }
        assert!(
            UnifiedTransformHandler::process(
                &adapter,
                changed,
                None,
                obzenflow_core::MiddlewareExecutionScope::StrictReplayHandler,
            )
            .await
            .is_err(),
            "descriptor drift must not bypass typed dispatch"
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

async fn run_consume_one_adapter(
    parent: JournalRecord<ChainPayload>,
    history: Arc<EffectHistory>,
    settlement: AdapterSettlement,
    calls: Arc<AtomicUsize>,
) -> Result<Vec<ChainEvent>, HandlerError> {
    use crate::stages::common::handlers::{
        EffectfulTransformHandlerAdapter, UnifiedTransformHandler,
    };

    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut context = invocation_context(journal, parent.clone(), Some(history));
    stage_mut(&mut context).output_contract = output_contract_for::<CountingOutput>();
    let adapter = EffectfulTransformHandlerAdapter::new(
        ConsumeOneEffectThenSettle { calls, settlement },
        Arc::new(AbortingBoundary),
    );
    UnifiedTransformHandler::process(
        &adapter,
        parent.authored(),
        Some(context),
        obzenflow_core::MiddlewareExecutionScope::StrictReplayHandler,
    )
    .await
}

async fn run_caught_binding_fault_adapter(
    settlement: AdapterSettlement,
) -> (
    Result<Vec<ChainEvent>, HandlerError>,
    Arc<AtomicUsize>,
    Arc<MemoryJournal<ChainEvent>>,
) {
    use crate::stages::common::handlers::{
        EffectfulTransformHandlerAdapter, UnifiedTransformHandler,
    };

    let stage_id = StageId::new();
    let input = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );
    let parent = crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input);
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let declared_binding = zero_slot_named_binding(7);
    let invocation_binding = zero_slot_named_binding(7);
    let registry = registry_with_binding(&declared_binding);
    let mut context = zero_slot_named_invocation_context_with_mode(
        journal.clone(),
        parent.clone(),
        None,
        EffectRuntimeMode::Live,
        registry,
        &declared_binding,
    );
    stage_mut(&mut context).output_contract = output_contract_for::<CountingOutput>();
    let calls = Arc::new(AtomicUsize::new(0));
    let adapter = EffectfulTransformHandlerAdapter::new(
        CatchBindingFaultThenSettle {
            invocation_binding,
            calls: calls.clone(),
            settlement,
        },
        Arc::new(AbortingBoundary),
    );
    let result = UnifiedTransformHandler::process(
        &adapter,
        parent.authored(),
        Some(context),
        obzenflow_core::MiddlewareExecutionScope::LiveHandler,
    )
    .await;
    (result, calls, journal)
}

#[tokio::test]
async fn transform_adapter_binding_latch_supersedes_every_handler_settlement() {
    for settlement in [
        AdapterSettlement::Success,
        AdapterSettlement::Nonfatal,
        AdapterSettlement::Fatal,
    ] {
        let (result, calls, journal) = run_caught_binding_fault_adapter(settlement).await;
        let error = result.expect_err("a caught binding fault must remain invocation-terminal");
        assert!(matches!(
            error,
            HandlerError::Fatal(ref fatal)
                if fatal.code == obzenflow_core::event::StageFatalCode::Configuration
                    && fatal.reason
                        == obzenflow_core::event::StageFatalReason::EffectPortBindingMismatch
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(journal.events().is_empty());
    }
}

async fn run_stateful_binding_fault_adapter(
    settlement: AdapterSettlement,
    reject_fold: bool,
) -> (
    Result<(), HandlerError>,
    u64,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<MemoryJournal<ChainEvent>>,
) {
    use crate::stages::common::handlers::{
        EffectfulStatefulHandlerAdapter, UnifiedStatefulHandler,
    };

    let stage_id = StageId::new();
    let input = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        FirstOutput::event_type_name(),
        FirstOutput::payload_schema_version(),
        json!({ "value": 9 }),
    );
    let parent =
        crate::testing::causal_fixture::committed_input(JournalWriterId::new(), input.clone());
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let declared_binding = zero_slot_named_binding(7);
    let invocation_binding = zero_slot_named_binding(7);
    let registry = registry_with_binding(&declared_binding);
    let mut context = zero_slot_named_invocation_context_with_mode(
        journal.clone(),
        parent,
        None,
        EffectRuntimeMode::Live,
        registry,
        &declared_binding,
    );
    stage_mut(&mut context).output_contract = output_contract_for::<CountingOutput>();
    let valid_calls = Arc::new(AtomicUsize::new(0));
    let mismatched_calls = Arc::new(AtomicUsize::new(0));
    let apply_calls = Arc::new(AtomicUsize::new(0));
    let mut adapter = EffectfulStatefulHandlerAdapter::new(
        FoldThenCatchBindingFault {
            invocation_binding,
            valid_calls: valid_calls.clone(),
            mismatched_calls: mismatched_calls.clone(),
            apply_calls: apply_calls.clone(),
            reject_fold,
            settlement,
        },
        test_allow_all_effect_boundary(),
    );
    let mut state = 0;
    let result = UnifiedStatefulHandler::accumulate(
        &mut adapter,
        &mut state,
        input,
        Some(context),
        obzenflow_core::MiddlewareExecutionScope::LiveHandler,
    )
    .await;
    (
        result,
        state,
        valid_calls,
        mismatched_calls,
        apply_calls,
        journal,
    )
}

#[tokio::test]
async fn stateful_adapter_folds_once_then_applies_binding_fatal_precedence() {
    for settlement in [
        AdapterSettlement::Success,
        AdapterSettlement::Nonfatal,
        AdapterSettlement::Fatal,
    ] {
        let (result, state, valid_calls, mismatched_calls, apply_calls, journal) =
            run_stateful_binding_fault_adapter(settlement, false).await;
        let error = result.expect_err("the binding latch wins after the committed fact folds");
        assert!(matches!(
            error,
            HandlerError::Fatal(ref fatal)
                if fatal.code == obzenflow_core::event::StageFatalCode::Configuration
                    && fatal.reason
                        == obzenflow_core::event::StageFatalReason::EffectPortBindingMismatch
        ));
        assert_eq!(state, 10, "the committed CountingOutput folds exactly once");
        assert_eq!(valid_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mismatched_calls.load(Ordering::SeqCst), 0);
        assert_eq!(apply_calls.load(Ordering::SeqCst), 1);
        assert_eq!(effect_records(&journal).len(), 1);
    }
}

#[tokio::test]
async fn stateful_fold_rejection_precedes_binding_latch() {
    let (result, _, valid_calls, mismatched_calls, apply_calls, journal) =
        run_stateful_binding_fault_adapter(AdapterSettlement::Fatal, true).await;
    let error = result.expect_err("rejection of an already committed fact is priority one");
    assert!(matches!(
        error,
        HandlerError::ContractViolation(ref detail)
            if detail.contains("injected fold rejection")
    ));
    assert_eq!(valid_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mismatched_calls.load(Ordering::SeqCst), 0);
    assert_eq!(apply_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        effect_records(&journal).len(),
        1,
        "the already committed fact is not rolled back"
    );
}

#[tokio::test]
async fn effectful_transform_nonfatal_error_checks_the_next_unused_cursor() {
    let (parent, one_cursor) = adapter_history_fixture(1).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let miss = run_consume_one_adapter(
        parent.clone(),
        one_cursor,
        AdapterSettlement::Nonfatal,
        calls.clone(),
    )
    .await
    .expect_err("the fixture settles with a nonfatal error");
    assert!(matches!(
        miss,
        HandlerError::Domain(ref message)
            if message == "failed between effect cursors"
    ));

    let (parent, two_cursors) = adapter_history_fixture(2).await;
    let hit = run_consume_one_adapter(
        parent.clone(),
        two_cursors.clone(),
        AdapterSettlement::Nonfatal,
        calls.clone(),
    )
    .await
    .expect_err("unused history must replace the nonfatal error");
    assert!(matches!(
        hit,
        HandlerError::Fatal(ref fatal)
            if fatal.code == obzenflow_core::event::StageFatalCode::Replay
                && fatal.reason == obzenflow_core::event::StageFatalReason::UnusedEffectHistory
                && fatal.detail.contains("skipped the recorded effect")
    ));

    let fatal =
        run_consume_one_adapter(parent, two_cursors, AdapterSettlement::Fatal, calls.clone())
            .await
            .expect_err("the fixture settles with its original fatal error");
    assert!(matches!(
        fatal,
        HandlerError::Fatal(ref fatal)
            if fatal.code == obzenflow_core::event::StageFatalCode::Protocol
                && fatal.reason
                    == obzenflow_core::event::StageFatalReason::ProtocolInputIntegrity
                && fatal.detail == "original fatal wins"
    ));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "history selection and error settlement resolve no live authority"
    );
}

#[tokio::test]
async fn effectful_transform_success_checks_the_next_unused_cursor() {
    let (parent, one_cursor) = adapter_history_fixture(1).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let settled = run_consume_one_adapter(
        parent.clone(),
        one_cursor,
        AdapterSettlement::Success,
        calls.clone(),
    )
    .await
    .expect("settlement at the end of archived history succeeds");
    assert!(settled.is_empty());

    let (parent, two_cursors) = adapter_history_fixture(2).await;
    let divergence = run_consume_one_adapter(
        parent,
        two_cursors,
        AdapterSettlement::Success,
        calls.clone(),
    )
    .await
    .expect_err("successful settlement cannot abandon archived history");
    assert!(matches!(
        divergence,
        HandlerError::Fatal(ref fatal)
            if fatal.code == obzenflow_core::event::StageFatalCode::Replay
                && fatal.reason == obzenflow_core::event::StageFatalReason::UnusedEffectHistory
                && fatal.detail.contains("skipped the recorded effect")
    ));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "successful settlement resolves archived effects without live calls"
    );
}

#[tokio::test]
async fn effect_and_capture_rows_reconstruct_identical_debt_without_waiting() {
    let (live_registry, live_stage, live_downstream) = effect_backpressure_fixture(1);
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(live_stage)));
    let parent = parent_envelope(WriterId::from(live_stage));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut live_ctx = invocation_context(live_journal.clone(), parent.clone(), None);
    stage_mut(&mut live_ctx).stage_id = live_stage;
    stage_mut(&mut live_ctx).writer_id = WriterId::from(live_stage);
    live_ctx.backpressure_writer = live_registry.writer(live_stage);
    let live_flow_id = live_ctx.stage.flow_id.to_string();
    let mut live = EffectsCore::new(live_ctx);

    live.perform(CountingEffect {
        binding: bound(),
        value: 41,
        label: "same",
        calls: calls.clone(),
    })
    .await
    .expect("live effect");
    let captured: u64 = live.capture("side_value", 7).await.expect("live capture");
    assert_eq!(captured, 7);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        live_registry.edge_in_flight(live_stage, live_downstream),
        Some(2),
        "effect outcome and capture are both physical Data rows"
    );
    assert_eq!(
        live_registry
            .metrics_snapshot()
            .edge_credits
            .get(&(live_stage, live_downstream)),
        Some(&0)
    );

    let history = Arc::new(
        EffectHistory::from_records(live_flow_id, effect_records(&live_journal))
            .expect("effect history"),
    );

    for mode in [EffectRuntimeMode::ReplayStrict, EffectRuntimeMode::Resume] {
        let (registry, stage_id, downstream) = effect_backpressure_fixture(1);
        let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
        let mut ctx = invocation_context_with_mode(
            journal.clone(),
            parent.clone(),
            Some(history.clone()),
            mode,
            EffectPortRegistry::new(),
        );
        stage_mut(&mut ctx).stage_id = stage_id;
        stage_mut(&mut ctx).writer_id = WriterId::from(stage_id);
        ctx.backpressure_writer = registry.writer(stage_id);
        let mut reconstructed = EffectsCore::new(ctx);

        reconstructed
            .perform(CountingEffect {
                binding: bound(),
                value: 41,
                label: "same",
                calls: calls.clone(),
            })
            .await
            .expect("recorded effect reconstructs");
        let captured: u64 = reconstructed
            .capture("side_value", 7)
            .await
            .expect("recorded capture reconstructs");
        assert_eq!(captured, 7);
        assert_eq!(journal.events().len(), 2);
        assert_eq!(registry.edge_in_flight(stage_id, downstream), Some(2));
        assert_eq!(
            registry.metrics_snapshot().stage_writer_seq.get(&stage_id),
            Some(&2)
        );
    }

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "replay and resume do not re-execute the effect"
    );
}

#[tokio::test]
async fn perform_records_and_replays_multi_fact_effect_outcome_group() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let parent = parent_envelope(WriterId::from(stage_id));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut live_ctx = invocation_context(live_journal.clone(), parent.clone(), None);
    stage_mut(&mut live_ctx).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<FirstOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);
    let live_flow_id = live_ctx.stage.flow_id.to_string();
    let mut live_effects = EffectsCore::new(live_ctx);

    let live_output = live_effects
        .perform(MultiFactEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect("live multi-fact effect succeeds");

    assert_eq!(
        live_output,
        obzenflow_core::outcome((
            FirstOutput { value: 10 },
            SecondOutput {
                value: "twenty".to_string()
            },
        ))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let events = live_journal.events();
    assert_eq!(events.len(), 2);
    assert!(events[0].is_fact());
    assert_eq!(events[0].event_type(), "test.first_output");
    assert!(events[1].is_fact());
    assert_eq!(events[1].event_type(), "test.second_output");
    assert_eq!(
        events[0]
            .envelope
            .provenance
            .event
            .effect_provenance
            .as_ref()
            .and_then(|provenance| provenance.outcome_fact_ordinal),
        Some(OutcomeFactOrdinal::new(0))
    );
    assert_eq!(
        events[1]
            .envelope
            .provenance
            .event
            .effect_provenance
            .as_ref()
            .and_then(|provenance| provenance.outcome_fact_ordinal),
        Some(OutcomeFactOrdinal::new(1))
    );
    assert_eq!(
        events[0]
            .envelope
            .provenance
            .event
            .effect_provenance
            .as_ref()
            .and_then(|provenance| provenance.group_id.as_ref()),
        events[1]
            .envelope
            .provenance
            .event
            .effect_provenance
            .as_ref()
            .and_then(|provenance| provenance.group_id.as_ref())
    );
    assert_eq!(
        events[0].envelope.provenance.event.id,
        deterministic_payload_event_id(
            &live_flow_id,
            "effect_stage",
            StageInputPosition(1),
            0,
            &FirstOutput::descriptor()
        )
    );
    assert_eq!(
        events[1].envelope.provenance.event.id,
        deterministic_payload_event_id(
            &live_flow_id,
            "effect_stage",
            StageInputPosition(1),
            1,
            &SecondOutput::descriptor()
        )
    );

    let records = effect_records(&live_journal);
    let history = Arc::new(
        EffectHistory::from_records(live_flow_id.clone(), records).expect("grouped history loads"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut replay_ctx = invocation_context(replay_journal.clone(), parent, Some(history));
    stage_mut(&mut replay_ctx).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<FirstOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);
    let mut replay_effects = EffectsCore::new(replay_ctx);

    let replay_output = replay_effects
        .perform(MultiFactEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect("replay reconstructs multi-fact effect output");

    assert_eq!(replay_output, live_output);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let replay_events = replay_journal.events();
    assert_eq!(replay_events.len(), 2);
    assert_eq!(
        replay_events[0].envelope.provenance.event.id,
        events[0].envelope.provenance.event.id
    );
    assert_eq!(
        replay_events[1].envelope.provenance.event.id,
        events[1].envelope.provenance.event.id
    );
    assert_eq!(
        replay_events[0].envelope.provenance.event.effect_provenance,
        events[0].envelope.provenance.event.effect_provenance
    );
    assert_eq!(
        replay_events[1].envelope.provenance.event.effect_provenance,
        events[1].envelope.provenance.event.effect_provenance
    );
}

#[tokio::test]
async fn replay_success_effect_fact_advances_output_ordinals_before_emit() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let parent = parent_envelope(WriterId::from(stage_id));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut live_ctx = invocation_context(live_journal.clone(), parent.clone(), None);
    live_ctx.emit_enabled = true;
    stage_mut(&mut live_ctx).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<CountingOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);
    let live_flow_id = live_ctx.stage.flow_id.to_string();
    let mut live_effects = EffectsCore::new(live_ctx);

    let live_output = live_effects
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "count",
            calls: calls.clone(),
        })
        .await
        .expect("live effect succeeds");
    live_effects
        .emit(SecondOutput {
            value: "after-effect".to_string(),
        })
        .await
        .expect("live emit succeeds");

    assert_eq!(live_output, CountingOutput { value: 42 });
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let live_events = live_journal.events();
    assert_eq!(live_events.len(), 2);
    assert_eq!(
        live_events[0].envelope.provenance.event.id,
        deterministic_payload_event_id(
            &live_flow_id,
            "effect_stage",
            StageInputPosition(1),
            0,
            &CountingOutput::descriptor()
        )
    );
    assert_eq!(
        live_events[1].envelope.provenance.event.id,
        deterministic_payload_event_id(
            &live_flow_id,
            "effect_stage",
            StageInputPosition(1),
            1,
            &SecondOutput::descriptor()
        )
    );

    let records = effect_records(&live_journal);
    let history = Arc::new(
        EffectHistory::from_records(live_flow_id.clone(), records).expect("grouped history loads"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut replay_ctx = invocation_context(replay_journal.clone(), parent, Some(history));
    replay_ctx.emit_enabled = true;
    stage_mut(&mut replay_ctx).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<CountingOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);
    let mut replay_effects = EffectsCore::new(replay_ctx);

    let replay_output = replay_effects
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "count",
            calls: calls.clone(),
        })
        .await
        .expect("replay reconstructs effect output");
    replay_effects
        .emit(SecondOutput {
            value: "after-effect".to_string(),
        })
        .await
        .expect("replay emit succeeds");

    assert_eq!(replay_output, live_output);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let replay_events = replay_journal.events();
    assert_eq!(replay_events.len(), 2);
    assert_eq!(
        replay_events[0].envelope.provenance.event.id,
        live_events[0].envelope.provenance.event.id
    );
    assert_eq!(
        replay_events[1].envelope.provenance.event.id,
        live_events[1].envelope.provenance.event.id
    );
    assert_ne!(
        replay_events[1].envelope.provenance.event.id,
        live_events[0].envelope.provenance.event.id
    );

    let replay_records = effect_records(&replay_journal);
    let replay_of_replay_history = Arc::new(
        EffectHistory::from_records("replay_archive_flow".to_string(), replay_records)
            .expect("replay history should infer the original root"),
    );
    assert_eq!(
        replay_of_replay_history.recorded_flow_id().as_str(),
        live_flow_id.as_str()
    );
    let replay_of_replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let replay_of_replay_calls = Arc::new(AtomicUsize::new(0));
    let mut replay_of_replay_ctx = invocation_context(
        replay_of_replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(replay_of_replay_history),
    );
    replay_of_replay_ctx.emit_enabled = true;
    stage_mut(&mut replay_of_replay_ctx).output_contract = output_contract_for_many(vec![
        output_descriptor_for::<CountingOutput>(),
        output_descriptor_for::<SecondOutput>(),
    ]);
    let mut replay_of_replay_effects = EffectsCore::new(replay_of_replay_ctx);

    let replay_of_replay_output = replay_of_replay_effects
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "count",
            calls: replay_of_replay_calls.clone(),
        })
        .await
        .expect("replay-of-replay reconstructs effect output");
    replay_of_replay_effects
        .emit(SecondOutput {
            value: "after-effect".to_string(),
        })
        .await
        .expect("replay-of-replay emit succeeds");

    assert_eq!(replay_of_replay_output, live_output);
    assert_eq!(replay_of_replay_calls.load(Ordering::SeqCst), 0);
    let replay_of_replay_events = replay_of_replay_journal.events();
    assert_eq!(
        replay_of_replay_events[0].envelope.provenance.event.id,
        live_events[0].envelope.provenance.event.id
    );
    assert_eq!(
        replay_of_replay_events[1].envelope.provenance.event.id,
        live_events[1].envelope.provenance.event.id
    );
}

#[test]
fn effect_history_rejects_partial_multi_fact_outcome_group() {
    let cursor = EffectCursor::new("flow", "effect_stage", 1, 0);
    let descriptor = EffectDescriptor::new(
        MultiFactEffect::EFFECT_TYPE,
        "multi",
        MultiFactEffect::SCHEMA_VERSION,
        "test-v1",
        "input",
    );
    let records = vec![
        EffectRecord {
            observation:
                obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(
                ),
            cursor: cursor.clone(),
            descriptor_hash: "hash".into(),
            descriptor: descriptor.clone(),
            outcome: EffectOutcomePayload::SucceededFact {
                payload_schema_version: std::num::NonZeroU32::MIN,
                event_kind: EventKind::Fact,

                event_type: FirstOutput::event_type_name().into(),
                output: json!({ "value": 10 }),
                outcome_fact_ordinal: OutcomeFactOrdinal::new(0),
                outcome_fact_count: OutcomeFactCount::new(3),
            },
            origin: None,
            call: CallKind::Command,
            request: None,
        },
        EffectRecord {
            observation:
                obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(
                ),
            cursor,
            descriptor_hash: "hash".into(),
            descriptor,
            outcome: EffectOutcomePayload::SucceededFact {
                payload_schema_version: std::num::NonZeroU32::MIN,
                event_kind: EventKind::Fact,

                event_type: SecondOutput::event_type_name().into(),
                output: json!({ "value": "twenty" }),
                outcome_fact_ordinal: OutcomeFactOrdinal::new(2),
                outcome_fact_count: OutcomeFactCount::new(3),
            },
            origin: None,
            call: CallKind::Command,
            request: None,
        },
    ];

    let err = EffectHistory::from_records("flow".to_string(), records)
        .expect_err("missing ordinal 1 must fail loud");

    assert!(matches!(err, EffectError::EffectProvenanceMismatch(_)));
}

#[test]
fn incomplete_outcome_group_torn_tail_is_dropped_as_absent() {
    // FLOWIP-120q: a group missing its top ordinal (a torn tail dropped fact 2)
    // is detected via the recorded count and treated as absent, so load
    // succeeds and the cursor is not found (replay re-executes / errors absent).
    let cursor = EffectCursor::new("flow", "stage", 0, 0);
    let descriptor = EffectDescriptor::new("fx", "fx", 1, "1", "input");
    let fact = |ordinal: u32| EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: cursor.clone(),
        descriptor_hash: "hash".into(),
        descriptor: descriptor.clone(),
        outcome: EffectOutcomePayload::SucceededFact {
            payload_schema_version: std::num::NonZeroU32::MIN,
            event_kind: EventKind::Fact,

            event_type: "fx.out".into(),
            output: json!({ "ordinal": ordinal }),
            outcome_fact_ordinal: OutcomeFactOrdinal::new(ordinal),
            // The group declared 3 facts, but only 0 and 1 survived the tail.
            outcome_fact_count: OutcomeFactCount::new(3),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };

    let history = EffectHistory::from_records("flow".to_string(), vec![fact(0), fact(1)])
        .expect("an incomplete final group is dropped, not an error");

    assert!(
        history.find_group(&cursor).is_none(),
        "a torn-tail outcome group must be treated as absent"
    );
}

#[test]
fn archive_records_leave_recorded_actions_to_the_journal_scan() {
    let descriptor = EffectDescriptor::new("fx", "fx", 1, "1", "input");
    let records = (0..2_000_u64)
        .map(|input| EffectRecord {
            observation:
                obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
            cursor: EffectCursor::new("flow", "stage", input, 0_u32),
            descriptor_hash: "hash".into(),
            descriptor: descriptor.clone(),
            outcome: EffectOutcomePayload::Succeeded {
                output: json!({ "input": input }),
            },
            origin: None,
            call: CallKind::Command, request: None,
        })
        .collect();

    let history = EffectHistory::from_records_with_policy("flow".to_string(), records, false)
        .expect("complete groups index");

    assert!(history
        .find_group(&EffectCursor::new("flow", "stage", 1_999_u64, 0_u32))
        .is_some());
    assert!(history.actions().actions().is_empty());
}

#[test]
fn a_test_history_records_one_action_per_committed_cursor_in_record_order() {
    let descriptor = EffectDescriptor::new("fx", "fx", 1, "1", "input");
    let fact = |input: u64, ordinal: u32, count: u32| EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: EffectCursor::new("flow", "stage", input, 0_u32),
        descriptor_hash: "hash".into(),
        descriptor: descriptor.clone(),
        outcome: EffectOutcomePayload::SucceededFact {
            payload_schema_version: std::num::NonZeroU32::MIN,
            event_kind: EventKind::Fact,

            event_type: "fx.out".into(),
            output: json!({ "input": input, "ordinal": ordinal }),
            outcome_fact_ordinal: OutcomeFactOrdinal::new(ordinal),
            outcome_fact_count: OutcomeFactCount::new(count),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };
    let mut records = Vec::new();
    let mut expected = Vec::new();
    for input in 0..3_000_u64 {
        let count = if input % 3 == 0 { 2 } else { 1 };
        records.extend((0..count).map(|ordinal| fact(input, ordinal, count)));
        expected.push(EffectCursor::new("flow", "stage", input, 0_u32));
    }
    records.extend([fact(3_000, 0, 3), fact(3_000, 1, 3)]);

    let history = EffectHistory::from_records("flow".to_string(), records)
        .expect("a torn final group is dropped, not an error");

    let recorded: Vec<EffectCursor> = history
        .actions()
        .actions()
        .iter()
        .filter_map(|action| action.cursor().cloned())
        .collect();
    assert_eq!(recorded, expected);
}

#[tokio::test]
async fn a_skipped_history_scan_opens_no_journal() {
    let archive: Arc<dyn obzenflow_core::journal::archive::ReplayArchive> =
        Arc::new(ScopeMatrixArchive);

    let history = EffectHistory::load(
        &archive,
        &StageKey::from("audit_sink"),
        EffectHistoryScan::Skip,
    )
    .await
    .expect("a skipped scan reads nothing that could fail");

    assert_eq!(history.recorded_flow_id().as_str(), "scope-matrix-archive");
    assert!(history
        .find_group(&EffectCursor::new(
            "scope-matrix-archive",
            "audit_sink",
            0_u64,
            0_u32
        ))
        .is_none());
    assert!(history.actions().actions().is_empty());
}

#[test]
fn incomplete_outcome_group_on_completed_archive_fails_loud() {
    // FLOWIP-120q: the same incomplete group that a torn-tail-tolerant load drops
    // (above) must fail loud under the strict policy a `Completed` archive uses,
    // because a clean archive flushed every record and permits no torn tail.
    let cursor = EffectCursor::new("flow", "stage", 0, 0);
    let descriptor = EffectDescriptor::new("fx", "fx", 1, "1", "input");
    let fact = |ordinal: u32| EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: cursor.clone(),
        descriptor_hash: "hash".into(),
        descriptor: descriptor.clone(),
        outcome: EffectOutcomePayload::SucceededFact {
            payload_schema_version: std::num::NonZeroU32::MIN,
            event_kind: EventKind::Fact,

            event_type: "fx.out".into(),
            output: json!({ "ordinal": ordinal }),
            outcome_fact_ordinal: OutcomeFactOrdinal::new(ordinal),
            outcome_fact_count: OutcomeFactCount::new(3),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };

    let err =
        EffectHistory::from_records_with_policy("flow".to_string(), vec![fact(0), fact(1)], false)
            .expect_err("an incomplete group on a completed archive must fail loud");

    assert!(matches!(err, EffectError::EffectProvenanceMismatch(_)));
}

#[test]
fn interleaved_incomplete_groups_all_drop_on_interrupted_archive() {
    // FLOWIP-120q: torn-tail tolerance is position-independent. Interleaved
    // commits can leave more than one group incomplete; an interrupted archive
    // drops them all as absent regardless of journal order (resume re-executes).
    // Locks out any "only the last group may be incomplete" positional assumption.
    let cursor_a = EffectCursor::new("flow", "stage", 0, 0);
    let cursor_b = EffectCursor::new("flow", "stage", 1, 0);
    let descriptor = EffectDescriptor::new("fx", "fx", 1, "1", "input");
    let fact = |cursor: &EffectCursor, ordinal: u32, count: u32| EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: cursor.clone(),
        descriptor_hash: "hash".into(),
        descriptor: descriptor.clone(),
        outcome: EffectOutcomePayload::SucceededFact {
            payload_schema_version: std::num::NonZeroU32::MIN,
            event_kind: EventKind::Fact,

            event_type: "fx.out".into(),
            output: json!({ "ordinal": ordinal }),
            outcome_fact_ordinal: OutcomeFactOrdinal::new(ordinal),
            outcome_fact_count: OutcomeFactCount::new(count),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };

    // Journal order interleaves the groups, each missing its top ordinal(s):
    // A is {0,1} of 3, B is {0} of 2, B's fact sits between A's two facts.
    let records = vec![
        fact(&cursor_a, 0, 3),
        fact(&cursor_b, 0, 2),
        fact(&cursor_a, 1, 3),
    ];

    let history = EffectHistory::from_records("flow".to_string(), records)
        .expect("an interrupted archive tolerates multiple torn-tail groups");

    assert!(
        history.find_group(&cursor_a).is_none(),
        "group A is dropped as absent"
    );
    assert!(
        history.find_group(&cursor_b).is_none(),
        "group B is dropped as absent"
    );
}

#[tokio::test]
async fn perform_rejects_undeclared_effect_before_execution() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    stage_mut(&mut ctx).effect_declarations.clear();
    let mut effects = EffectsCore::new(ctx);

    let err = effects
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "same",
            calls: calls.clone(),
        })
        .await
        .expect_err("undeclared effects must fail before execution");

    match err {
        EffectError::UndeclaredEffect {
            stage_key,
            effect_type,
        } => {
            assert_eq!(stage_key, "effect_stage");
            assert_eq!(effect_type, CountingEffect::EFFECT_TYPE);
        }
        other => panic!("unexpected effect error: {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(effect_records(&journal).is_empty());
}

#[tokio::test]
async fn strict_replay_rejects_undeclared_effect_before_history_lookup() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let live_calls = Arc::new(AtomicUsize::new(0));
    let live_parent = parent_envelope(WriterId::from(stage_id));
    let mut live = EffectsCore::new(invocation_context(live_journal.clone(), live_parent, None));
    live.perform(CountingEffect {
        binding: bound(),
        value: 41,
        label: "same",
        calls: live_calls,
    })
    .await
    .expect("live effect should succeed");

    let live_records = effect_records(&live_journal);
    let history = Arc::new(
        EffectHistory::from_records(
            live_records[0].cursor.recorded_flow_id.clone(),
            live_records,
        )
        .expect("history should index"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let replay_calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = invocation_context(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
    );
    stage_mut(&mut ctx).stage_logic_version = "test-v2".to_string();
    stage_mut(&mut ctx).effect_declarations.clear();
    let mut replay = EffectsCore::new(ctx);

    let err = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "same",
            calls: replay_calls.clone(),
        })
        .await
        .expect_err("undeclared effects must fail before replay history lookup");

    match err {
        EffectError::UndeclaredEffect {
            stage_key,
            effect_type,
        } => {
            assert_eq!(stage_key, "effect_stage");
            assert_eq!(effect_type, CountingEffect::EFFECT_TYPE);
        }
        other => panic!("unexpected effect error: {other:?}"),
    }
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
    assert!(effect_records(&replay_journal).is_empty());
}

#[tokio::test]
async fn capture_is_exempt_from_declared_effect_list() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    stage_mut(&mut ctx).effect_declarations.clear();
    let mut effects = EffectsCore::new(ctx);

    let captured: u64 = effects
        .capture("side_value", 7)
        .await
        .expect("capture should not require an effect declaration");

    assert_eq!(captured, 7);
    let events = journal.events();
    assert!(matches!(
        &events[0].payload,
        ChainPayload::Execution(ExecutionPayload::EffectRecord(_))
    ));
    assert_eq!(events[0].event_type(), CAPTURE_EVENT_TYPE);
    assert!(events[0]
        .envelope
        .provenance
        .event
        .effect_provenance
        .is_some());
    assert_eq!(effect_records(&journal).len(), 1);
}

#[tokio::test]
async fn replay_perform_uses_recorded_output_without_execute() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let live_calls = Arc::new(AtomicUsize::new(0));
    let live_parent = parent_envelope(WriterId::from(stage_id));
    let mut live = EffectsCore::new(invocation_context(journal.clone(), live_parent, None));
    let output = live
        .perform(CountingEffect {
            binding: bound(),
            value: 9,
            label: "same",
            calls: live_calls,
        })
        .await
        .expect("live effect should succeed");
    assert_eq!(output.value, 10);

    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let replay_calls = Arc::new(AtomicUsize::new(0));
    let mut replay = EffectsCore::new(invocation_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new()))),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
    ));

    let replayed = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 9,
            label: "same",
            calls: replay_calls.clone(),
        })
        .await
        .expect("replay should read recorded output");

    assert_eq!(replayed.value, 10);
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn strict_replay_missing_effect_record_fails_without_execute() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let history = Arc::new(
        EffectHistory::from_records("archived_flow".to_string(), Vec::new())
            .expect("empty history should index"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
    ));

    let err = effects
        .perform(CountingEffect {
            binding: bound(),
            value: 9,
            label: "same",
            calls: calls.clone(),
        })
        .await
        .expect_err("strict replay must fail when the cursor is missing");

    assert!(matches!(err, EffectError::MissingRecordedEffect { .. }));
    assert_eq!(
        effects.authoring_halt_fatal().map(|fatal| fatal.reason),
        Some(obzenflow_core::event::StageFatalReason::MissingRecordedEffect),
        "a missing recording fails the stage whatever the handler does (FLOWIP-010t B11)"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(effect_records(&journal).is_empty());
}

#[tokio::test]
async fn failed_effect_records_are_replayed_into_replay_history() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let live_calls = Arc::new(AtomicUsize::new(0));
    let mut live = EffectsCore::new(invocation_context(
        live_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));

    let live_err = live
        .perform(FailingEffect {
            binding: bound(),
            label: "fail",
            calls: live_calls.clone(),
        })
        .await
        .expect_err("live effect should fail");

    assert!(matches!(live_err, EffectError::Execution(_)));
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);
    let live_events = live_journal.events();
    assert_eq!(live_events.len(), 1);
    let live_records = effect_records(&live_journal);
    assert_eq!(live_records.len(), 1);
    let live_record = live_records[0].clone();
    let root_recorded_flow_id = live_record.cursor.recorded_flow_id.clone();
    assert!(matches!(
        live_record.outcome,
        EffectOutcomePayload::Failed { .. }
    ));
    assert_eq!(
        live_events[0].envelope.provenance.event.id,
        deterministic_effect_record_event_id(
            &live_record.cursor,
            &live_events[0].authored().descriptor()
        )
    );

    let replay_history = Arc::new(
        EffectHistory::from_records("replay_archive_flow".to_string(), live_records)
            .expect("history should infer the live root from records"),
    );
    assert_eq!(replay_history.recorded_flow_id(), &root_recorded_flow_id);
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let replay_calls = Arc::new(AtomicUsize::new(0));
    let mut replay = EffectsCore::new(invocation_context(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(replay_history),
    ));

    let replay_err = replay
        .perform(FailingEffect {
            binding: bound(),
            label: "fail",
            calls: replay_calls.clone(),
        })
        .await
        .expect_err("strict replay should return the recorded failure");

    assert!(matches!(replay_err, EffectError::RecordedFailure { .. }));
    assert!(
        replay.authoring_halt_fatal().is_none(),
        "a recorded failure replays as handler data (FLOWIP-010t B11)"
    );
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
    let replay_events = replay_journal.events();
    assert_eq!(replay_events.len(), 1);
    assert_eq!(
        replay_events[0].envelope.provenance.event.id,
        live_events[0].envelope.provenance.event.id
    );
    let replay_records = effect_records(&replay_journal);
    assert_eq!(replay_records, vec![live_record.clone()]);

    let replay_of_replay_history = Arc::new(
        EffectHistory::from_records("second_replay_archive_flow".to_string(), replay_records)
            .expect("replay archive history should stay keyed by the live root"),
    );
    assert_eq!(
        replay_of_replay_history.recorded_flow_id(),
        &root_recorded_flow_id
    );
    let replay_of_replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let replay_of_replay_calls = Arc::new(AtomicUsize::new(0));
    let mut replay_of_replay = EffectsCore::new(invocation_context(
        replay_of_replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(replay_of_replay_history),
    ));

    let replay_of_replay_err = replay_of_replay
        .perform(FailingEffect {
            binding: bound(),
            label: "fail",
            calls: replay_of_replay_calls.clone(),
        })
        .await
        .expect_err("replay-of-replay should return the recorded failure");

    assert!(matches!(
        replay_of_replay_err,
        EffectError::RecordedFailure { .. }
    ));
    assert_eq!(replay_of_replay_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        replay_of_replay_journal.events()[0]
            .envelope
            .provenance
            .event
            .id,
        live_events[0].envelope.provenance.event.id
    );
}

#[tokio::test]
async fn resume_incomplete_missing_effect_executes_with_recorded_cursor() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let history = Arc::new(
        EffectHistory::from_records("archived_flow".to_string(), Vec::new())
            .expect("empty history should index"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    ));

    let output = effects
        .perform(CountingEffect {
            binding: bound(),
            value: 9,
            label: "same",
            calls: calls.clone(),
        })
        .await
        .expect("resume should execute missing effect live");

    assert_eq!(output.value, 10);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].cursor.recorded_flow_id, "archived_flow");
    assert_eq!(records[0].cursor.stage_key, "effect_stage");
    assert_eq!(records[0].cursor.input_seq, 1);
    assert_eq!(records[0].cursor.effect_ordinal, 0);
}

#[tokio::test]
async fn resume_incomplete_recorded_effect_suppresses_execution() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let live_calls = Arc::new(AtomicUsize::new(0));
    let mut live = EffectsCore::new(invocation_context(
        live_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 9,
        label: "same",
        calls: live_calls,
    })
    .await
    .expect("live effect should record");
    let records = effect_records(&live_journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let replay_calls = Arc::new(AtomicUsize::new(0));
    let mut resume = EffectsCore::new(invocation_context_with_mode(
        Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new()))),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    ));

    let output = resume
        .perform(CountingEffect {
            binding: bound(),
            value: 9,
            label: "same",
            calls: replay_calls.clone(),
        })
        .await
        .expect("resume should use recorded output");

    assert_eq!(output.value, 10);
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn transactional_effect_uses_registered_port_and_commits_once() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let transactional_calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: transactional_calls.clone(),
        commit: true,
    }));
    let mut effects = EffectsCore::new(transactional_invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    ));

    let output = effects
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect("transactional port should commit");

    assert_eq!(output.value, 1_007);
    assert_eq!(transactional_calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].cursor.effect_ordinal, 0);
}

#[tokio::test]
async fn transactional_effect_live_return_comes_from_committed_record_not_port_return() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let port_calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(DivergentTransactionalPort {
        calls: port_calls.clone(),
    }));
    let mut live = EffectsCore::new(transactional_invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    ));

    let live_output = live
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect("transactional effect should commit");

    // The live return is the committed value (7 + 1000), NOT the value the port
    // returned (7 + 9999). Without the structural fix this would be 10_006 live
    // and 1_007 on replay, a divergence.
    assert_eq!(live_output.value, 1_007);
    assert_eq!(port_calls.load(Ordering::SeqCst), 1);

    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let mut replay = EffectsCore::new(transactional_invocation_context_with_mode(
        Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new()))),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
        &ledger,
    ));

    let replay_output = replay
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect("strict replay should reconstruct the committed value");

    assert_eq!(
        replay_output, live_output,
        "live and replay must agree on the committed outcome"
    );
    assert_eq!(
        port_calls.load(Ordering::SeqCst),
        1,
        "replay must not invoke the transactional port"
    );
}

#[tokio::test]
async fn transactional_effect_replay_does_not_require_port_or_execute() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let transactional_calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: transactional_calls,
        commit: true,
    }));
    let mut live = EffectsCore::new(transactional_invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    ));
    live.call_request(TransactionalCounting { value: 7 })
        .await
        .expect("live transactional effect should commit");

    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let mut replay = EffectsCore::new(transactional_invocation_context_with_mode(
        Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new()))),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
        &ledger,
    ));

    let output = replay
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect("strict replay should use recorded transactional output");

    assert_eq!(output.value, 1_007);
}

#[tokio::test]
async fn transactional_effect_missing_commit_fails() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let transactional_calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: transactional_calls.clone(),
        commit: false,
    }));
    let mut effects = EffectsCore::new(transactional_invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    ));

    let err = effects
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("transactional port returning without commit must fail");

    assert!(matches!(
        err,
        EffectError::TransactionalCommitMissing { .. }
    ));
    assert_eq!(transactional_calls.load(Ordering::SeqCst), 1);
    assert!(effect_records(&journal).is_empty());
}

#[tokio::test]
async fn transactional_effect_missing_port_fails_before_execute() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: Arc::new(AtomicUsize::new(0)),
        commit: true,
    }));
    let mut context = invocation_context_with_mode(
        journal,
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
    );
    stage_mut(&mut context)
        .effect_declarations
        .push(transactional_declaration(&ledger));
    let mut effects = EffectsCore::new(context);

    let err = effects
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("missing transactional port must fail before execution");

    let EffectError::BindingAuthority { fault } = err else {
        panic!("expected a binding-authority fault")
    };
    assert_eq!(
        fault.reason(),
        obzenflow_core::event::StageFatalReason::EffectPortRegistrationMissing
    );
}

#[tokio::test]
async fn named_binding_family_mismatch_latches_before_cursor_or_io() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let declared_port_calls = Arc::new(AtomicUsize::new(0));
    let invocation_port_calls = Arc::new(AtomicUsize::new(0));

    let declared = deferred_named_affine_binding(
        91,
        Arc::new(AtomicUsize::new(0)),
        declared_port_calls.clone(),
    );
    let invocation = deferred_named_affine_binding(
        91,
        Arc::new(AtomicUsize::new(0)),
        invocation_port_calls.clone(),
    );

    assert_eq!(
        EffectDeclaration::named(&declared).binding_identity(),
        EffectDeclaration::named(&invocation).binding_identity(),
        "durable descriptor identity is evidence-based, not process-family-based"
    );

    let mut effects = EffectsCore::new(named_affine_invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &declared,
    ));

    let first_error = effects
        .perform(NamedAffineCountingEffect {
            binding: invocation.invocation(),
        })
        .await
        .expect_err("an independently constructed binding must be rejected");
    let first_fault = match first_error {
        EffectError::BindingAuthority { fault } => fault,
        other => panic!("expected a binding-authority fault, got {other:?}"),
    };
    assert_eq!(
        first_fault.mismatch_kind(),
        Some(BindingMismatchKind::ConstructionFamily)
    );
    assert_eq!(
        effects.next_effect_ordinal_for_test(),
        EffectOrdinal::new(0),
        "authority is checked before reserving a durable effect cursor"
    );
    assert!(journal.events().is_empty());
    assert_eq!(declared_port_calls.load(Ordering::SeqCst), 0);
    assert_eq!(invocation_port_calls.load(Ordering::SeqCst), 0);

    let ensure_fault = match effects
        .ensure_authoring_open()
        .expect_err("the first authority fault closes the invocation")
    {
        EffectError::BindingAuthority { fault } => fault,
        other => panic!("expected the latched binding-authority fault, got {other:?}"),
    };
    assert_eq!(ensure_fault, first_fault);

    let capture_fault = match effects
        .capture("after-binding-fault", 1_u64)
        .await
        .expect_err("capture must be closed after a binding-authority fault")
    {
        EffectError::BindingAuthority { fault } => fault,
        other => panic!("expected the latched binding-authority fault, got {other:?}"),
    };
    assert_eq!(capture_fault, first_fault);

    let emit_fault = match effects
        .emit(CountingOutput { value: 1 })
        .await
        .expect_err("emit must be closed after a binding-authority fault")
    {
        EffectError::BindingAuthority { fault } => fault,
        other => panic!("expected the latched binding-authority fault, got {other:?}"),
    };
    assert_eq!(emit_fault, first_fault);

    let later_perform_fault = match effects
        .perform(NamedAffineCountingEffect {
            binding: declared.invocation(),
        })
        .await
        .expect_err("even a valid later binding cannot reopen the invocation")
    {
        EffectError::BindingAuthority { fault } => fault,
        other => panic!("expected the latched binding-authority fault, got {other:?}"),
    };
    assert_eq!(later_perform_fault, first_fault);

    let fatal = effects
        .authoring_halt_fatal()
        .expect("the latched authority fault must map to a stage fatal");
    assert_eq!(
        fatal.code,
        obzenflow_core::event::StageFatalCode::Configuration
    );
    assert_eq!(
        fatal.reason,
        obzenflow_core::event::StageFatalReason::EffectPortBindingMismatch
    );
    assert!(journal.events().is_empty());
    assert_eq!(declared_port_calls.load(Ordering::SeqCst), 0);
    assert_eq!(invocation_port_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn missing_domain_projection_latches_binding_authority_before_cursor_or_io() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut effects = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));

    let fault = match effects
        .project_named_effect::<ZeroSlotNamedEffect>()
        .expect_err("a domain projection requires its exact stage declaration")
    {
        EffectError::BindingAuthority { fault } => fault,
        other => panic!("expected a binding-authority fault, got {other:?}"),
    };
    assert_eq!(fault.mismatch_kind(), Some(BindingMismatchKind::Mode));
    assert_eq!(
        effects.next_effect_ordinal_for_test(),
        EffectOrdinal::new(0),
        "projection authority is checked before reserving an effect cursor"
    );
    assert!(journal.events().is_empty());

    let latched = match effects
        .ensure_authoring_open()
        .expect_err("projection failure terminally closes the invocation")
    {
        EffectError::BindingAuthority { fault } => fault,
        other => panic!("expected the latched binding-authority fault, got {other:?}"),
    };
    assert_eq!(latched, fault);
    assert_eq!(
        effects
            .authoring_halt_fatal()
            .expect("the projection fault maps to a stage fatal")
            .reason,
        obzenflow_core::event::StageFatalReason::EffectPortBindingMismatch
    );
}

#[tokio::test]
async fn binding_mismatches_leave_terminal_and_in_doubt_archives_untouched() {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));

    let completed_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let completed_binding = deferred_named_affine_binding(
        71,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let completed_registry = registry_with_binding(&completed_binding);
    let mut completed = EffectsCore::new(named_affine_invocation_context_with_mode(
        completed_journal.clone(),
        parent.clone(),
        None,
        EffectRuntimeMode::Live,
        completed_registry.into_run_registry(),
        &completed_binding,
    ));
    completed
        .perform(NamedAffineCountingEffect {
            binding: completed_binding.invocation(),
        })
        .await
        .expect("completed archive fixture executes");
    let completed_cursor = cursor_started_in(&completed_journal);
    let completed_history = archive_current_cursor(&completed_journal, &completed_cursor).await;

    let in_doubt_journal = Arc::new(MemoryJournal::failing_group(
        JournalOwner::stage(stage_id),
        "effect-outcome:v1:",
    ));
    let in_doubt_binding = deferred_named_affine_binding(
        71,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let in_doubt_registry = registry_with_binding(&in_doubt_binding);
    let mut in_doubt = EffectsCore::new(named_affine_invocation_context_with_mode(
        in_doubt_journal.clone(),
        parent.clone(),
        None,
        EffectRuntimeMode::Live,
        in_doubt_registry.into_run_registry(),
        &in_doubt_binding,
    ));
    assert!(matches!(
        in_doubt
            .perform(NamedAffineCountingEffect {
                binding: in_doubt_binding.invocation(),
            })
            .await,
        Err(EffectError::Journal(_))
    ));
    let in_doubt_cursor = cursor_started_in(&in_doubt_journal);
    let in_doubt_history = archive_current_cursor(&in_doubt_journal, &in_doubt_cursor).await;

    for (archive_kind, history) in [
        ("terminal", completed_history),
        ("in_doubt", in_doubt_history),
    ] {
        for mismatch in [
            BindingMismatchKind::ConstructionFamily,
            BindingMismatchKind::Evidence,
        ] {
            let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
            let resolver_calls = Arc::new(AtomicUsize::new(0));
            let port_calls = Arc::new(AtomicUsize::new(0));
            let declared_binding =
                deferred_named_affine_binding(71, resolver_calls.clone(), port_calls.clone());
            let invocation = match mismatch {
                BindingMismatchKind::ConstructionFamily => {
                    let other_binding = deferred_named_affine_binding(
                        71,
                        Arc::new(AtomicUsize::new(0)),
                        Arc::new(AtomicUsize::new(0)),
                    );
                    other_binding.invocation()
                }
                BindingMismatchKind::Evidence => {
                    declared_binding.invocation_with_evidence_for_test(VersionedBindingEvidence(72))
                }
                BindingMismatchKind::Mode => unreachable!("fixture covers named mismatches"),
            };
            let mut effects = EffectsCore::new(named_affine_invocation_context_with_mode(
                journal.clone(),
                parent.clone(),
                Some(history.clone()),
                EffectRuntimeMode::Resume,
                EffectPortRegistry::new(),
                &declared_binding,
            ));

            let fault = match effects
                .perform(NamedAffineCountingEffect {
                    binding: invocation,
                })
                .await
                .expect_err("binding mismatch must precede archive selection")
            {
                EffectError::BindingAuthority { fault } => fault,
                other => panic!(
                    "expected {archive_kind} archive binding fault for {mismatch:?}, got {other:?}"
                ),
            };
            assert_eq!(fault.mismatch_kind(), Some(mismatch));
            assert_eq!(
                effects.next_effect_ordinal_for_test(),
                EffectOrdinal::new(0),
                "the archive cursor must remain unreserved"
            );
            assert!(journal.events().is_empty());
            assert_eq!(resolver_calls.load(Ordering::SeqCst), 0);
            assert_eq!(port_calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                effects
                    .ensure_authoring_open()
                    .expect_err("the mismatch is invocation-terminal")
                    .to_string(),
                EffectError::BindingAuthority { fault }.to_string()
            );
        }
    }
}

#[tokio::test]
async fn concurrent_fan_out_shares_resolver_verdict_but_not_fatal_latches() {
    let resolver_calls = Arc::new(AtomicUsize::new(0));
    let port_calls = Arc::new(AtomicUsize::new(0));
    let binding = deferred_named_affine_binding(81, resolver_calls.clone(), port_calls.clone());
    let run_registry = registry_with_binding(&binding).into_run_registry();
    let mismatched_binding = deferred_named_affine_binding(
        81,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );

    let shared_flow = FlowId::new();
    let shared_stage = StageId::new();
    let parent = parent_envelope(WriterId::from(shared_stage));
    let make_context =
        |position: u64, journal: Arc<MemoryJournal<ChainEvent>>, ports: EffectPortRegistry| {
            let mut context = named_affine_invocation_context_with_mode(
                journal,
                parent.clone(),
                None,
                EffectRuntimeMode::Live,
                ports,
                &binding,
            );
            stage_mut(&mut context).flow_id = shared_flow;
            stage_mut(&mut context).stage_id = shared_stage;
            stage_mut(&mut context).stage_key = "fan_out_consumer".to_string();
            stage_mut(&mut context).writer_id = WriterId::from(shared_stage);
            context.input_seq = StageInputPosition(position);
            context
        };

    let first_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(shared_stage)));
    let second_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(shared_stage)));
    let fault_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(shared_stage)));
    let mut first = EffectsCore::new(make_context(1, first_journal.clone(), run_registry.clone()));
    let mut second = EffectsCore::new(make_context(
        2,
        second_journal.clone(),
        run_registry.clone(),
    ));
    let mut faulted = EffectsCore::new(make_context(3, fault_journal.clone(), run_registry));
    let first_invocation = binding.invocation();
    let second_invocation = binding.invocation();
    let fault_invocation = mismatched_binding.invocation();

    let (first_join, second_join, fault_join) = tokio::join!(
        async move {
            let result = first
                .perform(NamedAffineCountingEffect {
                    binding: first_invocation,
                })
                .await;
            (first, result)
        },
        async move {
            let result = second
                .perform(NamedAffineCountingEffect {
                    binding: second_invocation,
                })
                .await;
            (second, result)
        },
        async move {
            let result = faulted
                .perform(NamedAffineCountingEffect {
                    binding: fault_invocation,
                })
                .await;
            (faulted, result)
        }
    );

    let (first, first_result) = first_join;
    let (second, second_result) = second_join;
    let (faulted, fault_result) = fault_join;
    assert_eq!(first_result.unwrap(), CountingOutput { value: 1 });
    assert_eq!(second_result.unwrap(), CountingOutput { value: 1 });
    assert!(matches!(
        fault_result,
        Err(EffectError::BindingAuthority { ref fault })
            if fault.mismatch_kind() == Some(BindingMismatchKind::ConstructionFamily)
    ));
    assert_eq!(resolver_calls.load(Ordering::SeqCst), 1);
    assert_eq!(port_calls.load(Ordering::SeqCst), 2);
    assert!(first.authoring_halt_fatal().is_none());
    assert!(second.authoring_halt_fatal().is_none());
    assert!(faulted.authoring_halt_fatal().is_some());
    assert_eq!(first_journal.events().len(), 2);
    assert_eq!(second_journal.events().len(), 2);
    assert!(fault_journal.events().is_empty());
}

#[tokio::test]
async fn rebuilt_named_binding_replays_by_evidence_and_changed_evidence_rejects() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let live_calls = Arc::new(AtomicUsize::new(0));
    let live_binding = zero_slot_named_binding(7);
    let live_registry = registry_with_binding(&live_binding);
    let mut live = EffectsCore::new(zero_slot_named_invocation_context_with_mode(
        live_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        live_registry,
        &live_binding,
    ));

    let live_output = live
        .perform(ZeroSlotNamedEffect {
            value: 11,
            calls: live_calls.clone(),
            binding: live_binding.invocation(),
        })
        .await
        .expect("the live zero-slot named effect should execute");
    assert_eq!(live_output, CountingOutput { value: 12 });
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);

    let records = effect_records(&live_journal);
    let live_descriptor = records[0].descriptor.clone();
    assert!(matches!(
        live_descriptor.binding,
        obzenflow_core::EffectBindingIdentity::Named { .. }
    ));
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("live history should index"),
    );

    // A new materialisation necessarily mints a different construction
    // family. Equal versioned evidence must nevertheless reproduce the
    // descriptor and authorise strict replay without a registration.
    let replay_calls = Arc::new(AtomicUsize::new(0));
    let rebuilt_binding = zero_slot_named_binding(7);
    assert!(!live_binding.shares_construction_family(&rebuilt_binding));
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut replay = EffectsCore::new(zero_slot_named_invocation_context_with_mode(
        replay_journal,
        parent_envelope(WriterId::from(stage_id)),
        Some(history.clone()),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
        &rebuilt_binding,
    ));
    let replay_output = replay
        .perform(ZeroSlotNamedEffect {
            value: 11,
            calls: replay_calls.clone(),
            binding: rebuilt_binding.invocation(),
        })
        .await
        .expect("same evidence in a rebuilt family should replay");
    assert_eq!(replay_output, live_output);
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);

    // Changing only evidence changes the durable descriptor. Declaration and
    // invocation still share their new family, so rejection is a replay
    // descriptor mismatch, before any live authority can be consulted.
    let changed_calls = Arc::new(AtomicUsize::new(0));
    let changed_binding = zero_slot_named_binding(8);
    let changed_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut changed_replay = EffectsCore::new(zero_slot_named_invocation_context_with_mode(
        changed_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
        &changed_binding,
    ));
    let error = changed_replay
        .perform(ZeroSlotNamedEffect {
            value: 11,
            calls: changed_calls.clone(),
            binding: changed_binding.invocation(),
        })
        .await
        .expect_err("changed evidence must reject the archived descriptor");
    assert!(matches!(error, EffectError::DescriptorMismatch { .. }));
    assert_eq!(changed_calls.load(Ordering::SeqCst), 0);
    assert!(changed_journal.events().is_empty());
}

#[tokio::test]
async fn replay_rejects_a_version_only_outcome_mismatch_without_execution() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(stage.into()),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "version",
        calls: calls.clone(),
    })
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let mut records = effect_records(&journal);
    let EffectOutcomePayload::SucceededFact {
        payload_schema_version,
        ..
    } = &mut records[0].outcome
    else {
        panic!("domain output fact");
    };
    *payload_schema_version = std::num::NonZeroU32::new(2).unwrap();
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records).unwrap(),
    );
    let mut replay = EffectsCore::new(invocation_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(stage))),
        parent_envelope(stage.into()),
        Some(history),
    ));
    let error = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "version",
            calls: calls.clone(),
        })
        .await
        .expect_err("compatible JSON with the wrong payload version must fail");
    assert!(
        matches!(error, EffectError::EffectProvenanceMismatch(_)),
        "{error:?}"
    );
    assert_eq!(
        replay.authoring_halt_fatal().map(|fatal| fatal.reason),
        Some(obzenflow_core::event::StageFatalReason::ReplayDivergence),
        "an undecodable recorded outcome latches (FLOWIP-010t B11)"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "replay must make zero physical calls"
    );
}

#[tokio::test]
async fn replay_fails_on_descriptor_hash_mismatch() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "original",
        calls,
    })
    .await
    .expect("live effect should succeed");
    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let mut replay = EffectsCore::new(invocation_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new()))),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
    ));

    let err = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "changed",
            calls: Arc::new(AtomicUsize::new(0)),
        })
        .await
        .expect_err("descriptor mismatch must fail replay");

    assert!(matches!(err, EffectError::DescriptorMismatch { .. }));
    let fatal = replay
        .authoring_halt_fatal()
        .expect("a descriptor mismatch latches a stage failure");
    assert_eq!(fatal.code, obzenflow_core::event::StageFatalCode::Replay);
    assert_eq!(
        fatal.reason,
        obzenflow_core::event::StageFatalReason::DescriptorMismatch
    );
    assert!(
        fatal.detail.ends_with(
            "the effect's type, label or schema version differs from the recording; binding and stage logic version match"
        ),
        "{}",
        fatal.detail
    );
    assert!(
        replay.ensure_authoring_open().is_err(),
        "nothing authored after the refusal commits"
    );
}

#[tokio::test]
async fn changed_sink_request_replay_continues() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "original",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("live effect should succeed");
    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
    );
    let stage = stage_mut(&mut ctx);
    stage.flow_context = Some(
        crate::stages::common::supervision::flow_context_factory::make_flow_context(
            "effect_flow",
            "effect_flow_id",
            "effect_stage",
            stage.stage_id,
            StageType::Sink,
        ),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut replay = EffectsCore::new(ctx);

    let error = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "changed",
            calls: calls.clone(),
        })
        .await
        .expect_err("a changed sink request settles as a replay rejection");

    assert!(
        matches!(
            &error,
            EffectError::BoundaryRejected { rejected_by, code, .. }
                if rejected_by.as_str() == "replay" && code.as_str() == "request_differs"
        ),
        "{error:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(replay.authoring_halt_fatal().is_none());
    assert!(replay.ensure_authoring_open().is_ok());
    let rejections = effect_records(&replay_journal);
    assert_eq!(rejections.len(), 1);
    assert!(matches!(
        &rejections[0].outcome,
        EffectOutcomePayload::Failed { cause: Some(cause), .. }
            if cause.source.as_str() == "replay" && cause.code.as_str() == "request_differs"
    ));
}

#[tokio::test]
async fn replay_sink_miss_returns_rejection() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "recorded",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("live effect should succeed");
    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut ctx = invocation_context(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
    );
    let stage = stage_mut(&mut ctx);
    stage.flow_context = Some(
        crate::stages::common::supervision::flow_context_factory::make_flow_context(
            "effect_flow",
            "effect_flow_id",
            "effect_stage",
            stage.stage_id,
            StageType::Sink,
        ),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut replay = EffectsCore::new(ctx);
    replay
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "recorded",
            calls: calls.clone(),
        })
        .await
        .expect("the recorded call reproduces");

    let error = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 2,
            label: "unrecorded",
            calls: calls.clone(),
        })
        .await
        .expect_err("an unrecorded sink call settles as a replay rejection");

    assert!(
        matches!(
            &error,
            EffectError::BoundaryRejected { rejected_by, code, .. }
                if rejected_by.as_str() == "replay" && code.as_str() == "no_recorded_call"
        ),
        "{error:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(replay.authoring_halt_fatal().is_none());
}

#[tokio::test]
async fn conflicting_archived_and_current_terminals_refuse_whatever_the_handler_does() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let parent = parent_envelope(WriterId::from(stage_id));
    let mut live = EffectsCore::new(invocation_context(journal.clone(), parent.clone(), None));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "same",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("live effect");
    let mut records = effect_records(&journal);
    let EffectOutcomePayload::SucceededFact { output, .. } = &mut records[0].outcome else {
        panic!("domain output fact");
    };
    *output = json!({ "value": 999 });
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut replay = EffectsCore::new(invocation_context(journal, parent, Some(history)));

    let error = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "same",
            calls: calls.clone(),
        })
        .await
        .expect_err("conflicting terminals refuse");

    assert!(
        matches!(error, EffectError::EffectProvenanceMismatch(_)),
        "{error:?}"
    );
    assert_eq!(
        replay.authoring_halt_fatal().map(|fatal| fatal.reason),
        Some(obzenflow_core::event::StageFatalReason::ReplayDivergence)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn capture_refuses_a_changed_label_whatever_the_handler_does() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    let captured: u64 = live.capture("side_value", 7).await.expect("capture");
    assert_eq!(captured, 7);
    let records = effect_records(&journal);
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let mut replay = EffectsCore::new(invocation_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new()))),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
    ));

    let error = replay
        .capture("renamed_value", 7_u64)
        .await
        .expect_err("a changed capture label is a changed identity");

    assert!(matches!(error, EffectError::DescriptorMismatch { .. }));
    assert_eq!(
        replay.authoring_halt_fatal().map(|fatal| fatal.reason),
        Some(obzenflow_core::event::StageFatalReason::DescriptorMismatch)
    );
}

#[tokio::test]
async fn an_in_doubt_attempt_the_declaration_cannot_follow_refuses() {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));
    let (_, in_doubt_history) = affine_scope_matrix_histories(&parent).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let mut replay = EffectsCore::new(invocation_context(
        Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id))),
        parent,
        Some(in_doubt_history),
    ));

    let error = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "not-at-least-once",
            calls: calls.clone(),
        })
        .await
        .expect_err("an in-doubt attempt needs an at-least-once declaration");

    assert!(
        matches!(error, EffectError::EffectProvenanceMismatch(_)),
        "{error:?}"
    );
    assert_eq!(
        replay.authoring_halt_fatal().map(|fatal| fatal.reason),
        Some(obzenflow_core::event::StageFatalReason::ReplayDivergence),
        "a history shape only a code change causes keeps replay_divergence"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[derive(Clone, Debug)]
struct CatchRefusalThenSettle {
    label: &'static str,
    calls: Arc<AtomicUsize>,
    settlement: AdapterSettlement,
}

impl Command for CatchRefusalThenSettle {
    type Ports = ();
    type AllowedEffects = Allowed<(CountingEffect, ())>;

    fn ports(&self) -> Self::Ports {}
}

#[async_trait]
impl crate::stages::common::handlers::EffectfulTransformHandler for CatchRefusalThenSettle {
    type Input = FirstOutput;
    type Output = CountingOutput;

    async fn process(
        &self,
        input: Self::Input,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        let prebuilt_receipt = fx.complete_empty().map_err(Into::<HandlerError>::into)?;
        fx.perform(CountingEffect {
            binding: bound(),
            value: input.value,
            label: self.label,
            calls: self.calls.clone(),
        })
        .await
        .expect_err("the fixture's recording refuses this effect");

        match self.settlement {
            AdapterSettlement::Success => Ok(prebuilt_receipt),
            AdapterSettlement::Nonfatal => Err(HandlerError::Domain("caught refusal".to_string())),
            AdapterSettlement::Fatal => Err(HandlerError::Fatal(
                crate::stages::common::handler_error::StageFatal::new(
                    obzenflow_core::event::StageFatalCode::Protocol,
                    obzenflow_core::event::StageFatalReason::ProtocolInputIntegrity,
                    "handler fatal must lose to the refusal latch",
                ),
            )),
        }
    }
}

#[tokio::test]
async fn transform_adapter_reconstruction_refusal_supersedes_every_handler_settlement() {
    use crate::stages::common::handlers::{
        EffectfulTransformHandlerAdapter, UnifiedTransformHandler,
    };
    use obzenflow_core::event::StageFatalReason;

    for (label, recorded, reason) in [
        ("changed", 1, StageFatalReason::DescriptorMismatch),
        ("first", 0, StageFatalReason::MissingRecordedEffect),
    ] {
        for settlement in [
            AdapterSettlement::Success,
            AdapterSettlement::Nonfatal,
            AdapterSettlement::Fatal,
        ] {
            let (parent, history) = adapter_history_fixture(recorded).await;
            let calls = Arc::new(AtomicUsize::new(0));
            let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
            let mut context = invocation_context(journal.clone(), parent.clone(), Some(history));
            stage_mut(&mut context).output_contract = output_contract_for::<CountingOutput>();
            let adapter = EffectfulTransformHandlerAdapter::new(
                CatchRefusalThenSettle {
                    label,
                    calls: calls.clone(),
                    settlement,
                },
                Arc::new(AbortingBoundary),
            );
            let result = UnifiedTransformHandler::process(
                &adapter,
                parent.authored(),
                Some(context),
                obzenflow_core::MiddlewareExecutionScope::StrictReplayHandler,
            )
            .await;
            assert!(
                matches!(
                    result,
                    Err(HandlerError::Fatal(ref fatal))
                        if fatal.code == obzenflow_core::event::StageFatalCode::Replay
                            && fatal.reason == reason
                ),
                "{label} {settlement:?}: {result:?}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 0, "{label} {settlement:?}");
            assert!(
                effect_records(&journal).is_empty(),
                "{label} {settlement:?}: a refusal authors nothing"
            );
        }
    }
}

#[tokio::test]
async fn effect_history_fails_loud_on_duplicate_scalar_cursor_record() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "same",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("live effect should succeed");

    let mut records = effect_records(&journal);
    records.push(records[0].clone());

    let err = EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
        .expect_err("duplicate scalar cursor records must fail loud");

    assert!(matches!(err, EffectError::EffectProvenanceMismatch(_)));
}

#[tokio::test]
async fn effect_record_decode_rejects_payload_provenance_cursor_mismatch() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "same",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("live effect should succeed");

    let mut event = journal.events()[0].authored().clone();
    event
        .effect_provenance
        .as_mut()
        .expect("effect event should carry provenance")
        .cursor
        .effect_ordinal = EffectOrdinal::new(99);

    let err = effect_record_from_event(&event)
        .expect_err("payload/provenance cursor mismatch must fail loud");

    assert!(matches!(err, EffectError::EffectProvenanceMismatch(_)));
}

#[test]
fn deterministic_effect_ids_include_the_complete_payload_descriptor() {
    let cursor = EffectCursor::new("flow", "stage", 1, 0);
    let descriptor = CountingOutput::descriptor();
    let mut changed = descriptor.clone();
    for variant in 0..3 {
        match variant {
            0 => changed.payload_schema_version = std::num::NonZeroU32::new(2).unwrap(),
            1 => changed.event_kind = EventKind::Execution,
            _ => changed.event_type = "test.other".into(),
        }
        assert_ne!(
            deterministic_effect_record_event_id(&cursor, &descriptor),
            deterministic_effect_record_event_id(&cursor, &changed)
        );
        assert_ne!(
            deterministic_payload_event_id(
                "flow",
                "stage",
                StageInputPosition(1),
                0u32,
                &descriptor
            ),
            deterministic_payload_event_id("flow", "stage", StageInputPosition(1), 0u32, &changed)
        );
        assert_ne!(
            identity::deterministic_effect_evidence_event_id(
                &cursor,
                &descriptor,
                Some(EffectAttemptOrdinal::new(1))
            ),
            identity::deterministic_effect_evidence_event_id(
                &cursor,
                &changed,
                Some(EffectAttemptOrdinal::new(1))
            )
        );
        changed = descriptor.clone();
    }
}

#[test]
fn effect_record_decode_rejects_reserved_event_without_provenance() {
    let stage_id = StageId::new();
    let cursor = EffectCursor::new("flow", "effect_stage", 1, 0);
    let record = EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor,
        descriptor_hash: "hash".into(),
        descriptor: EffectDescriptor::new(
            CountingEffect::EFFECT_TYPE,
            "same",
            CountingEffect::SCHEMA_VERSION,
            "test-v1",
            "input",
        ),
        outcome: EffectOutcomePayload::Succeeded {
            output: json!(2_u64),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };
    let application_fact = ChainEventFactory::data_event(
        WriterId::from(stage_id),
        EFFECT_EXECUTION_SUCCEEDED_EVENT_TYPE,
        std::num::NonZeroU32::MIN,
        serde_json::to_value(&record).expect("record should serialize"),
    );
    assert!(effect_record_from_event(&application_fact)
        .expect("an application descriptor does not select execution semantics")
        .is_none());
    let event = ChainEventFactory::execution_event(
        WriterId::from(stage_id),
        ExecutionPayload::EffectRecord(Box::new(record)),
    );

    let err = effect_record_from_event(&event)
        .expect_err("reserved effect record without provenance must fail loud");

    assert!(matches!(err, EffectError::EffectProvenanceMismatch(_)));
}

// ---------------------------------------------------------------------------
// FLOWIP-120m: replay origin read-back
// ---------------------------------------------------------------------------

#[tokio::test]
async fn effect_record_from_event_reads_back_provenance_origin() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "same",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("live effect should succeed");

    // The live commit stamps Effect origin; the record reconstructed from the
    // journaled event must carry it back.
    let records = effect_records(&journal);
    assert_eq!(records[0].origin, Some(EffectFactOrigin::Effect));
}

#[tokio::test]
async fn replayed_group_without_recorded_origin_falls_back_to_derivation() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(CountingEffect {
        binding: bound(),
        value: 1,
        label: "same",
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("live effect should succeed");

    // Strip the origin to simulate a pre-120h journal.
    let records: Vec<EffectRecord> = effect_records(&journal)
        .into_iter()
        .map(|mut record| {
            record.origin = None;
            record
        })
        .collect();
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut replay = EffectsCore::new(invocation_context(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
    ));
    replay
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "same",
            calls: Arc::new(AtomicUsize::new(0)),
        })
        .await
        .expect("replay should reconstruct the recorded outcome");

    let replayed_origin = replay_journal.events()[0]
        .envelope
        .provenance
        .event
        .effect_provenance
        .as_ref()
        .expect("replayed fact should carry provenance")
        .origin
        .clone();
    assert_eq!(
        replayed_origin,
        Some(EffectFactOrigin::Effect),
        "an older record defaults to the effect itself"
    );
}

#[tokio::test]
async fn mixed_origin_group_is_rejected_as_provenance_mismatch() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(MultiFactEffect {
        binding: bound(),
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .await
    .expect("live multi-fact effect should succeed");

    let mut records = effect_records(&journal);
    assert_eq!(records.len(), 2, "multi-fact outcome should record a group");
    records[1].origin = None;

    let record_refs: Vec<&EffectRecord> = records.iter().collect();
    let err = effect_record_group_materialization(&record_refs)
        .expect_err("a group disagreeing on origin must fail loud");

    assert!(matches!(err, EffectError::EffectProvenanceMismatch(_)));
}

#[tokio::test]
async fn capture_replays_recorded_value_without_using_live_value() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));

    let captured: u64 = live.capture("side_value", 7).await.expect("capture");
    assert_eq!(captured, 7);

    let records = effect_records(&journal);
    let live_record = records[0].clone();
    let live_event_id = journal.events()[0].envelope.provenance.event.id;
    assert_eq!(
        live_event_id,
        deterministic_effect_record_event_id(
            &live_record.cursor,
            &journal.events()[0].authored().descriptor()
        )
    );
    let history = Arc::new(
        EffectHistory::from_records(records[0].cursor.recorded_flow_id.clone(), records)
            .expect("history should index"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut replay = EffectsCore::new(invocation_context(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
    ));

    let replayed: u64 = replay
        .capture("side_value", 999)
        .await
        .expect("capture should replay");

    assert_eq!(replayed, 7);
    let replay_events = replay_journal.events();
    assert_eq!(replay_events.len(), 1);
    assert_eq!(replay_events[0].envelope.provenance.event.id, live_event_id);
    let replay_records = effect_records(&replay_journal);
    assert_eq!(replay_records, vec![live_record]);

    let replay_of_replay_history = Arc::new(
        EffectHistory::from_records("replay_archive_flow".to_string(), replay_records)
            .expect("capture replay history should infer the original root"),
    );
    let replay_of_replay_journal =
        Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut replay_of_replay = EffectsCore::new(invocation_context(
        replay_of_replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(replay_of_replay_history),
    ));

    let replayed_again: u64 = replay_of_replay
        .capture("side_value", 1234)
        .await
        .expect("capture should replay from a replay archive");

    assert_eq!(replayed_again, 7);
    assert_eq!(
        replay_of_replay_journal.events()[0]
            .envelope
            .provenance
            .event
            .id,
        live_event_id
    );
}

// ---------------------------------------------------------------------------
// FLOWIP-120h: boundary rejections must be recorded under the effect cursor
// ---------------------------------------------------------------------------

struct AbortingBoundary;

#[derive(Default)]
struct EffectObserverLog {
    outcomes: Mutex<Vec<(String, EffectObserverOutcome)>>,
}

impl EffectObserver for EffectObserverLog {
    fn after_effect(&self, ctx: &EffectObserverContext<'_>) {
        self.outcomes
            .lock()
            .expect("effect observer log lock poisoned")
            .push((ctx.effect_type().to_string(), ctx.outcome()));
    }
}

fn attach_effect_observer(
    ctx: &mut EffectInvocationContext,
    effect_type: &'static str,
    observer: Arc<dyn EffectObserver>,
) {
    let mut bindings = StageObserverBindings::default();
    bindings.push(
        ObserverBinding::effect("effect-outcome-proof", effect_type, observer)
            .expect("effect observer binding is valid"),
    );
    let stage = stage_mut(ctx);
    stage.observers = Some(
        StageObserverBundle::compose_checked(
            &stage.stage_key,
            ObserverTarget::Transform {
                effects: &stage.effect_declarations,
            },
            bindings,
        )
        .expect("effect observer matches the declared subject"),
    );
}

#[async_trait]
impl EffectBoundary for AbortingBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Aborted(EffectAbortReason {
                cause: EffectFailureCause {
                    source: "circuit_breaker".into(),
                    code: "circuit_open".into(),
                },
                message: "circuit breaker rejected effect execution".to_string(),
                retry: RetryDisposition::Retryable,
            }),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.abort(
            EffectAbortReason {
                cause: EffectFailureCause {
                    source: "circuit_breaker".into(),
                    code: "circuit_open".into(),
                },
                message: "circuit breaker rejected effect execution".to_string(),
                retry: RetryDisposition::Retryable,
            },
            Vec::new(),
        )
    }

    async fn around_affine_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: AffineEffectOperation,
    ) -> AffineEffectBoundaryReport {
        operation.abort(
            EffectAbortReason {
                cause: EffectFailureCause {
                    source: "circuit_breaker".into(),
                    code: "circuit_open".into(),
                },
                message: "circuit breaker rejected effect execution".to_string(),
                retry: RetryDisposition::Retryable,
            },
            Vec::new(),
        )
    }
}

struct RecoveryRejectingBoundary {
    consults: Arc<AtomicUsize>,
}

#[async_trait]
impl EffectBoundary for RecoveryRejectingBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        panic!("recovery fixture only supports affine effects")
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        panic!("recovery fixture only supports affine effects")
    }

    async fn around_affine_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: AffineEffectOperation,
    ) -> AffineEffectBoundaryReport {
        self.consults.fetch_add(1, Ordering::SeqCst);
        operation.abort(
            EffectAbortReason {
                cause: EffectFailureCause {
                    source: "circuit_breaker".into(),
                    code: "circuit_open".into(),
                },
                message: "recovery attempt rejected by open boundary".to_string(),
                retry: RetryDisposition::Retryable,
            },
            Vec::new(),
        )
    }
}

struct PanicBoundary;

#[async_trait]
impl EffectBoundary for PanicBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        panic!("replay must not consult the effect boundary")
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        panic!("replay must not consult the effect boundary")
    }

    async fn around_affine_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: AffineEffectOperation,
    ) -> AffineEffectBoundaryReport {
        panic!("replay must not consult the effect boundary")
    }
}

struct InvariantEvidenceBoundary {
    include_preterminal: bool,
    breaker_free: bool,
    consults: Arc<AtomicUsize>,
}

#[async_trait]
impl EffectBoundary for InvariantEvidenceBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        panic!("invariant fixture only supports affine effects")
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        _operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        panic!("invariant fixture only supports affine effects")
    }

    async fn around_affine_effect(
        &self,
        identity: &EffectIdentity,
        event: &ChainEvent,
        operation: AffineEffectOperation,
    ) -> AffineEffectBoundaryReport {
        use obzenflow_core::event::chain_event::{
            CircuitBreakerAttemptSettledEventParams, RecoveryCompletedEventParams,
        };
        use obzenflow_core::event::payloads::execution_payload::CircuitBreakerHealthClassification;
        use obzenflow_core::event::provenance::causality_context::CausalInput;

        assert_eq!(identity.guarantee, EffectGuarantee::AtLeastOnce);
        self.consults.fetch_add(1, Ordering::SeqCst);
        let execution = operation.execute().await;
        assert!(matches!(
            execution.result(),
            Err(EffectError::EffectTargetInvariantViolation { .. })
        ));
        let attempt = execution.attempt();
        let evidence_writer = WriterId::from(StageId::new());
        let mut controls = Vec::new();
        if self.include_preterminal {
            controls.push(ChainEventFactory::retry_scheduled(
                evidence_writer,
                identity.first.cursor.clone(),
                attempt.saturating_add(1),
                0,
                CausalInput::of(event),
            ));
        }
        controls.push(if self.breaker_free {
            ChainEventFactory::recovery_attempt_completed(
                evidence_writer,
                identity.first.cursor.clone(),
                attempt,
                0,
                0,
                CausalInput::of(event),
            )
        } else {
            ChainEventFactory::circuit_breaker_attempt_settled(
                evidence_writer,
                CircuitBreakerAttemptSettledEventParams {
                    member_cursors: Vec::new(),
                    unit: "effectful".into(),
                    cursor: identity.first.cursor.clone(),
                    attempt,
                    health_classification: CircuitBreakerHealthClassification::Ignored,
                    slow: false,
                    dependency_elapsed_ms: 0,
                    admission_wait_ms: 0,
                },
                CausalInput::of(event),
            )
        });
        controls.push(ChainEventFactory::recovery_completed(
            evidence_writer,
            RecoveryCompletedEventParams {
                cursor: identity.first.cursor.clone(),
                total_attempts: attempt,
                backoff_elapsed_ms: 0,
                recovery_elapsed_ms: 0,
            },
            CausalInput::of(event),
        ));
        execution.into_report(controls)
    }
}

async fn archive_current_cursor(
    journal: &Arc<MemoryJournal<ChainEvent>>,
    cursor: &EffectCursor,
) -> Arc<EffectHistory> {
    let erased: Arc<dyn Journal<ChainEvent>> = journal.clone();
    let history = current_cursor_history(&erased, cursor)
        .await
        .expect("current cursor history is valid");
    Arc::new(
        EffectHistory::from_cursor_history_for_test(
            cursor.recorded_flow_id.clone(),
            cursor.clone(),
            history,
        )
        .expect("cursor history can become the next resume archive"),
    )
}

fn cursor_started_in(journal: &MemoryJournal<ChainEvent>) -> EffectCursor {
    journal
        .events()
        .iter()
        .find_map(|envelope| EffectAttemptStarted::from_event(&envelope.authored()))
        .expect("fixture journal contains a Start")
        .cursor
}

type ComparableEffectJournalEntry = (
    EventId,
    String,
    Option<String>,
    Option<JournalGroupMember>,
    serde_json::Value,
);

fn comparable_effect_journal(
    journal: &MemoryJournal<ChainEvent>,
) -> Vec<ComparableEffectJournalEntry> {
    journal
        .events()
        .into_iter()
        .filter(|envelope| !matches!(envelope.payload, ChainPayload::FlowControl(_)))
        .map(|envelope| {
            (
                envelope.envelope.provenance.event.id,
                envelope.event_type(),
                envelope
                    .envelope
                    .provenance
                    .journal
                    .journal_group_id
                    .clone(),
                envelope.envelope.provenance.journal.journal_group_member,
                serde_json::to_value(&envelope.payload).expect("effect journal content serialises"),
            )
        })
        .collect()
}

#[tokio::test]
async fn invariant_preterminal_and_terminal_group_cuts_are_independently_atomic() {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));

    let preterminal_cut = Arc::new(MemoryJournal::failing_group(
        JournalOwner::stage(stage_id),
        "effect-escape-controls:v1:",
    ));
    let preterminal_calls = Arc::new(AtomicUsize::new(0));
    let mut preterminal_ctx = invocation_context(preterminal_cut.clone(), parent.clone(), None);
    preterminal_ctx.effect_boundary = Some(Arc::new(InvariantEvidenceBoundary {
        breaker_free: false,
        include_preterminal: true,
        consults: Arc::new(AtomicUsize::new(0)),
    }));
    let mut preterminal = EffectsCore::new(preterminal_ctx);
    let error = preterminal
        .perform(InvariantAffineEffect {
            binding: bound(),
            calls: preterminal_calls.clone(),
        })
        .await
        .expect_err("preterminal publication failure is journal-fatal");
    assert!(matches!(error, EffectError::Journal(_)));
    assert_eq!(preterminal_calls.load(Ordering::SeqCst), 1);
    let preterminal_events = preterminal_cut.events();
    assert_eq!(preterminal_events.len(), 1);
    assert!(EffectAttemptStarted::matches_event_type(
        &preterminal_events[0].event_type()
    ));
    assert!(preterminal_events[0]
        .envelope
        .provenance
        .journal
        .journal_group_id
        .is_none());

    let terminal_cut = Arc::new(MemoryJournal::failing_group(
        JournalOwner::stage(stage_id),
        "effect-outcome:v1:",
    ));
    let terminal_calls = Arc::new(AtomicUsize::new(0));
    let mut terminal_ctx = invocation_context(terminal_cut.clone(), parent, None);
    terminal_ctx.effect_boundary = Some(Arc::new(InvariantEvidenceBoundary {
        breaker_free: false,
        include_preterminal: true,
        consults: Arc::new(AtomicUsize::new(0)),
    }));
    let mut terminal = EffectsCore::new(terminal_ctx);
    let error = terminal
        .perform(InvariantAffineEffect {
            binding: bound(),
            calls: terminal_calls.clone(),
        })
        .await
        .expect_err("terminal publication failure is journal-fatal");
    assert!(matches!(error, EffectError::Journal(_)));
    assert_eq!(terminal_calls.load(Ordering::SeqCst), 1);
    let terminal_events = terminal_cut.events();
    assert_eq!(terminal_events.len(), 2);
    assert!(EffectAttemptStarted::matches_event_type(
        &terminal_events[0].event_type()
    ));
    assert!(terminal_events[1]
        .envelope
        .provenance
        .journal
        .journal_group_id
        .as_deref()
        .is_some_and(|group| group.starts_with("effect-escape-controls:v1:")));
    assert!(
        terminal_events.iter().all(|envelope| !matches!(
            &envelope.payload,
            ChainPayload::Execution(ExecutionPayload::EffectRecord(_))
        )),
        "a failed terminal frame exposes no typed invariant terminal"
    );
}

#[tokio::test]
async fn invariant_escape_resume_sequence_preserves_attempt_scoped_identity() {
    invariant_escape_resume_sequence(false).await;
}

#[tokio::test]
async fn breaker_free_invariant_escape_resume_preserves_attempt_scoped_identity() {
    invariant_escape_resume_sequence(true).await;
}

async fn invariant_escape_resume_sequence(breaker_free: bool) {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));

    let first = Arc::new(MemoryJournal::failing_group(
        JournalOwner::stage(stage_id),
        "effect-outcome:v1:",
    ));
    let first_calls = Arc::new(AtomicUsize::new(0));
    let mut first_ctx = invocation_context(first.clone(), parent.clone(), None);
    first_ctx.effect_boundary = Some(Arc::new(InvariantEvidenceBoundary {
        breaker_free,
        include_preterminal: true,
        consults: Arc::new(AtomicUsize::new(0)),
    }));
    let mut first_run = EffectsCore::new(first_ctx);
    assert!(matches!(
        first_run
            .perform(InvariantAffineEffect {
                binding: bound(),
                calls: first_calls.clone(),
            })
            .await,
        Err(EffectError::Journal(_))
    ));
    let cursor = cursor_started_in(&first);
    let first_history = archive_current_cursor(&first, &cursor).await;

    let second = Arc::new(MemoryJournal::failing_group(
        JournalOwner::stage(stage_id),
        "effect-outcome:v1:",
    ));
    let second_calls = Arc::new(AtomicUsize::new(0));
    let mut second_ctx = invocation_context_with_mode(
        second.clone(),
        parent.clone(),
        Some(first_history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    second_ctx.effect_boundary = Some(Arc::new(InvariantEvidenceBoundary {
        breaker_free,
        include_preterminal: true,
        consults: Arc::new(AtomicUsize::new(0)),
    }));
    let mut second_run = EffectsCore::new(second_ctx);
    assert!(matches!(
        second_run
            .perform(InvariantAffineEffect {
                binding: bound(),
                calls: second_calls.clone(),
            })
            .await,
        Err(EffectError::Journal(_))
    ));
    let second_history = archive_current_cursor(&second, &cursor).await;

    let terminal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let terminal_calls = Arc::new(AtomicUsize::new(0));
    let terminal_consults = Arc::new(AtomicUsize::new(0));
    let mut terminal_ctx = invocation_context_with_mode(
        terminal.clone(),
        parent.clone(),
        Some(second_history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    terminal_ctx.effect_boundary = Some(Arc::new(InvariantEvidenceBoundary {
        breaker_free,
        include_preterminal: false,
        consults: terminal_consults.clone(),
    }));
    let mut terminal_run = EffectsCore::new(terminal_ctx);
    let terminal_error = terminal_run
        .perform(InvariantAffineEffect {
            binding: bound(),
            calls: terminal_calls.clone(),
        })
        .await
        .expect_err("the successful terminal retains the typed invariant failure");
    assert!(matches!(
        terminal_error,
        EffectError::EffectTargetInvariantViolation { .. }
    ));

    assert_eq!(first_calls.load(Ordering::SeqCst), 1);
    assert_eq!(second_calls.load(Ordering::SeqCst), 1);
    assert_eq!(terminal_calls.load(Ordering::SeqCst), 1);
    assert_eq!(terminal_consults.load(Ordering::SeqCst), 1);

    let terminal_history = archive_current_cursor(&terminal, &cursor).await;
    let selected = terminal_history.cursor_history(&cursor);
    assert_eq!(
        selected
            .attempts
            .iter()
            .map(|started| started.attempt.get())
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let escape_attempts = selected
        .escape_control_batches
        .keys()
        .map(|attempt| attempt.get())
        .collect::<Vec<_>>();
    assert_eq!(escape_attempts, vec![1, 2]);
    for attempt in [1_u32, 2] {
        let expected = effect_escape_controls_group_id(&cursor, EffectAttemptOrdinal::new(attempt));
        assert!(terminal.events().iter().any(|envelope| {
            envelope
                .envelope
                .provenance
                .journal
                .journal_group_id
                .as_deref()
                == Some(expected.as_str())
        }));
    }
    assert_eq!(
        selected.terminal_attempt,
        Some(Some(EffectAttemptOrdinal::new(3)))
    );

    let archived_history = selected.clone();
    let archived_control_ids = archived_history
        .escape_control_batches
        .values()
        .flatten()
        .chain(
            archived_history
                .terminal_group_events
                .iter()
                .filter(|event| !event.consumes_data_credit()),
        )
        .map(|event| event.id)
        .collect::<Vec<_>>();
    assert!(!archived_control_ids.is_empty());
    let replay_history = Arc::new(
        EffectHistory::from_cursor_history_for_test(
            cursor.recorded_flow_id.clone(),
            cursor.clone(),
            archived_history,
        )
        .expect("archived cursor history remains valid replay evidence"),
    );

    if breaker_free {
        assert!(
            terminal.events().iter().all(|event| !matches!(
                event.payload,
                ChainPayload::Execution(ExecutionPayload::CircuitBreaker(_))
            )),
            "breaker-free invariant settlement must not fabricate health evidence"
        );
    }
    let replay = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let replay_calls = Arc::new(AtomicUsize::new(0));
    let replay_consults = Arc::new(AtomicUsize::new(0));
    let mut replay_ctx = invocation_context_with_mode(
        replay.clone(),
        parent,
        Some(replay_history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
    );
    replay_ctx.effect_boundary = Some(Arc::new(InvariantEvidenceBoundary {
        breaker_free,
        include_preterminal: true,
        consults: replay_consults.clone(),
    }));
    let mut replay_run = EffectsCore::new(replay_ctx);
    let replay_error = replay_run
        .perform(InvariantAffineEffect {
            binding: bound(),
            calls: replay_calls.clone(),
        })
        .await
        .expect_err("strict replay returns the archived failure");
    assert!(matches!(replay_error, EffectError::RecordedFailure { .. }));
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
    assert_eq!(replay_consults.load(Ordering::SeqCst), 0);
    let replayed_controls = replay
        .events()
        .into_iter()
        .filter(|envelope| archived_control_ids.contains(&envelope.envelope.provenance.event.id))
        .collect::<Vec<_>>();
    assert_eq!(replayed_controls.len(), archived_control_ids.len());
    assert_eq!(
        comparable_effect_journal(&terminal),
        comparable_effect_journal(&replay),
        "strict replay preserves Start, attempt-scoped escape-batch, and terminal durable identity"
    );
}

#[tokio::test]
async fn recovery_abandonment_names_the_archived_attempt_and_replays_without_a_boundary() {
    let stage_id = StageId::new();
    let parent = parent_envelope(WriterId::from(stage_id));
    let (_, in_doubt_history) = affine_scope_matrix_histories(&parent).await;
    let recovery_parent = parent_envelope(WriterId::from(stage_id));
    assert_ne!(
        parent.envelope.provenance.event.id, recovery_parent.envelope.provenance.event.id,
        "the recovery invocation must not accidentally share the archived input identity"
    );

    let recovery_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let recovery_calls = Arc::new(AtomicUsize::new(0));
    let recovery_consults = Arc::new(AtomicUsize::new(0));
    let recovery_observations = Arc::new(EffectObserverLog::default());
    let mut recovery_ctx = invocation_context_with_mode(
        recovery_journal.clone(),
        recovery_parent.clone(),
        Some(in_doubt_history),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    attach_effect_observer(
        &mut recovery_ctx,
        AffineCountingEffect::EFFECT_TYPE,
        recovery_observations.clone(),
    );
    recovery_ctx.effect_boundary = Some(Arc::new(RecoveryRejectingBoundary {
        consults: recovery_consults.clone(),
    }));
    let mut recovery = EffectsCore::new(recovery_ctx);
    let recovery_error = recovery
        .perform(AffineCountingEffect {
            binding: bound(),
            calls: recovery_calls.clone(),
        })
        .await
        .expect_err("a rejected recovery becomes a typed abandonment");
    assert!(matches!(
        recovery_error,
        EffectError::RecoveryAbandoned {
            last_started_attempt,
            ref failure_source,
            ref code,
            ..
        } if last_started_attempt == EffectAttemptOrdinal::new(1)
            && failure_source.as_str() == "circuit_breaker"
            && code.as_str() == "circuit_open"
    ));
    assert_eq!(recovery_calls.load(Ordering::SeqCst), 0);
    assert_eq!(recovery_consults.load(Ordering::SeqCst), 1);
    assert_eq!(
        *recovery_observations
            .outcomes
            .lock()
            .expect("recovery observer assertion lock"),
        [(
            AffineCountingEffect::EFFECT_TYPE.to_string(),
            EffectObserverOutcome::Failed,
        )],
        "a live recovery abandonment is one failed affine-effect result"
    );

    let recovery_events = recovery_journal.events();
    let starts = recovery_events
        .iter()
        .filter_map(|envelope| EffectAttemptStarted::from_event(&envelope.authored()))
        .collect::<Vec<_>>();
    assert_eq!(
        starts
            .iter()
            .map(|started| started.attempt.get())
            .collect::<Vec<_>>(),
        vec![1],
        "recovery rejection must not author Start(2)"
    );
    let abandonments = recovery_events
        .iter()
        .filter(|envelope| EffectRecoveryAbandoned::matches_event_type(&envelope.event_type()))
        .map(|envelope| {
            EffectRecoveryAbandoned::try_from_event(&envelope.authored())
                .expect("abandonment payload decodes")
        })
        .collect::<Vec<_>>();
    assert_eq!(abandonments.len(), 1);
    assert_eq!(
        abandonments[0].highest_started_attempt,
        EffectAttemptOrdinal::new(1)
    );
    let records = effect_records(&recovery_journal);
    assert_eq!(records.len(), 1);
    assert!(matches!(
        records[0].outcome,
        EffectOutcomePayload::Failed {
            ref error_type,
            ref cause,
            ..
        } if error_type.as_str() == "recovery_abandoned"
            && cause.as_ref().is_some_and(|cause| {
                cause.source.as_str() == "circuit_breaker"
                    && cause.code.as_str() == "circuit_open"
            })
    ));

    let cursor = cursor_started_in(&recovery_journal);
    let settled_history = archive_current_cursor(&recovery_journal, &cursor).await;
    for mode in [EffectRuntimeMode::ReplayStrict, EffectRuntimeMode::Resume] {
        let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
        let replay_calls = Arc::new(AtomicUsize::new(0));
        let replay_observations = Arc::new(EffectObserverLog::default());
        let mut replay_ctx = invocation_context_with_mode(
            replay_journal.clone(),
            recovery_parent.clone(),
            Some(settled_history.clone()),
            mode,
            EffectPortRegistry::new(),
        );
        attach_effect_observer(
            &mut replay_ctx,
            AffineCountingEffect::EFFECT_TYPE,
            replay_observations.clone(),
        );
        replay_ctx.effect_boundary = Some(Arc::new(PanicBoundary));
        let mut replay = EffectsCore::new(replay_ctx);
        let replay_error = replay
            .perform(AffineCountingEffect {
                binding: bound(),
                calls: replay_calls.clone(),
            })
            .await
            .expect_err("abandonment remains the deterministic terminal");
        assert!(matches!(
            replay_error,
            EffectError::RecoveryAbandoned {
                last_started_attempt,
                ..
            } if last_started_attempt == EffectAttemptOrdinal::new(1)
        ));
        assert!(
            replay.authoring_halt_fatal().is_none(),
            "a recorded abandonment replays as handler data (FLOWIP-010t B11)"
        );
        assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
        assert!(
            replay_observations
                .outcomes
                .lock()
                .expect("replay observer assertion lock")
                .is_empty(),
            "replaying an archived abandonment must not dispatch an observer"
        );
        assert_eq!(
            comparable_effect_journal(&recovery_journal),
            comparable_effect_journal(&replay_journal),
            "strict replay and resume-of-resume reproduce the abandonment byte-for-byte"
        );
    }
}

#[tokio::test]
async fn affine_boundary_abort_notifies_effect_observer_once() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let effect_calls = Arc::new(AtomicUsize::new(0));
    let observations = Arc::new(EffectObserverLog::default());
    let mut ctx = invocation_context(journal, parent_envelope(WriterId::from(stage_id)), None);
    attach_effect_observer(
        &mut ctx,
        AffineCountingEffect::EFFECT_TYPE,
        observations.clone(),
    );
    ctx.effect_boundary = Some(Arc::new(AbortingBoundary));
    let mut effects = EffectsCore::new(ctx);

    let result = effects
        .perform(AffineCountingEffect {
            binding: bound(),
            calls: effect_calls.clone(),
        })
        .await;

    assert!(matches!(result, Err(EffectError::BoundaryRejected { .. })));
    assert_eq!(effect_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        *observations
            .outcomes
            .lock()
            .expect("affine observer assertion lock"),
        [(
            AffineCountingEffect::EFFECT_TYPE.to_string(),
            EffectObserverOutcome::Failed,
        )]
    );
}

#[tokio::test]
async fn boundary_abort_records_failure_with_cause_and_replays_deterministically() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let live_calls = Arc::new(AtomicUsize::new(0));
    let mut live_ctx = invocation_context(
        live_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    live_ctx.effect_boundary = Some(Arc::new(AbortingBoundary));
    let mut live = EffectsCore::new(live_ctx);

    let live_err = live
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "guarded",
            calls: live_calls.clone(),
        })
        .await
        .expect_err("boundary abort should fail the perform");

    match &live_err {
        EffectError::BoundaryRejected {
            rejected_by, code, ..
        } => {
            assert_eq!(rejected_by.as_str(), "circuit_breaker");
            assert_eq!(code.as_str(), "circuit_open");
        }
        other => panic!("expected BoundaryRejected, got {other:?}"),
    }
    assert_eq!(
        live_calls.load(Ordering::SeqCst),
        0,
        "boundary abort must prevent effect execution"
    );

    let live_records = effect_records(&live_journal);
    assert_eq!(
        live_records.len(),
        1,
        "boundary abort must record a failure under the effect cursor"
    );
    match &live_records[0].outcome {
        EffectOutcomePayload::Failed { cause, retry, .. } => {
            let cause = cause
                .as_ref()
                .expect("recorded failure must carry the cause");
            assert_eq!(cause.source, "circuit_breaker");
            assert_eq!(cause.code, "circuit_open");
            assert!(retry.is_retryable());
        }
        other => panic!("expected Failed outcome, got {other:?}"),
    }

    // Strict replay: same deterministic error, no MissingRecordedEffect, no
    // boundary consultation, zero executions.
    let replay_history = Arc::new(
        EffectHistory::from_records("replay_archive_flow".to_string(), live_records.clone())
            .expect("history from live records"),
    );
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let replay_calls = Arc::new(AtomicUsize::new(0));
    let mut replay = EffectsCore::new(invocation_context(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(replay_history),
    ));

    let replay_err = replay
        .perform(CountingEffect {
            binding: bound(),
            value: 1,
            label: "guarded",
            calls: replay_calls.clone(),
        })
        .await
        .expect_err("strict replay should return the recorded rejection");

    match &replay_err {
        EffectError::RecordedFailure { cause, .. } => {
            let cause = cause
                .as_ref()
                .expect("replayed failure must carry the cause");
            assert_eq!(cause.source, "circuit_breaker");
            assert_eq!(cause.code, "circuit_open");
        }
        other => panic!("expected RecordedFailure on replay, got {other:?}"),
    }
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
    assert_eq!(effect_records(&replay_journal), live_records);
}

// ---------------------------------------------------------------------------
// FLOWIP-120c G10: the missing idempotency-key check sits above the
// effect-history lookup and the boundary consult, so live and replay
// recompute the same deterministic error and admission is never charged.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct KeylessEffect {
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for KeylessEffect {
    const EFFECT_TYPE: &'static str = "test.keyless";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceKeyed;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        "keyless"
    }

    fn canonical_input(&self) -> Value {
        json!({ "kind": "keyless" })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CountingOutput { value: 1 })
    }
}

#[derive(Clone, Debug)]
struct KeyedEffect {
    key: IdempotencyKey,
    seen_keys: Arc<Mutex<Vec<IdempotencyKey>>>,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for KeyedEffect {
    const EFFECT_TYPE: &'static str = "test.keyed";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceKeyed;
    type BindingMode = Named<FixtureEvidence>;

    type Outcome = CountingOutput;
    type OutcomeSemantics = crate::effects::DomainFacts;

    fn label(&self) -> &str {
        "keyed"
    }

    fn canonical_input(&self) -> Value {
        json!({ "key": self.key.0 })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        self.seen_keys
            .lock()
            .expect("seen keys lock poisoned")
            .push(self.key.clone());
        Ok(CountingOutput { value: 1 })
    }

    fn idempotency_key(&self) -> Option<IdempotencyKey> {
        Some(self.key.clone())
    }
}

struct CountingBoundary {
    consults: Arc<AtomicUsize>,
}

struct TwoPreparedCallsBoundary;

#[async_trait]
impl EffectBoundary for TwoPreparedCallsBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        if let Err(error) = operation.prepare().execute().await {
            eprintln!("the first prepared call failed: {error}");
        }
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.prepare().execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.execute().await.into_report(Vec::new())
    }
}

#[derive(Clone, Debug)]
struct AlternatingOutcomeEffect {
    first_succeeds: bool,
    calls: Arc<AtomicUsize>,
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for AlternatingOutcomeEffect {
    const EFFECT_TYPE: &'static str = "test.alternating_outcome";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceIdempotent;
    type BindingMode = Named<FixtureEvidence>;
    type Outcome = u64;
    type OutcomeSemantics = RecordedReply;

    fn label(&self) -> &str {
        "alternating outcome"
    }

    fn canonical_input(&self) -> Value {
        json!({ "first_succeeds": self.first_succeeds })
    }

    async fn execute(&self, _ctx: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if (attempt == 1) == self.first_succeeds {
            Ok(attempt as u64)
        } else {
            Err(EffectError::Execution(format!("attempt {attempt} failed")))
        }
    }
}

#[tokio::test]
async fn sequential_prepared_calls_record_only_the_last_physical_outcome() {
    for first_succeeds in [true, false] {
        let stage = StageId::new();
        let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
        let calls = Arc::new(AtomicUsize::new(0));
        let mut ctx = invocation_context(journal.clone(), parent_envelope(stage.into()), None);
        ctx.effect_boundary = Some(Arc::new(TwoPreparedCallsBoundary));
        stage_mut(&mut ctx)
            .effect_declarations
            .push(EffectDeclaration::named(&fixtures().alternating_outcome));

        let result = EffectsCore::new(ctx)
            .perform(AlternatingOutcomeEffect {
                binding: bound(),
                first_succeeds,
                calls: calls.clone(),
            })
            .await;

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let events = journal.events();
        assert_eq!(events.len(), 1, "only the terminal attempt is journalled");
        let records = effect_records(&journal);
        assert_eq!(records.len(), 1);
        if first_succeeds {
            assert!(
                matches!(result, Err(EffectError::Execution(message)) if message == "attempt 2 failed")
            );
            assert_eq!(events[0].event_type(), "effect.execution_failed");
            assert_eq!(
                records[0].observation,
                EffectObservation::returned_failure()
            );
            assert!(matches!(
                &records[0].outcome,
                EffectOutcomePayload::Failed { error_message, .. } if error_message.contains("attempt 2 failed")
            ));
        } else {
            assert_eq!(result.unwrap(), 2);
            assert_eq!(events[0].event_type(), "effect.execution_succeeded");
            assert_eq!(
                records[0].observation,
                EffectObservation::returned_success()
            );
            assert!(matches!(
                &records[0].outcome,
                EffectOutcomePayload::Succeeded { output } if output == &json!(2)
            ));
        }
    }
}

struct ExecuteThenRefuseBoundary;

#[async_trait]
impl EffectBoundary for ExecuteThenRefuseBoundary {
    fn supports_sink_groups(&self) -> bool {
        true
    }

    async fn around_repeatable_effect(
        &self,
        identity: &EffectIdentity,
        event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        assert!(operation.execute().await.is_err(), "the effect fails");
        AbortingBoundary
            .around_repeatable_effect(identity, event, operation)
            .await
    }
    async fn around_single_use_effect(
        &self,
        identity: &EffectIdentity,
        event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        AbortingBoundary
            .around_single_use_effect(identity, event, operation)
            .await
    }
}

#[tokio::test]
async fn refusal_after_failed_execution_preserves_the_observed_failure() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = invocation_context(journal.clone(), parent_envelope(stage.into()), None);
    ctx.effect_boundary = Some(Arc::new(ExecuteThenRefuseBoundary));
    let error = EffectsCore::new(ctx)
        .perform(FailingEffect {
            binding: bound(),
            label: "late refusal",
            calls: calls.clone(),
        })
        .await
        .unwrap_err();
    assert!(matches!(error, EffectError::Execution(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].observation,
        EffectObservation::returned_failure()
    );
    assert_eq!(journal.events()[0].event_type(), "effect.execution_failed");
}

#[derive(Clone, Debug, serde::Deserialize)]
struct UnserializableReply;

impl serde::Serialize for UnserializableReply {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("local encoding failed"))
    }
}

#[derive(Clone, Debug)]
struct PreparationFailureEffect {
    binding: EffectBindingUse<Self>,
}

#[async_trait]
impl Effect for PreparationFailureEffect {
    const EFFECT_TYPE: &'static str = "test.preparation_failure";
    const SCHEMA_VERSION: u32 = 1;
    const GUARANTEE: EffectGuarantee = EffectGuarantee::ExactlyOnceIdempotent;
    type BindingMode = Named<FixtureEvidence>;
    type Outcome = UnserializableReply;
    type OutcomeSemantics = crate::effects::RecordedReply;
    fn label(&self) -> &str {
        "prepare"
    }
    fn canonical_input(&self) -> Value {
        json!({})
    }
    async fn execute(&self, _: &mut EffectContext) -> Result<Self::Outcome, EffectError> {
        Ok(UnserializableReply)
    }
}

#[tokio::test]
async fn local_preparation_failure_is_distinct_and_capture_failure_has_no_terminal() {
    for guarded in [false, true] {
        let stage = StageId::new();
        let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
        let mut ctx = invocation_context(journal.clone(), parent_envelope(stage.into()), None);
        stage_mut(&mut ctx)
            .effect_declarations
            .push(EffectDeclaration::named(&fixtures().preparation_failure));
        if guarded {
            ctx.effect_boundary = Some(Arc::new(CountingBoundary {
                consults: Arc::new(AtomicUsize::new(0)),
            }));
        }
        let mut effects = EffectsCore::new(ctx);
        assert!(effects
            .capture("bad capture", UnserializableReply)
            .await
            .is_err());
        assert!(journal.events().is_empty());
        assert!(effects
            .perform(PreparationFailureEffect { binding: bound() })
            .await
            .is_err());
        let record = &effect_records(&journal)[0];
        assert_eq!(
            record.observation,
            EffectObservation::OutcomePreparationFailed {}
        );
        assert!(matches!(
            record.outcome,
            EffectOutcomePayload::Failed { .. }
        ));
        let events = journal.events();
        assert_eq!(events[0].event_type(), "effect.outcome_preparation_failed");
        assert!(matches!(
            events[0].envelope.provenance.event.processing.status,
            ProcessingStatus::Success
        ));
    }
}

#[tokio::test]
async fn guarded_missing_transactional_settlement_records_uncertainty() {
    let stage = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage)));
    let calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: calls.clone(),
        commit: false,
    }));
    let mut ctx = transactional_invocation_context_with_mode(
        journal.clone(),
        parent_envelope(stage.into()),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    );
    ctx.effect_boundary = Some(Arc::new(CountingBoundary {
        consults: Arc::new(AtomicUsize::new(0)),
    }));
    assert!(EffectsCore::new(ctx)
        .call_request(TransactionalCounting { value: 7 })
        .await
        .is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].observation,
        EffectObservation::ExecutionUnresolved {
            reason: EffectUnresolvedReason::MissingTransactionalSettlement {
                port_return: EffectPortReturn::Succeeded
            },
            external_completion: ExternalCompletion::Unknown,
        }
    );
    assert_eq!(
        journal.events()[0].event_type(),
        "effect.execution_unresolved"
    );
}

#[async_trait]
impl EffectBoundary for CountingBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        self.consults.fetch_add(1, Ordering::SeqCst);
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        self.consults.fetch_add(1, Ordering::SeqCst);
        operation.execute().await.into_report(Vec::new())
    }
}

/// Deliberately violates the boundary contract: it executes the supplied
/// transaction, discards that receipt, then returns an abort report minted by
/// another operation. The runtime must preserve the committed outcome.
struct ExecutedThenForeignAbortBoundary;

#[async_trait]
impl EffectBoundary for ExecutedThenForeignAbortBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        operation.execute().await;
        SingleUseEffectOperation::new(|| async { Ok(Vec::new()) }).abort(
            EffectAbortReason {
                cause: EffectFailureCause {
                    source: "foreign_boundary_report".into(),
                    code: "foreign_abort".into(),
                },
                message: "abort report belongs to another operation".to_string(),
                retry: RetryDisposition::NotRetryable,
            },
            vec![event.clone()],
        )
    }
}

/// Deliberately drops the supplied transaction and returns an execution
/// receipt minted by another operation. With no settled supplied operation,
/// the runtime must fail closed and journal the provenance violation.
struct ForeignExecutionBoundary {
    foreign_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl EffectBoundary for ForeignExecutionBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        drop(operation);
        let calls = self.foreign_calls.clone();
        SingleUseEffectOperation::new(move || async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        })
        .execute()
        .await
        .into_report(vec![event.clone()])
    }
}

struct ThreeCallBoundary {
    consults: Arc<AtomicUsize>,
}

#[async_trait]
impl EffectBoundary for ThreeCallBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        self.consults.fetch_add(1, Ordering::SeqCst);
        operation.execute().await.expect("first physical call");
        operation.execute().await.expect("second physical call");
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        self.consults.fetch_add(1, Ordering::SeqCst);
        operation.execute().await.into_report(Vec::new())
    }
}

struct KeyCheckingThreeCallBoundary {
    expected_key: IdempotencyKey,
}

#[async_trait]
impl EffectBoundary for KeyCheckingThreeCallBoundary {
    async fn around_repeatable_effect(
        &self,
        identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        assert_eq!(
            identity.first.idempotency_key.as_ref(),
            Some(&self.expected_key)
        );
        operation.execute().await.expect("first physical call");
        operation.execute().await.expect("second physical call");
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        assert_eq!(
            identity.first.idempotency_key.as_ref(),
            Some(&self.expected_key)
        );
        operation.execute().await.into_report(Vec::new())
    }
}

#[tokio::test]
async fn runtime_enters_the_boundary_once_and_commits_only_the_terminal_call() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let consults = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    ctx.effect_boundary = Some(Arc::new(ThreeCallBoundary {
        consults: consults.clone(),
    }));
    let mut effects = EffectsCore::new(ctx);

    let outcome = effects
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "three physical calls",
            calls: calls.clone(),
        })
        .await
        .expect("terminal physical call should succeed");

    assert_eq!(outcome, CountingOutput { value: 42 });
    assert_eq!(consults.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        effect_records(&journal).len(),
        1,
        "intermediate physical calls must not commit effect records"
    );
}

#[tokio::test]
async fn repeated_physical_calls_preserve_the_invocations_idempotency_key() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let key = IdempotencyKey("stable-key".to_string());
    let seen_keys = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = invocation_context(journal, parent_envelope(WriterId::from(stage_id)), None);
    ctx.effect_boundary = Some(Arc::new(KeyCheckingThreeCallBoundary {
        expected_key: key.clone(),
    }));
    let mut effects = EffectsCore::new(ctx);

    effects
        .perform(KeyedEffect {
            binding: bound(),
            key: key.clone(),
            seen_keys: seen_keys.clone(),
        })
        .await
        .expect("terminal physical call should succeed");

    assert_eq!(
        *seen_keys.lock().expect("seen keys lock poisoned"),
        vec![key; 3]
    );
}

#[tokio::test]
async fn missing_idempotency_key_is_unrecorded_and_unadmitted() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let consults = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = invocation_context(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    );
    ctx.effect_boundary = Some(Arc::new(CountingBoundary {
        consults: consults.clone(),
    }));
    let mut effects = EffectsCore::new(ctx);

    let err = effects
        .perform(KeylessEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect_err("missing key must fail before execution");

    assert!(matches!(err, EffectError::MissingIdempotencyKey { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        consults.load(Ordering::SeqCst),
        0,
        "boundary admission must never be charged for a doomed call"
    );
    assert!(
        effect_records(&journal).is_empty(),
        "a deterministic validation error records nothing under the cursor"
    );
}

#[tokio::test]
async fn missing_idempotency_key_replays_as_same_error() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let history = Arc::new(
        EffectHistory::from_records("archived_flow".to_string(), Vec::new())
            .expect("empty history should index"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
    ));

    let err = effects
        .perform(KeylessEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect_err("strict replay must recompute the live validation error");

    assert!(
        matches!(err, EffectError::MissingIdempotencyKey { .. }),
        "replay must reproduce MissingIdempotencyKey, not MissingRecordedEffect, got {err:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(effect_records(&journal).is_empty());
}

#[tokio::test]
async fn stale_recorded_effect_fails_loud_when_key_dropped() {
    // Documented G10 caveat: an archive recorded before a code change that
    // later dropped the idempotency key fails loud at the check instead of
    // reading the old record, consistent with descriptor-hash fail-loud.
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let record = EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: EffectCursor::new("archived_flow", "effect_stage", 1, 0),
        descriptor_hash: "hash".into(),
        descriptor: EffectDescriptor::new(
            KeylessEffect::EFFECT_TYPE,
            "keyless",
            KeylessEffect::SCHEMA_VERSION,
            "test-v1",
            "input",
        ),
        outcome: EffectOutcomePayload::Succeeded {
            output: json!({ "value": 10 }),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    };
    let history = Arc::new(
        EffectHistory::from_records("archived_flow".to_string(), vec![record])
            .expect("history should index"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
    ));

    let err = effects
        .perform(KeylessEffect {
            binding: bound(),
            calls: calls.clone(),
        })
        .await
        .expect_err("the dropped key fails loud even with a record at the cursor");

    assert!(matches!(err, EffectError::MissingIdempotencyKey { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

// ---------------------------------------------------------------------------
// FLOWIP-120c H5: transactional effects route through the boundary for
// admission and observation; rejections record under the effect cursor.
// ---------------------------------------------------------------------------

/// Aborts transactional effects only, keyed off the seam's effect identity
/// (FLOWIP-120c gap G3: the boundary can tell which effect it guards).
struct TransactionalOnlyAbortBoundary;

#[async_trait]
impl EffectBoundary for TransactionalOnlyAbortBoundary {
    async fn around_repeatable_effect(
        &self,
        _identity: &EffectIdentity,
        _event: &ChainEvent,
        mut operation: RepeatableEffectOperation,
    ) -> EffectBoundaryReport {
        EffectBoundaryReport {
            outcome: EffectBoundaryOutcome::Executed(operation.execute().await),
            control_events: Vec::new(),
        }
    }

    async fn around_single_use_effect(
        &self,
        identity: &EffectIdentity,
        _event: &ChainEvent,
        operation: SingleUseEffectOperation,
    ) -> SingleUseEffectBoundaryReport {
        assert!(matches!(
            identity.guarantee,
            EffectGuarantee::ExactlyOnceTransactional
        ));
        operation.abort(
            EffectAbortReason {
                cause: EffectFailureCause {
                    source: "circuit_breaker".into(),
                    code: "circuit_open".into(),
                },
                message: "circuit breaker rejected transactional effect".to_string(),
                retry: RetryDisposition::Retryable,
            },
            Vec::new(),
        )
    }
}

#[tokio::test]
async fn transactional_boundary_executes_and_commits_the_single_use_operation_once() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let transactional_calls = Arc::new(AtomicUsize::new(0));
    let boundary_consults = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: transactional_calls.clone(),
        commit: true,
    }));
    let mut ctx = transactional_invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    );
    ctx.effect_boundary = Some(Arc::new(CountingBoundary {
        consults: boundary_consults.clone(),
    }));
    let mut effects = EffectsCore::new(ctx);

    let output = effects
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect("single-use boundary execution should commit");

    assert_eq!(output, CountingOutput { value: 1_007 });
    assert_eq!(boundary_consults.load(Ordering::SeqCst), 1);
    assert_eq!(transactional_calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    assert!(matches!(
        records[0].outcome,
        EffectOutcomePayload::SucceededFact { .. }
    ));
}

#[tokio::test]
async fn transactional_boundary_committed_failure_overrides_port_return_and_replays() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let port_calls = Arc::new(AtomicUsize::new(0));
    let live_boundary_consults = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(CommittedFailureTransactionalPort {
        calls: port_calls.clone(),
    }));
    let mut live_ctx = transactional_invocation_context_with_mode(
        live_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    );
    live_ctx.effect_boundary = Some(Arc::new(CountingBoundary {
        consults: live_boundary_consults.clone(),
    }));
    let mut live = EffectsCore::new(live_ctx);

    let live_err = live
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("the committed failure must override the port's success return");

    assert!(matches!(live_err, EffectError::RecordedFailure { .. }));
    assert_eq!(port_calls.load(Ordering::SeqCst), 1);
    assert_eq!(live_boundary_consults.load(Ordering::SeqCst), 1);
    let records = effect_records(&live_journal);
    assert_eq!(records.len(), 1);
    assert!(matches!(
        records[0].outcome,
        EffectOutcomePayload::Failed { .. }
    ));

    let history = Arc::new(
        EffectHistory::from_records(
            records[0].cursor.recorded_flow_id.as_str().to_string(),
            records,
        )
        .expect("committed transactional failure indexes"),
    );
    let replay_boundary_consults = Arc::new(AtomicUsize::new(0));
    let mut replay_ctx = transactional_invocation_context_with_mode(
        Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id))),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
        &ledger,
    );
    replay_ctx.effect_boundary = Some(Arc::new(CountingBoundary {
        consults: replay_boundary_consults.clone(),
    }));
    let mut replay = EffectsCore::new(replay_ctx);

    let replay_err = replay
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("strict replay must return the recorded committed failure");

    assert!(matches!(replay_err, EffectError::RecordedFailure { .. }));
    assert_eq!(port_calls.load(Ordering::SeqCst), 1);
    assert_eq!(replay_boundary_consults.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn transactional_boundary_foreign_abort_cannot_reclassify_a_committed_operation() {
    let stage_id = StageId::new();
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let transactional_calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: transactional_calls.clone(),
        commit: true,
    }));
    let mut ctx = transactional_invocation_context_with_mode(
        journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    );
    ctx.effect_boundary = Some(Arc::new(ExecutedThenForeignAbortBoundary));
    let mut effects = EffectsCore::new(ctx);

    let output = effects
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect("the supplied operation's committed outcome must remain terminal");

    assert_eq!(output, CountingOutput { value: 1_007 });
    assert_eq!(transactional_calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&journal);
    assert_eq!(records.len(), 1);
    assert!(matches!(
        records[0].outcome,
        EffectOutcomePayload::SucceededFact { .. }
    ));
}

#[tokio::test]
async fn transactional_boundary_foreign_execution_fails_closed_and_replays() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let transactional_calls = Arc::new(AtomicUsize::new(0));
    let foreign_calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: transactional_calls.clone(),
        commit: true,
    }));
    let mut live_ctx = transactional_invocation_context_with_mode(
        live_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    );
    live_ctx.effect_boundary = Some(Arc::new(ForeignExecutionBoundary {
        foreign_calls: foreign_calls.clone(),
    }));
    let mut live = EffectsCore::new(live_ctx);

    let live_err = live
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("a foreign execution report must fail closed");

    assert!(matches!(live_err, EffectError::EffectProvenanceMismatch(_)));
    assert_eq!(transactional_calls.load(Ordering::SeqCst), 0);
    assert_eq!(foreign_calls.load(Ordering::SeqCst), 1);
    let records = effect_records(&live_journal);
    assert_eq!(records.len(), 1);
    assert!(matches!(
        records[0].outcome,
        EffectOutcomePayload::Failed { .. }
    ));

    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let history = Arc::new(
        EffectHistory::from_records(
            records[0].cursor.recorded_flow_id.as_str().to_string(),
            records,
        )
        .expect("recorded provenance failure indexes"),
    );
    let mut replay = EffectsCore::new(transactional_invocation_context_with_mode(
        replay_journal,
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
        &ledger,
    ));

    let replay_err = replay
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("strict replay returns the recorded provenance failure");
    assert!(matches!(replay_err, EffectError::RecordedFailure { .. }));
    assert_eq!(foreign_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn transactional_boundary_abort_records_failure_and_replays() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let transactional_calls = Arc::new(AtomicUsize::new(0));
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: transactional_calls.clone(),
        commit: true,
    }));
    let mut live_ctx = transactional_invocation_context_with_mode(
        live_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
        EffectRuntimeMode::Live,
        EffectPortRegistry::new(),
        &ledger,
    );
    live_ctx.effect_boundary = Some(Arc::new(AbortingBoundary));
    let mut live = EffectsCore::new(live_ctx);

    let live_err = live
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("boundary abort must reject the transactional effect");

    assert!(matches!(live_err, EffectError::BoundaryRejected { .. }));
    assert_eq!(
        transactional_calls.load(Ordering::SeqCst),
        0,
        "admission runs before execute_and_commit (H5)"
    );
    let records = effect_records(&live_journal);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].cursor.effect_ordinal, 0);
    assert!(matches!(
        records[0].outcome,
        EffectOutcomePayload::Failed { .. }
    ));

    // Strict replay reproduces the recorded rejection without consulting the
    // port or the boundary.
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let history = Arc::new(
        EffectHistory::from_records(
            records[0].cursor.recorded_flow_id.as_str().to_string(),
            records,
        )
        .expect("recorded rejection indexes"),
    );
    let mut replay = EffectsCore::new(transactional_invocation_context_with_mode(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(history),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
        &ledger,
    ));

    let replay_err = replay
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("strict replay returns the recorded rejection");

    assert!(
        matches!(&replay_err, EffectError::RecordedFailure { .. }),
        "expected RecordedFailure, got {replay_err:?}"
    );
}

#[tokio::test]
async fn transactional_boundary_abort_restores_output_ordinal() {
    // An aborted transactional effect reserves an output ordinal the abort
    // never consumes (failure records key off the cursor). The reservation
    // must roll back, or facts authored after it would carry a different
    // deterministic identity live than under replay reconstruction.
    let stage_id = StageId::new();
    let writer_id = WriterId::from(stage_id);
    let flow_id = FlowId::new();
    let parent = parent_envelope(writer_id);
    let ledger = transactional_ledger(Arc::new(TransactionalCountingPort {
        calls: Arc::new(AtomicUsize::new(0)),
        commit: true,
    }));
    let transactional = transactional_declaration(&ledger);

    let make_ctx = |journal: Arc<MemoryJournal<ChainEvent>>,
                    boundary: Option<Arc<dyn EffectBoundary>>,
                    ports: EffectPortRegistry| {
        let current_run_history = CurrentRunHistory::new(journal.clone());
        EffectInvocationContext {
            stage: Arc::new(StageConstants {
                flow_id,
                stage_id,
                stage_key: "effect_stage".to_string(),
                writer_id,
                stage_logic_version: "test-v1".to_string(),
                data_journal: journal,
                flow_context: None,
                observers: None,
                instrumentation: None,
                heartbeat_state: None,
                effect_history: None,
                current_run_history,
                runtime_execution: crate::execution::RuntimeExecution::new(
                    crate::execution::RuntimeMode::Live,
                    None,
                ),
                effect_ports: fixtures().registry.merged_with(&ports),
                effect_declarations: vec![
                    EffectDeclaration::named(&fixtures().counting),
                    transactional.clone(),
                ],
                output_contract: OutcomeContract::empty(),
                backpressure_readers: Vec::new(),
                lineage: LineagePolicy::default(),
                catch_up: None,
            }),
            input_seq: StageInputPosition(1),
            parent: parent.clone().into(),
            backpressure_writer: BackpressureWriter::disabled(),
            emit_enabled: false,
            effect_boundary: boundary,
        }
    };

    // Run A: aborted transactional effect, then a counting effect.
    let journal_a = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let ports_a = EffectPortRegistry::collect_from_declarations([&transactional]).unwrap();
    let mut effects_a = EffectsCore::new(make_ctx(
        journal_a.clone(),
        Some(Arc::new(TransactionalOnlyAbortBoundary)),
        ports_a,
    ));
    effects_a
        .call_request(TransactionalCounting { value: 7 })
        .await
        .expect_err("boundary aborts the transactional effect");
    effects_a
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "same",
            calls: Arc::new(AtomicUsize::new(0)),
        })
        .await
        .expect("counting effect succeeds after the abort");

    // Run B: only the counting effect, same identity coordinates.
    let journal_b = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut effects_b =
        EffectsCore::new(make_ctx(journal_b.clone(), None, EffectPortRegistry::new()));
    effects_b
        .perform(CountingEffect {
            binding: bound(),
            value: 41,
            label: "same",
            calls: Arc::new(AtomicUsize::new(0)),
        })
        .await
        .expect("counting effect succeeds");

    let fact_id = |journal: &MemoryJournal<ChainEvent>| {
        journal
            .events()
            .into_iter()
            .map(|envelope| envelope.authored())
            .find(|event| event.event_type().starts_with("test.counting_output"))
            .expect("counting fact recorded")
            .id
    };
    assert_eq!(
        fact_id(&journal_a),
        fact_id(&journal_b),
        "an aborted transactional effect must not shift the output ordinals of later facts"
    );
}

fn archived_counting_record(input_seq: u64) -> EffectRecord {
    EffectRecord {
        observation:
            obzenflow_core::event::payloads::effect_payload::EffectObservation::returned_success(),
        cursor: EffectCursor::new("archived_flow", "effect_stage", input_seq, 0_u32),
        descriptor_hash: EffectDescriptorHash::new("archived-descriptor"),
        descriptor: EffectDescriptor::new(
            CountingEffect::EFFECT_TYPE,
            "archived",
            CountingEffect::SCHEMA_VERSION,
            "test-v1",
            "archived-input",
        ),
        outcome: EffectOutcomePayload::Succeeded {
            output: json!({ "value": input_seq }),
        },
        origin: None,
        call: CallKind::Command,
        request: None,
    }
}

fn resumed_context(
    journal: Arc<MemoryJournal<ChainEvent>>,
    history: EffectHistory,
    input_seq: u64,
) -> EffectInvocationContext {
    let mut ctx = invocation_context_with_mode(
        journal,
        recorded_parent(),
        Some(Arc::new(history)),
        EffectRuntimeMode::Resume,
        EffectPortRegistry::new(),
    );
    ctx.input_seq = StageInputPosition(input_seq);
    ctx.emit_enabled = true;
    ctx
}

fn recorded_parent() -> JournalRecord<ChainPayload> {
    let mut event = ChainEventFactory::data_event(
        WriterId::from(StageId::new()),
        "test.input",
        std::num::NonZeroU32::MIN,
        json!({"id": 1}),
    );
    event.replay_context = Some(obzenflow_core::event::provenance::ReplayContext {
        original_event_id: EventId::new(),
        original_flow_id: "archived_flow".to_string(),
        original_stage_id: StageId::new(),
    });
    crate::testing::causal_fixture::committed_input(JournalWriterId::new(), event)
}

fn counting(calls: &Arc<AtomicUsize>) -> CountingEffect {
    CountingEffect {
        value: 1,
        label: "same",
        calls: calls.clone(),
        binding: bound(),
    }
}

fn recorded_fact_id(ordinal: u32) -> EventId {
    deterministic_payload_event_id(
        "archived_flow",
        "effect_stage",
        StageInputPosition(1),
        ordinal,
        &CountingOutput::descriptor(),
    )
}

fn markers(journal: &MemoryJournal<ChainEvent>) -> Vec<obzenflow_core::ReaderGeneration> {
    journal
        .events()
        .iter()
        .filter_map(|envelope| match &envelope.payload {
            ChainPayload::FlowControl(
                obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::CatchUpComplete {
                    generation, ..
                },
            ) => Some(*generation),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_resume_refuses_an_effect_its_archive_lacks_before_the_archive_ends() {
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let history = EffectHistory::from_records("archived_flow", vec![archived_counting_record(1)])
        .expect("history indexes");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(resumed_context(journal.clone(), history, 2));
    effects
        .perform(counting(&calls))
        .await
        .expect_err("an action the archive lacks refuses while archived actions remain");
    let fatal = effects.authoring_halt_fatal().expect("the refusal latches");
    assert_eq!(
        fatal.reason,
        obzenflow_core::event::StageFatalReason::MissingRecordedEffect
    );
    assert_eq!(
        fatal.detail,
        "stage 'effect_stage' would perform Counting at input 2, but its recording's next \
         action is a Counting effect"
    );
    let departure = fatal.departure.expect("the departure names both actions");
    assert!(matches!(
        departure.offered,
        Some(obzenflow_core::event::DepartureAction::Effect { .. })
    ));
    assert!(matches!(
        departure.expected,
        obzenflow_core::event::DepartureAction::Effect { .. }
    ));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "no call before the refusal"
    );
    assert!(journal.events().is_empty(), "no row before the refusal");
}

#[tokio::test]
async fn a_resume_refuses_an_action_that_skips_an_archived_one() {
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let history = EffectHistory::from_records(
        "archived_flow",
        vec![archived_counting_record(1), archived_counting_record(2)],
    )
    .expect("history indexes");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut effects = EffectsCore::new(resumed_context(journal.clone(), history, 2));
    effects
        .perform(counting(&calls))
        .await
        .expect_err("skipping an archived action refuses");
    let fatal = effects.authoring_halt_fatal().expect("the refusal latches");
    assert_eq!(
        fatal.reason,
        obzenflow_core::event::StageFatalReason::UnusedEffectHistory
    );
    assert_eq!(
        fatal.detail,
        "stage 'effect_stage' skipped a Counting effect its recording holds"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(journal.events().is_empty());
}

#[tokio::test]
async fn once_every_archived_action_is_reproduced_a_miss_crosses_and_runs_live() {
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let history = EffectHistory::from_records("archived_flow", Vec::new()).expect("empty history");
    let calls = Arc::new(AtomicUsize::new(0));
    let ctx = resumed_context(journal.clone(), history, 1);
    let stage_id = ctx.stage.stage_id;
    let execution = ctx.stage.runtime_execution.clone();
    let mut effects = EffectsCore::new(ctx);
    assert!(
        !effects.is_replaying(),
        "no archived action is left to reproduce"
    );
    effects
        .perform(counting(&calls))
        .await
        .expect("a miss after the archived actions runs live");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let events = journal.events();
    assert!(
        matches!(
            events[0].payload,
            ChainPayload::FlowControl(
                obzenflow_core::event::payloads::flow_control_payload::FlowControlPayload::CatchUpComplete { .. }
            )
        ),
        "the crossing precedes the first live action's first row"
    );
    assert_eq!(markers(&journal), vec![obzenflow_core::ReaderGeneration(1)]);
    assert!(execution
        .resume_control()
        .expect("resume")
        .stage_is_live(stage_id));
    assert!(
        events[1..]
            .iter()
            .all(|envelope| envelope.authored().replay_context.is_none()),
        "live rows carry no replay provenance whatever their input's lineage"
    );
}

#[tokio::test]
async fn is_replaying_follows_the_archived_actions_and_an_in_doubt_attempt_is_live() {
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let settled = EffectHistory::from_records("archived_flow", vec![archived_counting_record(1)])
        .expect("history indexes");
    let effects = EffectsCore::new(resumed_context(journal.clone(), settled, 1));
    assert!(effects.is_replaying(), "an archived action remains");

    let cursor = EffectCursor::new("archived_flow", "effect_stage", 1_u64, 0_u32);
    let in_doubt = EffectHistory::with_actions_for_test(
        "archived_flow",
        vec![RecordedAction::Effect {
            cursor: cursor.clone(),
            effect_type: EffectType::from(CountingEffect::EFFECT_TYPE),
            in_doubt: true,
        }],
        HashMap::new(),
    );
    let effects = EffectsCore::new(resumed_context(journal.clone(), in_doubt, 1));
    assert!(
        !effects.is_replaying(),
        "the only action left is the next effect's in-doubt attempt"
    );
    let elsewhere = EffectHistory::with_actions_for_test(
        "archived_flow",
        vec![RecordedAction::Effect {
            cursor,
            effect_type: EffectType::from(CountingEffect::EFFECT_TYPE),
            in_doubt: true,
        }],
        HashMap::new(),
    );
    let effects = EffectsCore::new(resumed_context(journal, elsewhere, 2));
    assert!(effects.is_replaying(), "another input's attempt remains");
}

#[tokio::test]
async fn an_emitted_fact_reproduces_by_identity_and_a_departing_fact_refuses() {
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let history = EffectHistory::with_actions_for_test(
        "archived_flow",
        vec![RecordedAction::Fact {
            id: recorded_fact_id(0),
            event_type: EventType::from(CountingOutput::EVENT_TYPE),
        }],
        HashMap::new(),
    );
    let mut effects = EffectsCore::new(resumed_context(journal.clone(), history, 1));
    effects
        .emit(CountingOutput { value: 1 })
        .await
        .expect("the archived fact reproduces");
    let reproduced = journal.events()[0].authored();
    assert_eq!(reproduced.id, recorded_fact_id(0));
    assert_eq!(
        reproduced
            .replay_context
            .as_ref()
            .map(|context| context.original_event_id),
        Some(recorded_fact_id(0)),
        "a rematerialized fact names the archived row"
    );
    assert!(
        markers(&journal).is_empty(),
        "no crossing before a reproduced action"
    );

    effects
        .emit(CountingOutput { value: 2 })
        .await
        .expect("a fact after every archived action runs live");
    assert_eq!(markers(&journal), vec![obzenflow_core::ReaderGeneration(1)]);
    let live = journal.events().last().expect("live fact").authored();
    assert!(live.replay_context.is_none());

    let departing = EffectHistory::with_actions_for_test(
        "archived_flow",
        vec![RecordedAction::Fact {
            id: EventId::new(),
            event_type: EventType::from("allocation.sold_out"),
        }],
        HashMap::new(),
    );
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let mut effects = EffectsCore::new(resumed_context(journal.clone(), departing, 5));
    effects
        .emit(CountingOutput { value: 1 })
        .await
        .expect_err("a fact the archive lacks refuses");
    let fatal = effects.authoring_halt_fatal().expect("the refusal latches");
    assert_eq!(
        fatal.reason,
        obzenflow_core::event::StageFatalReason::MissingRecordedFact
    );
    assert_eq!(
        fatal.detail,
        "stage 'effect_stage' emitted CountingOutput at input 5, but its recording's next \
         action is a SoldOut fact"
    );
    assert!(journal.events().is_empty());
}

#[tokio::test]
async fn reconstruction_reauthors_a_recorded_crossing_before_the_action_it_anchors() {
    let journal = Arc::new(MemoryJournal::new(JournalOwner::stage(StageId::new())));
    let id = recorded_fact_id(0);
    let history = EffectHistory::with_actions_for_test(
        "archived_flow",
        vec![RecordedAction::Fact {
            id,
            event_type: EventType::from(CountingOutput::EVENT_TYPE),
        }],
        HashMap::from([(ActionRow::Fact(id), obzenflow_core::ReaderGeneration(1))]),
    );
    let mut ctx = invocation_context_with_mode(
        journal.clone(),
        recorded_parent(),
        Some(Arc::new(history)),
        EffectRuntimeMode::ReplayStrict,
        EffectPortRegistry::new(),
    );
    ctx.emit_enabled = true;
    let catch_up = ctx
        .stage
        .catch_up
        .clone()
        .expect("the stage's catch-up machine");
    let mut effects = EffectsCore::new(ctx);
    effects
        .emit(CountingOutput { value: 1 })
        .await
        .expect("strict replay recomputes the fact");
    let events = journal.events();
    assert_eq!(markers(&journal), vec![obzenflow_core::ReaderGeneration(1)]);
    assert!(matches!(events[0].payload, ChainPayload::FlowControl(_)));
    assert_eq!(
        events[1].authored().id,
        id,
        "the marker sits directly before its action"
    );
    assert!(events[1].authored().replay_context.is_some());
    assert!(
        matches!(
            catch_up
                .send(
                    crate::stages::common::supervision::catch_up::CatchUpEvent::FrontierReached {
                        generation: obzenflow_core::ReaderGeneration(1),
                        frontier:
                            crate::stages::common::supervision::catch_up::test_support::caught_up_through(1),
                    }
                )
                .await,
            crate::stages::common::supervision::catch_up::CatchUpDisposition::Consumed
        ),
        "the supervisor's frontier events see the re-authored crossing"
    );
    assert_eq!(markers(&journal), vec![obzenflow_core::ReaderGeneration(1)]);
}

#[tokio::test]
async fn strict_replay_marks_every_rebuilt_effect_row() {
    let stage_id = StageId::new();
    let live_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let mut live = EffectsCore::new(invocation_context(
        live_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        None,
    ));
    live.perform(counting(&Arc::new(AtomicUsize::new(0))))
        .await
        .expect("live effect");
    let history = EffectHistory::from_records("archived_flow", effect_records(&live_journal))
        .expect("history indexes");
    let replay_journal = Arc::new(MemoryJournal::new(JournalOwner::stage(stage_id)));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut replay = EffectsCore::new(invocation_context(
        replay_journal.clone(),
        parent_envelope(WriterId::from(stage_id)),
        Some(Arc::new(history)),
    ));
    replay
        .perform(counting(&calls))
        .await
        .expect("strict replay reconstructs");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let events = replay_journal.events();
    assert!(!events.is_empty());
    for envelope in events {
        let event = envelope.authored();
        assert_eq!(
            event
                .replay_context
                .as_ref()
                .map(|context| context.original_event_id),
            Some(event.id),
            "every rebuilt row names the archived row it reproduces"
        );
    }
}
