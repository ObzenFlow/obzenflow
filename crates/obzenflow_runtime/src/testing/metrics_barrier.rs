// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! [`MetricsBarrier`] (FLOWIP-114h): wait for the metrics aggregator to
//! have exported a selected current carrier at a stage journal position via the metrics-watermark
//! `SystemEvent` stream, or to have published its drain-complete signal.
//!
//! The barrier consumes [`crate::pipeline::FlowHandle::metrics_journals`] and
//! filters for `MetricsCoordination::Exported` / `MetricsCoordination::Drained`
//! events. It does not invent a new aggregator surface; the events it relies
//! on are emitted by the production actions in `metrics/fsm.rs`.
//! A watermark is freshness evidence, not an assertion of physical historical
//! coverage. Drained means the available buffer was published and readers stopped.
//!
//! Cursor semantic is catch-up-then-poll: construction records a baseline
//! over the owned metrics journals and the wait loops scan from that baseline so a
//! covering watermark appended before the wait begins still resolves the
//! barrier.

use crate::testing::FlowTestHarness;
use obzenflow_core::event::journal_record::JournalRecord;
use obzenflow_core::event::payloads::system_payload::{MetricsCoordinationEvent, SystemPayload};
use obzenflow_core::event::SystemEvent;
use obzenflow_core::journal::Journal;
use obzenflow_core::StageId;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

/// Failure modes for [`MetricsBarrier`] construction.
#[derive(Debug, Error)]
pub enum MetricsBarrierError {
    #[error("metrics shut down without publishing the final buffer")]
    ShutdownWithoutDrain,

    /// The handle has no metrics-owned export and coordination histories.
    #[error(
        "flow handle has no metrics journals; \
         cannot construct MetricsBarrier on a flow built without metrics"
    )]
    MissingMetricsJournals,

    /// `try_on_stage` could not resolve the named stage in the topology.
    #[error("unknown stage `{0}` for MetricsBarrier::try_on_stage")]
    UnknownStage(String),

    /// `try_on_stage` resolved more than one stage with the same name.
    #[error("ambiguous stage `{0}`: two or more stages have this name")]
    AmbiguousStage(String),

    /// Reading a metrics-owned history failed.
    #[error("failed to read metrics journal: {0}")]
    JournalRead(String),

    /// The handle has no topology, so a stage-name lookup cannot succeed.
    #[error("flow handle has no topology; cannot resolve stage names")]
    MissingTopology,
}

/// A wait surface over the metrics aggregator's export and coordination histories.
///
/// Construct before [`crate::pipeline::FlowHandle::run`] consumes the handle.
/// The barrier owns a cloned `Arc<dyn Journal<SystemEvent>>` and remains usable
/// after the handle has been moved.
pub struct MetricsBarrier {
    system_journal: Arc<dyn Journal<SystemEvent>>,
    coordination: Arc<dyn Journal<SystemEvent>>,
    coordination_offset: u64,
    /// Coordinate the watermark map uses for this stage, or `None` for the
    /// flow-wide drain barrier. Matches the production ExportMetrics action,
    /// which keys entries by the data-journal incarnation.
    stage_writer_key: Option<obzenflow_core::event::CausalCoordinate>,
    /// Catch-up baseline: total envelopes already present on the export
    /// journal at construction time. The wait loop scans from this offset
    /// before polling for newly appended events.
    baseline_offset: u64,
}

impl MetricsBarrier {
    /// Build a stage-targeted barrier. Resolves the stage name through the
    /// flow's topology to a `StageId`, then uses its data-journal incarnation for the watermark key.
    pub async fn try_on_stage(
        handle: &FlowTestHarness,
        stage_name: &str,
    ) -> Result<Self, MetricsBarrierError> {
        let metrics = handle
            .metrics_journals()
            .ok_or(MetricsBarrierError::MissingMetricsJournals)?;
        let system_journal = metrics.export;
        let coordination = metrics.coordination;
        let coordination_offset = current_journal_offset(&coordination).await?;

        resolve_stage_id(handle, stage_name)?;
        let (_, journal) = handle
            .stage_journal_for_test(stage_name)
            .map_err(|error| MetricsBarrierError::JournalRead(error.to_string()))?;
        let stage_writer_key = Some(obzenflow_core::event::CausalCoordinate::new(
            (*journal.id()).into(),
        ));

        let baseline_offset = current_journal_offset(&system_journal).await?;

        Ok(Self {
            system_journal,
            coordination,
            coordination_offset,
            stage_writer_key,
            baseline_offset,
        })
    }

    /// Build a flow-wide barrier for waiting on the drain-complete signal.
    pub async fn try_on_flow(handle: &FlowTestHarness) -> Result<Self, MetricsBarrierError> {
        let metrics = handle
            .metrics_journals()
            .ok_or(MetricsBarrierError::MissingMetricsJournals)?;
        let system_journal = metrics.export;
        let coordination = metrics.coordination;
        let coordination_offset = current_journal_offset(&coordination).await?;

        let baseline_offset = current_journal_offset(&system_journal).await?;

        Ok(Self {
            system_journal,
            coordination,
            coordination_offset,
            stage_writer_key: None,
            baseline_offset,
        })
    }

    /// Wait until the metrics aggregator has exported a snapshot covering
    /// this stage's writer in its own data journal up to `target_seq`.
    /// Error-rail or archived-writer sequences cannot be used as this target.
    /// This watermark does not prove complete physical input coverage.
    ///
    /// Catch-up-then-poll: scans the system journal from the construction
    /// baseline first, so a covering `Exported` event appended before this
    /// call resolves the wait immediately. If the catch-up scan fails to
    /// find a covering watermark, the helper polls newly appended events.
    pub async fn wait_for_stage_seq(&self, target_seq: u64) -> Result<(), MetricsBarrierError> {
        let writer_key = self
            .stage_writer_key
            .as_ref()
            .expect("wait_for_stage_seq called on a non-stage barrier");

        let mut scan_from = self.baseline_offset;
        loop {
            let envelopes = read_journal_from(&self.system_journal, scan_from).await?;
            let next_scan_from = scan_from + envelopes.len() as u64;
            for env in envelopes {
                if let SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Exported {
                    watermark,
                }) = &env.payload
                {
                    if let Some(seq) = watermark.clocks.get(writer_key) {
                        if *seq >= target_seq {
                            return Ok(());
                        }
                    }
                }
            }
            scan_from = next_scan_from;
            // Under paused time, allow the runtime to auto-advance by awaiting a timer.
            // Under live time, this prevents a busy poll loop at EOF.
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Wait for successful final buffer publication and reader shutdown.
    /// A Shutdown event without Drained reports failure, not successful completion.
    pub async fn wait_for_drained(&self) -> Result<(), MetricsBarrierError> {
        let mut scan_from = self.coordination_offset;
        loop {
            let envelopes = read_journal_from(&self.coordination, scan_from).await?;
            let next_scan_from = scan_from + envelopes.len() as u64;
            for env in envelopes {
                match &env.payload {
                    SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Drained) => {
                        return Ok(())
                    }
                    SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Shutdown) => {
                        return Err(MetricsBarrierError::ShutdownWithoutDrain)
                    }
                    _ => {}
                }
            }
            scan_from = next_scan_from;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    // An exported watermark covers that prefix only. Producer completion and
    // accepted publication settlement are separate ownership obligations.
}

fn resolve_stage_id(
    handle: &FlowTestHarness,
    stage_name: &str,
) -> Result<StageId, MetricsBarrierError> {
    use crate::id_conversions::StageIdExt;

    let topology = handle
        .topology()
        .ok_or(MetricsBarrierError::MissingTopology)?;

    let mut matches: Vec<StageId> = topology
        .stages()
        .filter(|s| s.name == stage_name)
        .map(|s| StageId::from_topology_id(s.id))
        .collect();

    match matches.len() {
        0 => Err(MetricsBarrierError::UnknownStage(stage_name.to_string())),
        1 => Ok(matches.remove(0)),
        _ => Err(MetricsBarrierError::AmbiguousStage(stage_name.to_string())),
    }
}

async fn current_journal_offset(
    journal: &Arc<dyn Journal<SystemEvent>>,
) -> Result<u64, MetricsBarrierError> {
    let mut reader = journal
        .reader()
        .await
        .map_err(|e| MetricsBarrierError::JournalRead(e.to_string()))?;
    let mut count: u64 = 0;
    loop {
        match reader.next().await {
            Ok(Some(_)) => count += 1,
            Ok(None) => return Ok(count),
            Err(e) => return Err(MetricsBarrierError::JournalRead(e.to_string())),
        }
    }
}

async fn read_journal_from(
    journal: &Arc<dyn Journal<SystemEvent>>,
    from: u64,
) -> Result<Vec<JournalRecord<SystemPayload>>, MetricsBarrierError> {
    let mut reader = journal
        .reader_from(from)
        .await
        .map_err(|e| MetricsBarrierError::JournalRead(e.to_string()))?;
    let mut envelopes = Vec::new();
    loop {
        match reader.next().await {
            Ok(Some(env)) => envelopes.push(env),
            Ok(None) => return Ok(envelopes),
            Err(e) => return Err(MetricsBarrierError::JournalRead(e.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id_conversions::StageIdExt;
    use crate::metrics::observations::ObservationRegistry;
    use crate::pipeline::fsm::PipelineFsmEvent;
    use crate::pipeline::handle::FlowHandleExtras;
    use crate::pipeline::{FlowHandle, PipelineState};
    use crate::supervised_base::{ChannelBuilder, HandleBuilder, SupervisorTaskBuilder};
    use obzenflow_core::event::journal_record::JournalRecord;
    use obzenflow_core::event::observability::NoObservations;
    use obzenflow_core::event::payloads::system_payload::MetricsCoordinationEvent;
    use obzenflow_core::event::vector_clock::VectorClock;
    use obzenflow_core::event::{JournalEvent, SystemEvent, SystemPayload};
    use obzenflow_core::id::JournalId;
    use obzenflow_core::journal::journal_error::JournalError;
    use obzenflow_core::journal::journal_owner::JournalOwner;
    use obzenflow_core::journal::reader::JournalReader;
    use obzenflow_core::journal::Journal;
    use obzenflow_core::StageId;
    use obzenflow_core::WriterId;
    use obzenflow_topology::TopologyBuilder;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    struct MemoryJournal<T: JournalEvent> {
        id: JournalId,
        owner: Option<JournalOwner>,
        events: Arc<Mutex<Vec<JournalRecord<T::Payload>>>>,
    }

    impl<T: JournalEvent> Default for MemoryJournal<T> {
        fn default() -> Self {
            Self {
                id: JournalId::new(),
                owner: None,
                events: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    struct MemoryJournalReader<T: JournalEvent> {
        events: Arc<Mutex<Vec<JournalRecord<T::Payload>>>>,
        pos: usize,
    }

    #[async_trait::async_trait]
    impl<T> obzenflow_core::journal::JournalStorageReader<T> for MemoryJournalReader<T>
    where
        T: JournalEvent,
    {
        async fn storage_next(
            &mut self,
        ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
            let guard = self
                .events
                .lock()
                .expect("MemoryJournalReader: poisoned lock");
            if self.pos >= guard.len() {
                return Ok(None);
            }
            let envelope = guard[self.pos].clone();
            drop(guard);
            self.pos += 1;
            Ok(Some(envelope))
        }

        fn storage_position(&self) -> u64 {
            self.pos as u64
        }
    }

    #[async_trait::async_trait]
    impl<T> obzenflow_core::journal::JournalStorage<T> for MemoryJournal<T>
    where
        T: JournalEvent + 'static,
    {
        fn storage_id(&self) -> &JournalId {
            &self.id
        }

        fn storage_owner(&self) -> Option<&JournalOwner> {
            self.owner.as_ref()
        }

        async fn storage_append(
            &self,
            event: T,
            mut options: obzenflow_core::journal::AppendOptions<T>,
        ) -> Result<JournalRecord<T::Payload>, JournalError> {
            let event = options.capture.prepare(0, event);
            let mut guard = self.events.lock().expect("MemoryJournal: poisoned lock");
            let envelope =
                crate::testing::causal_fixture::commit(self.id, event, &options, &guard)?;
            guard.push(envelope.clone());
            Ok(envelope)
        }

        async fn storage_read_all_unordered(
            &self,
        ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
            let guard = self.events.lock().expect("MemoryJournal: poisoned lock");
            Ok(guard.clone())
        }

        async fn storage_read_event(
            &self,
            event_id: &obzenflow_core::event::types::EventId,
        ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
            let guard = self.events.lock().expect("MemoryJournal: poisoned lock");
            Ok(guard.iter().find(|e| e.id() == event_id).cloned())
        }

        async fn storage_reader_from(
            &self,
            position: u64,
        ) -> Result<Box<dyn JournalReader<T>>, JournalError> {
            Ok(Box::new(MemoryJournalReader {
                events: Arc::clone(&self.events),
                pos: position as usize,
            }))
        }

        async fn storage_read_last_n(
            &self,
            count: usize,
        ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
            let guard = self.events.lock().expect("MemoryJournal: poisoned lock");
            let len = guard.len();
            let start = len.saturating_sub(count);
            Ok(guard[start..].iter().rev().cloned().collect())
        }
    }

    fn harness_with_system_journal(
        system_journal: Arc<dyn Journal<SystemEvent>>,
        topology: Option<Arc<obzenflow_topology::Topology>>,
    ) -> FlowTestHarness {
        let (event_sender, _event_receiver, state_watcher) =
            ChannelBuilder::<PipelineFsmEvent, PipelineState>::new().build(PipelineState::Created);
        let supervisor_task = SupervisorTaskBuilder::<PipelineState>::new("dummy_pipeline")
            .spawn_for_test(
                || async move { Ok::<(), Box<dyn std::error::Error + Send + Sync>>(()) },
            );
        let standard_handle = HandleBuilder::new()
            .with_event_sender(event_sender)
            .with_state_watcher(state_watcher)
            .with_supervisor_task(supervisor_task)
            .build_standard()
            .expect("dummy handle should build");

        let journals = topology
            .as_ref()
            .into_iter()
            .flat_map(|topology| topology.stages())
            .map(|stage| {
                (
                    StageId::from_topology_id(stage.id),
                    Arc::new(MemoryJournal::<obzenflow_core::ChainEvent>::default())
                        as Arc<dyn Journal<obzenflow_core::ChainEvent>>,
                )
            })
            .collect();
        let extras = FlowHandleExtras {
            metrics_journals: Some(crate::metrics::builder::MetricsJournals {
                system_id: obzenflow_core::SystemId::new(),
                coordination: system_journal.clone(),
                export: system_journal.clone(),
            }),
            stage_journals: vec![],
            system_journals: vec![],
            run_journals: crate::pipeline::RunJournals {
                flow_id: obzenflow_core::FlowId::new(),
                stage_journals: Vec::new(),
                system_journals: Vec::new(),
            },
            ingress_evidence: None,
            source_phases: None,
            reproduced_transition: Default::default(),
            observations: Arc::new(ObservationRegistry::default()),
            host_observations: Arc::new(NoObservations),

            stage_cleanup: Vec::new(),
            published_outcome: Default::default(),
            metrics: Default::default(),
            operational_failure: Default::default(),
            topology,
            flow_name: "dummy".to_string(),
            contract_attachments: None,
            system_journal: Some(system_journal),
            pipeline_writer_id: obzenflow_core::event::WriterId::from(
                obzenflow_core::id::SystemId::new(),
            ),
            liveness_snapshots: None,
            reader_positions: None,
            run_clock: Default::default(),
            run_substrate: obzenflow_core::journal::factory::RunSubstrateState::Ephemeral,
            flow_effective_config: None,
            archive_flow_evidence: Default::default(),
            feed_plan: Default::default(),
        };

        let handle = FlowHandle::new(standard_handle, extras);
        FlowTestHarness::from_parts(handle, journals).expect("empty stage journals")
    }

    fn harness_without_system_journal(
        topology: Option<Arc<obzenflow_topology::Topology>>,
    ) -> FlowTestHarness {
        let (event_sender, _event_receiver, state_watcher) =
            ChannelBuilder::<PipelineFsmEvent, PipelineState>::new().build(PipelineState::Created);
        let supervisor_task = SupervisorTaskBuilder::<PipelineState>::new("dummy_pipeline")
            .spawn_for_test(
                || async move { Ok::<(), Box<dyn std::error::Error + Send + Sync>>(()) },
            );
        let standard_handle = HandleBuilder::new()
            .with_event_sender(event_sender)
            .with_state_watcher(state_watcher)
            .with_supervisor_task(supervisor_task)
            .build_standard()
            .expect("dummy handle should build");

        let extras = FlowHandleExtras {
            metrics_journals: None,
            stage_journals: vec![],
            system_journals: vec![],
            run_journals: crate::pipeline::RunJournals {
                flow_id: obzenflow_core::FlowId::new(),
                stage_journals: Vec::new(),
                system_journals: Vec::new(),
            },
            ingress_evidence: None,
            source_phases: None,
            reproduced_transition: Default::default(),
            observations: Arc::new(ObservationRegistry::default()),
            host_observations: Arc::new(NoObservations),

            stage_cleanup: Vec::new(),
            published_outcome: Default::default(),
            metrics: Default::default(),
            operational_failure: Default::default(),
            topology,
            flow_name: "dummy".to_string(),
            contract_attachments: None,
            system_journal: None,
            pipeline_writer_id: obzenflow_core::event::WriterId::from(
                obzenflow_core::id::SystemId::new(),
            ),
            liveness_snapshots: None,
            reader_positions: None,
            run_clock: Default::default(),
            run_substrate: obzenflow_core::journal::factory::RunSubstrateState::Ephemeral,
            flow_effective_config: None,
            archive_flow_evidence: Default::default(),
            feed_plan: Default::default(),
        };

        let handle = FlowHandle::new(standard_handle, extras);
        FlowTestHarness::from_parts(handle, Vec::new()).expect("empty stage journals")
    }

    #[tokio::test]
    async fn try_on_flow_errors_when_system_journal_is_missing() {
        let harness = harness_without_system_journal(None);

        let err = MetricsBarrier::try_on_flow(&harness)
            .await
            .err()
            .expect("expected MissingMetricsJournals");
        assert!(
            matches!(err, MetricsBarrierError::MissingMetricsJournals),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn try_on_stage_errors_when_topology_is_missing() {
        let system_journal: Arc<dyn Journal<SystemEvent>> = Arc::new(MemoryJournal::default());
        let harness = harness_with_system_journal(system_journal, None);

        let err = MetricsBarrier::try_on_stage(&harness, "stage")
            .await
            .err()
            .expect("expected MissingTopology");
        assert!(
            matches!(err, MetricsBarrierError::MissingTopology),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn try_on_stage_errors_on_unknown_stage_name() {
        let system_journal: Arc<dyn Journal<SystemEvent>> = Arc::new(MemoryJournal::default());

        let mut topology_builder = TopologyBuilder::new();
        topology_builder.add_stage(Some("present".to_string()));
        topology_builder.add_stage(Some("sink".to_string()));
        let topology = Arc::new(topology_builder.build_unchecked().expect("topology"));

        let harness = harness_with_system_journal(system_journal, Some(topology));
        let err = MetricsBarrier::try_on_stage(&harness, "missing")
            .await
            .err()
            .expect("expected UnknownStage");
        assert!(
            matches!(err, MetricsBarrierError::UnknownStage(ref name) if name == "missing"),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn try_on_stage_errors_on_ambiguous_stage_name() {
        let system_journal: Arc<dyn Journal<SystemEvent>> = Arc::new(MemoryJournal::default());

        let mut topology_builder = TopologyBuilder::new();
        topology_builder.add_stage(Some("dup".to_string()));
        topology_builder.add_stage(Some("dup".to_string()));
        topology_builder.add_stage(Some("sink".to_string()));
        let topology = Arc::new(topology_builder.build_unchecked().expect("topology"));

        let harness = harness_with_system_journal(system_journal, Some(topology));
        let err = MetricsBarrier::try_on_stage(&harness, "dup")
            .await
            .err()
            .expect("expected AmbiguousStage");
        assert!(
            matches!(err, MetricsBarrierError::AmbiguousStage(ref name) if name == "dup"),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn wait_for_drained_resolves_when_event_appended_before_wait_begins() {
        let system_journal: Arc<dyn Journal<SystemEvent>> = Arc::new(MemoryJournal::default());
        let harness = harness_with_system_journal(system_journal.clone(), None);

        let barrier = MetricsBarrier::try_on_flow(&harness)
            .await
            .expect("construct barrier");

        system_journal
            .append(
                SystemEvent::new(
                    WriterId::from(StageId::new()),
                    SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Drained),
                ),
                Default::default(),
            )
            .await
            .expect("append drained");

        tokio::time::timeout(Duration::from_secs(1), barrier.wait_for_drained())
            .await
            .expect("wait should resolve within timeout")
            .expect("wait should succeed");
    }

    #[tokio::test]
    async fn wait_for_drained_rejects_shutdown_without_final_publication() {
        let system_journal: Arc<dyn Journal<SystemEvent>> = Arc::new(MemoryJournal::default());
        let harness = harness_with_system_journal(system_journal.clone(), None);

        let barrier = MetricsBarrier::try_on_flow(&harness)
            .await
            .expect("construct barrier");

        system_journal
            .append(
                SystemEvent::new(
                    WriterId::from(StageId::new()),
                    SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Shutdown),
                ),
                Default::default(),
            )
            .await
            .expect("append shutdown");

        tokio::time::timeout(Duration::from_secs(1), barrier.wait_for_drained())
            .await
            .expect("wait should resolve within timeout")
            .expect_err("shutdown is not a successful final publication");
    }

    #[tokio::test]
    async fn wait_for_stage_seq_resolves_when_covering_export_is_already_present() {
        let system_journal: Arc<dyn Journal<SystemEvent>> = Arc::new(MemoryJournal::default());

        let mut topology_builder = TopologyBuilder::new();
        let stage_topo_id = topology_builder.add_stage(Some("stage".to_string()));
        topology_builder.add_stage(Some("sink".to_string()));
        let topology = Arc::new(topology_builder.build_unchecked().expect("topology"));

        let stage_id = StageId::from_topology_id(stage_topo_id);

        let harness = harness_with_system_journal(system_journal.clone(), Some(topology));
        let barrier = MetricsBarrier::try_on_stage(&harness, "stage")
            .await
            .expect("construct stage barrier");
        let stage_key = barrier.stage_writer_key.unwrap();

        let mut watermark = VectorClock::new();
        watermark.clocks.insert(stage_key, 5);

        system_journal
            .append(
                SystemEvent::new(
                    WriterId::from(stage_id),
                    SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Exported {
                        watermark,
                    }),
                ),
                Default::default(),
            )
            .await
            .expect("append exported");

        tokio::time::timeout(Duration::from_secs(1), barrier.wait_for_stage_seq(3))
            .await
            .expect("wait should resolve within timeout")
            .expect("wait should succeed");
    }

    #[tokio::test]
    async fn wait_for_stage_seq_filters_unrelated_writer_progress() {
        let system_journal: Arc<dyn Journal<SystemEvent>> = Arc::new(MemoryJournal::default());

        let mut topology_builder = TopologyBuilder::new();
        let stage_topo_id = topology_builder.add_stage(Some("stage".to_string()));
        let other_topo_id = topology_builder.add_stage(Some("other".to_string()));
        topology_builder.add_stage(Some("sink".to_string()));
        let topology = Arc::new(topology_builder.build_unchecked().expect("topology"));

        let stage_id = StageId::from_topology_id(stage_topo_id);
        let other_id = StageId::from_topology_id(other_topo_id);
        let other_key =
            obzenflow_core::event::CausalCoordinate::new(obzenflow_core::JournalWriterId::new());

        let harness = harness_with_system_journal(system_journal.clone(), Some(topology));
        let barrier = MetricsBarrier::try_on_stage(&harness, "stage")
            .await
            .expect("construct stage barrier");
        let stage_key = barrier.stage_writer_key.unwrap();

        let mut wait = tokio::spawn(async move { barrier.wait_for_stage_seq(5).await });

        let mut watermark = VectorClock::new();
        watermark.clocks.insert(other_key, 5);
        system_journal
            .append(
                SystemEvent::new(
                    WriterId::from(other_id),
                    SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Exported {
                        watermark,
                    }),
                ),
                Default::default(),
            )
            .await
            .expect("append unrelated exported");

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !wait.is_finished(),
            "wait should not resolve on unrelated writer watermark"
        );

        let mut watermark = VectorClock::new();
        watermark.clocks.insert(stage_key, 5);
        system_journal
            .append(
                SystemEvent::new(
                    WriterId::from(stage_id),
                    SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Exported {
                        watermark,
                    }),
                ),
                Default::default(),
            )
            .await
            .expect("append covering exported");

        tokio::time::timeout(Duration::from_secs(1), &mut wait)
            .await
            .expect("wait should resolve within timeout")
            .expect("task should join")
            .expect("wait should succeed");
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn wait_for_stage_seq_completes_under_paused_time_via_timer_polling() {
        let system_journal: Arc<dyn Journal<SystemEvent>> = Arc::new(MemoryJournal::default());

        let mut topology_builder = TopologyBuilder::new();
        let stage_topo_id = topology_builder.add_stage(Some("stage".to_string()));
        topology_builder.add_stage(Some("sink".to_string()));
        let topology = Arc::new(topology_builder.build_unchecked().expect("topology"));

        let stage_id = StageId::from_topology_id(stage_topo_id);

        let harness = harness_with_system_journal(system_journal.clone(), Some(topology));
        let barrier = MetricsBarrier::try_on_stage(&harness, "stage")
            .await
            .expect("construct stage barrier");
        let stage_key = barrier.stage_writer_key.unwrap();

        let system_journal_for_writer = system_journal.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;

            let mut watermark = VectorClock::new();
            watermark.clocks.insert(stage_key, 2);

            system_journal_for_writer
                .append(
                    SystemEvent::new(
                        WriterId::from(stage_id),
                        SystemPayload::MetricsCoordination(MetricsCoordinationEvent::Exported {
                            watermark,
                        }),
                    ),
                    Default::default(),
                )
                .await
                .expect("append exported");
        });

        let mut wait_task = tokio::spawn(async move { barrier.wait_for_stage_seq(2).await });
        let (watchdog_tx, mut watchdog_rx) = tokio::sync::oneshot::channel::<()>();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(2));
            drop(watchdog_tx);
        });

        tokio::select! {
            res = &mut wait_task => {
                res.expect("task should join").expect("wait should succeed");
            }
            _ = &mut watchdog_rx => {
                wait_task.abort();
                panic!("wait_for_stage_seq did not complete under paused time");
            }
        }
    }
}
