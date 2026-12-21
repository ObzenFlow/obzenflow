// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::messages::{Observation, StudioMessage};
use obzenflow_core::event::journal_record::ChainJournalRecord;
use obzenflow_core::event::payloads::execution_payload::{ExecutionPayload, StageLifecycleFact};
use obzenflow_core::event::payloads::supervisor_transition::SupervisorTransitionFact;
use obzenflow_core::event::vector_clock::VectorClock;
use obzenflow_core::event::{ChainPayload, JournalCommitRef};
use obzenflow_core::{web::SseFrame, StageId};
use std::collections::BTreeMap;

#[derive(Clone, Default)]
pub(super) struct StageLifecycleView {
    latest_by_stage: BTreeMap<StageId, ChainJournalRecord>,
    transitions: BTreeMap<StageId, LatestTransition>,
    stalls: BTreeMap<StageId, ChainJournalRecord>,
}

#[derive(Clone)]
struct LatestTransition {
    event_type: String,
    transition: SupervisorTransitionFact,
    commitment: JournalCommitRef,
    timestamp_ms: u64,
    vector_clock: VectorClock,
}

impl StageLifecycleView {
    pub(super) fn observe(&mut self, record: &ChainJournalRecord) {
        let event = match &record.payload {
            ChainPayload::Execution(ExecutionPayload::StageLifecycle(event)) => event,
            ChainPayload::Execution(ExecutionPayload::SupervisorTransition(transition)) => {
                self.observe_transition(record, *transition);
                return;
            }
            ChainPayload::Execution(ExecutionPayload::Backpressure(_)) => {
                self.stalls.insert(
                    record.envelope.provenance.event.flow_context.stage_id,
                    record.clone(),
                );
                return;
            }
            _ => return,
        };
        let stage_id = event.stage_id();
        if !matches!(event, StageLifecycleFact::Failed { .. }) {
            self.stalls.remove(&stage_id);
        }
        let previous =
            self.latest_by_stage
                .get(&stage_id)
                .and_then(|previous| match &previous.payload {
                    ChainPayload::Execution(ExecutionPayload::StageLifecycle(event)) => Some(event),
                    _ => None,
                });
        // A repeated outcome lacking accounting cannot erase settled totals.
        let keep = matches!(
            (previous, event),
            (
                Some(StageLifecycleFact::Completed {
                    accounting: Some(_),
                    ..
                }),
                StageLifecycleFact::Completed {
                    accounting: None,
                    ..
                }
            ) | (
                Some(StageLifecycleFact::Cancelled {
                    accounting: Some(_),
                    ..
                }),
                StageLifecycleFact::Cancelled {
                    accounting: None,
                    ..
                }
            ) | (
                Some(StageLifecycleFact::Failed {
                    accounting: Some(_),
                    ..
                }),
                StageLifecycleFact::Failed {
                    accounting: None,
                    ..
                }
            )
        );
        if !keep {
            self.latest_by_stage.insert(stage_id, record.clone());
        }
    }

    fn observe_transition(
        &mut self,
        record: &ChainJournalRecord,
        transition: SupervisorTransitionFact,
    ) {
        let event = &record.envelope.provenance.event;
        let vector_clock = &record.envelope.provenance.journal.vector_clock;
        match self.transitions.entry(event.flow_context.stage_id) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let latest = entry.get_mut();
                latest.event_type.clone_from(&event.event_type);
                latest.transition = transition;
                latest.commitment = record.commitment();
                latest.timestamp_ms = event.processing.event_time;
                latest.vector_clock.clone_from(vector_clock);
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(LatestTransition {
                    event_type: event.event_type.clone(),
                    transition,
                    commitment: record.commitment(),
                    timestamp_ms: event.processing.event_time,
                    vector_clock: vector_clock.clone(),
                });
            }
        }
    }

    pub(super) fn snapshot_frames(&self) -> Vec<SseFrame> {
        let stages: std::collections::BTreeSet<StageId> = self
            .latest_by_stage
            .keys()
            .chain(self.transitions.keys())
            .copied()
            .collect();
        let mut frames = Vec::new();
        for stage_id in stages {
            let lifecycle = self.latest_by_stage.get(&stage_id);
            frames.extend(
                lifecycle
                    .and_then(super::facts::stage_message)
                    .map(|message| message.frame(None)),
            );
            if let Some(latest) = self.transitions.get(&stage_id) {
                frames.push(
                    StudioMessage::SupervisorTransition {
                        stage_id,
                        event_type: &latest.event_type,
                        transition: &latest.transition,
                        at: Observation {
                            commitment: Some(latest.commitment),
                            timestamp_ms: latest.timestamp_ms,
                            vector_clock: Some(&latest.vector_clock),
                            capture: None,
                        },
                    }
                    .frame(None),
                );
            }
            let failed = lifecycle.is_some_and(|record| {
                matches!(
                    &record.payload,
                    ChainPayload::Execution(ExecutionPayload::StageLifecycle(
                        StageLifecycleFact::Failed { .. }
                    ))
                )
            });
            if failed {
                frames.extend(
                    self.stalls
                        .get(&stage_id)
                        .and_then(super::facts::stall_message)
                        .map(|message| message.frame(None)),
                );
            }
        }
        frames
    }
}
