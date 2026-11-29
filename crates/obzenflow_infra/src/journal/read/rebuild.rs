// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::{open_disk_run, JournalReadError};
use obzenflow_core::event::payloads::chain_payload::EventKind;
use obzenflow_core::event::payloads::effect_payload::EffectOutcomePayload;
use obzenflow_core::event::payloads::execution_payload::ExecutionPayload;
use obzenflow_core::event::payloads::system_payload::{PipelineLifecycleEvent, SystemPayload};
use obzenflow_core::event::provenance::ChainEventProvenance;
use obzenflow_core::event::ChainPayload;
use obzenflow_core::journal::read::{RunJournalKind, RunRecordData};
use obzenflow_core::{EventDescriptor, EventId, StageId, StageKey};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::str::FromStr;

pub(crate) type SelectedEventTypes = HashMap<StageId, HashSet<EventDescriptor>>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum CatchUp {
    CaughtUp,
    #[default]
    Short,
}

impl CatchUp {
    fn of(named: &[String], caught_up: &[StageKey]) -> Self {
        if named
            .iter()
            .all(|stage| caught_up.iter().any(|key| key.as_str() == stage))
        {
            Self::CaughtUp
        } else {
            Self::Short
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RebuildTally {
    pub(crate) catch_up: CatchUp,
    pub(crate) sinks: Vec<SinkTally>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SinkTally {
    pub(crate) stage: String,
    pub(crate) made: u64,
    pub(crate) unsettled: u64,
}

#[derive(Default)]
struct Observed {
    made: HashSet<String>,
    settled: HashSet<EventId>,
    delivered: Vec<EventId>,
}

struct Inputs {
    inbound: Vec<String>,
    selected: SelectedEventTypes,
}

impl Inputs {
    fn reads(&self, upstream: &str, upstream_id: StageId, event: &ChainEventProvenance) -> bool {
        if !self.inbound.iter().any(|key| key == upstream) {
            return false;
        }
        match self.selected.get(&upstream_id) {
            Some(selected) if !selected.is_empty() => selected.contains(&EventDescriptor {
                event_kind: event.event_kind,
                event_type: event.event_type.clone().into(),
                payload_schema_version: event.payload_schema_version,
            }),
            _ => true,
        }
    }
}

pub(crate) async fn read_rebuild_tally(
    run_dir: &Path,
    stages: &[String],
    selected_event_types: &(dyn Fn(StageId) -> SelectedEventTypes + Sync),
) -> Result<RebuildTally, JournalReadError> {
    let mut snapshot = open_disk_run(run_dir).await?;
    let upstream: HashMap<String, Inputs> = stages
        .iter()
        .map(|stage| {
            let recorded = snapshot.manifest().stages.get(stage);
            let inputs = Inputs {
                inbound: recorded
                    .map(|recorded| recorded.inbound.clone())
                    .unwrap_or_default(),
                selected: recorded
                    .and_then(|recorded| StageId::from_str(&recorded.stage_id).ok())
                    .map(selected_event_types)
                    .unwrap_or_default(),
            };
            (stage.clone(), inputs)
        })
        .collect();
    let mut observed: HashMap<String, Observed> = stages
        .iter()
        .map(|stage| (stage.clone(), Observed::default()))
        .collect();
    let mut catch_up = CatchUp::Short;
    while let Some(record) = snapshot.next().await? {
        let row = match &record.record {
            RunRecordData::Chain(row) => row,
            RunRecordData::System(row) => {
                if let SystemPayload::PipelineLifecycle(PipelineLifecycleEvent::SinksCaughtUp {
                    stages: caught_up,
                }) = &row.payload
                {
                    catch_up = CatchUp::of(stages, caught_up);
                }
                continue;
            }
        };
        let Some((stage, stage_id)) = record
            .journal
            .stage
            .as_ref()
            .map(|stage| (stage.key.as_str(), stage.id))
        else {
            continue;
        };
        let event = &row.envelope.provenance.event;
        if let Some(sink) = observed.get_mut(stage) {
            if let ChainPayload::Execution(ExecutionPayload::EffectRecord(effect)) = &row.payload {
                sink.settled
                    .extend(event.causality.parent_ids.iter().copied());
                let succeeded = matches!(
                    effect.outcome,
                    EffectOutcomePayload::Succeeded { .. }
                        | EffectOutcomePayload::SucceededFact { .. }
                );
                if succeeded && event.replay_context.is_none() {
                    sink.made.insert(format!(
                        "{}/{}",
                        effect.cursor.input_seq, effect.cursor.effect_ordinal
                    ));
                }
            }
        }
        if record.journal.kind != RunJournalKind::Data
            || !matches!(event.event_kind, EventKind::Fact | EventKind::CompositeData)
        {
            continue;
        }
        for (sink, inputs) in &upstream {
            if inputs.reads(stage, stage_id, event) {
                if let Some(observed) = observed.get_mut(sink) {
                    observed.delivered.push(event.id);
                }
            }
        }
    }
    let sinks = stages
        .iter()
        .map(|stage| {
            let observed = observed.remove(stage).unwrap_or_default();
            let unsettled = observed
                .delivered
                .iter()
                .filter(|id| !observed.settled.contains(id))
                .count();
            SinkTally {
                stage: stage.clone(),
                made: observed.made.len() as u64,
                unsettled: unsettled as u64,
            }
        })
        .collect();
    Ok(RebuildTally { catch_up, sinks })
}
