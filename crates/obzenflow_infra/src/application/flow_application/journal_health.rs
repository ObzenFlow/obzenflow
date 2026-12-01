// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::journal::factory::RunSubstrateState;
use obzenflow_core::metrics::{JournalMetricsSnapshot, JournalReaderPosition};
use obzenflow_runtime::messaging::{ReaderPositions, ReaderState};
use obzenflow_runtime::pipeline::RunJournals;
use obzenflow_runtime::runtime_config::schema::DEFAULT_OBSERVATION_EXPORT_INTERVAL_MS;
use obzenflow_runtime::runtime_config::FlowEffectiveConfig;
use std::time::Duration;

pub(super) struct JournalHealthSampler {
    journals: RunJournals,
    sync: Option<&'static str>,
    readers: Option<ReaderPositions>,
}

impl JournalHealthSampler {
    pub(super) fn new(journals: RunJournals, sync: Option<&'static str>) -> Self {
        Self {
            journals,
            sync,
            readers: None,
        }
    }

    pub(super) fn with_readers(mut self, readers: Option<ReaderPositions>) -> Self {
        self.readers = readers;
        self
    }

    pub(super) fn sample(&self) -> JournalMetricsSnapshot {
        let readers = self
            .readers
            .as_ref()
            .map(ReaderPositions::sample)
            .unwrap_or_default();
        let mut snapshot = JournalMetricsSnapshot {
            flow_id: Some(self.journals.flow_id),
            sync: self.sync.map(str::to_owned),
            ..JournalMetricsSnapshot::default()
        };
        let stage = self
            .journals
            .stage_journals
            .iter()
            .map(|(role, journal)| (role, journal.write_health()));
        let system = self
            .journals
            .system_journals
            .iter()
            .map(|(role, journal)| (role, journal.write_health()));
        for (role, health) in stage.chain(system) {
            if let Some(health) = health {
                snapshot.journals.insert(role.id, health);
                snapshot.run_journals.push(role.clone());
            }
        }
        snapshot.reader_positions = readers
            .into_iter()
            .filter_map(|sample| {
                let position = match sample.state {
                    ReaderState::Taken(taken) => taken,
                    ReaderState::Ended => {
                        snapshot.journals.get(&sample.journal_id)?.committed_records
                    }
                };
                Some(JournalReaderPosition {
                    journal_id: sample.journal_id,
                    reader: sample.reader,
                    position,
                })
            })
            .collect();
        snapshot
    }
}

pub(super) fn journal_sync(
    substrate: &RunSubstrateState,
    config: Option<&FlowEffectiveConfig>,
) -> Option<&'static str> {
    match substrate {
        RunSubstrateState::Durable(_) => config.map(|config| config.journal_sync().0.as_token()),
        RunSubstrateState::Ephemeral => None,
    }
}

pub(super) fn export_interval(config: Option<&FlowEffectiveConfig>) -> Duration {
    config.map_or(
        Duration::from_millis(DEFAULT_OBSERVATION_EXPORT_INTERVAL_MS),
        FlowEffectiveConfig::observation_export_interval,
    )
}
