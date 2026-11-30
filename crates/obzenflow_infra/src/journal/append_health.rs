// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::journal::JournalError;
use obzenflow_core::metrics::JournalWriteHealth;
use obzenflow_core::time::MetricsDuration;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

#[cfg(test)]
mod tests;

pub(crate) enum AppendOutcome {
    Committed {
        records: u64,
        frame_bytes: Option<u64>,
    },
    Failed,
    Indeterminate,
}

impl AppendOutcome {
    pub(crate) fn of<R>(
        result: &Result<R, JournalError>,
        records: u64,
        frame_bytes: Option<u64>,
    ) -> Self {
        match result {
            Ok(_) => Self::Committed {
                records,
                frame_bytes,
            },
            Err(JournalError::CommitIndeterminate { .. }) => Self::Indeterminate,
            Err(_) => Self::Failed,
        }
    }
}

#[derive(Clone)]
pub(crate) struct AppendHealth {
    shared: Arc<Mutex<JournalWriteHealth>>,
}

impl AppendHealth {
    pub(crate) fn open(committed_records: u64, committed_frame_bytes: Option<u64>) -> Self {
        Self {
            shared: Arc::new(Mutex::new(JournalWriteHealth {
                committed_records,
                committed_frame_bytes,
                appended_frame_bytes: committed_frame_bytes.map(|_| 0),
                ..JournalWriteHealth::default()
            })),
        }
    }

    pub(crate) fn sample(&self) -> JournalWriteHealth {
        *self.shared.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn settle(&self, started: Instant, outcome: AppendOutcome) {
        let duration = MetricsDuration::from_std(started.elapsed());
        let mut health = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        match outcome {
            AppendOutcome::Committed {
                records,
                frame_bytes,
            } => {
                health.committed_appends = health.committed_appends.saturating_add(1);
                health.committed_records = health.committed_records.saturating_add(records);
                health.appended_records = health.appended_records.saturating_add(records);
                if let Some(bytes) = frame_bytes {
                    health.committed_frame_bytes = health
                        .committed_frame_bytes
                        .map(|total| total.saturating_add(bytes));
                    health.appended_frame_bytes = health
                        .appended_frame_bytes
                        .map(|total| total.saturating_add(bytes));
                }
            }
            AppendOutcome::Failed => {
                health.failed_appends = health.failed_appends.saturating_add(1);
            }
            AppendOutcome::Indeterminate => {
                health.indeterminate_appends = health.indeterminate_appends.saturating_add(1);
            }
        }
        if let Some(count) = JournalWriteHealth::DURATION_BOUNDS
            .iter()
            .zip(health.append_duration_buckets.iter_mut())
            .find_map(|(bound, count)| (duration <= *bound).then_some(count))
        {
            *count = count.saturating_add(1);
        }
        health.append_duration_sum = health.append_duration_sum.saturating_add(duration);
    }
}
