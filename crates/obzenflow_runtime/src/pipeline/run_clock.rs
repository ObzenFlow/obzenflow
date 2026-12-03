// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// `RunClock` holds the start and the end of one run, as the pipeline records
/// them. A host reads it to show the time since the run started.
#[derive(Debug, Clone, Default)]
pub struct RunClock {
    started: Arc<OnceLock<Instant>>,
    finished: Arc<OnceLock<Instant>>,
}

impl RunClock {
    pub(crate) fn start_at(&self, instant: Instant) {
        self.started.get_or_init(|| instant);
    }

    pub(crate) fn finish_at(&self, instant: Instant) {
        if self.started.get().is_some() {
            self.finished.get_or_init(|| instant);
        }
    }

    pub(crate) fn started(&self) -> Option<Instant> {
        self.started.get().copied()
    }

    /// `RunClock::elapsed` gives the time since the run started, or the duration
    /// of the run after it ended. A run that did not start gives `None`.
    pub fn elapsed(&self) -> Option<Duration> {
        let started = self.started()?;
        let end = self.finished.get().copied().unwrap_or_else(Instant::now);
        Some(end.saturating_duration_since(started))
    }
}

#[cfg(test)]
mod tests {
    use super::RunClock;
    use std::time::{Duration, Instant};

    #[test]
    fn run_clock_before_start_returns_none() {
        let clock = RunClock::default();
        clock.finish_at(Instant::now());
        assert_eq!(clock.elapsed(), None);
    }

    #[test]
    fn run_clock_after_finish_returns_duration() {
        let clock = RunClock::default();
        let start = Instant::now();
        clock.start_at(start);
        clock
            .clone()
            .finish_at(start + Duration::from_millis(1_250));
        assert_eq!(clock.elapsed(), Some(Duration::from_millis(1_250)));
    }
}
