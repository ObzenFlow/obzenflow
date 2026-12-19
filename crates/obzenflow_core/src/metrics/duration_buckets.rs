// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Counted durations at fixed bounds.

use crate::time::MetricsDuration;
use serde::{Deserialize, Serialize};

/// `DurationBuckets` holds the number of durations of one population at each bound of
/// `DurationBuckets::BOUNDS`. A duration counts at the first bound that is equal to or
/// longer than the duration. A duration longer than the last bound counts at no bound.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DurationBuckets {
    counts: [u64; DurationBuckets::LEN],
}

impl DurationBuckets {
    /// `DurationBuckets::LEN` is the number of bounds.
    pub const LEN: usize = 18;

    /// `DurationBuckets::BOUNDS` holds the upper bound of each bucket, shortest first.
    pub const BOUNDS: [MetricsDuration; Self::LEN] = [
        MetricsDuration::from_micros(100),
        MetricsDuration::from_micros(500),
        MetricsDuration::from_millis(1),
        MetricsDuration::from_millis(5),
        MetricsDuration::from_millis(10),
        MetricsDuration::from_millis(25),
        MetricsDuration::from_millis(50),
        MetricsDuration::from_millis(100),
        MetricsDuration::from_millis(250),
        MetricsDuration::from_millis(500),
        MetricsDuration::from_secs(1),
        MetricsDuration::from_millis(2_500),
        MetricsDuration::from_secs(5),
        MetricsDuration::from_secs(10),
        MetricsDuration::from_secs(30),
        MetricsDuration::from_secs(60),
        MetricsDuration::from_secs(300),
        MetricsDuration::from_secs(600),
    ];

    /// `DurationBuckets::from_counts` makes buckets that hold the given count at each bound.
    pub const fn from_counts(counts: [u64; Self::LEN]) -> Self {
        Self { counts }
    }

    /// `DurationBuckets::record` adds one to the count of the first bound that is equal to
    /// or longer than `duration`.
    pub fn record(&mut self, duration: MetricsDuration) {
        let nanos = duration.as_nanos();
        if let Some(index) = Self::BOUNDS
            .iter()
            .position(|bound| nanos <= bound.as_nanos())
        {
            self.counts[index] = self.counts[index].saturating_add(1);
        }
    }

    /// `DurationBuckets::merge` adds the count at each bound of `other` to the count at the
    /// same bound.
    pub fn merge(&mut self, other: &Self) {
        for (count, added) in self.counts.iter_mut().zip(other.counts) {
            *count = count.saturating_add(added);
        }
    }

    /// `DurationBuckets::counts` gives the count at each bound.
    pub fn counts(&self) -> &[u64; Self::LEN] {
        &self.counts
    }

    /// `DurationBuckets::total` gives the number of durations at or under the last bound.
    pub fn total(&self) -> u64 {
        self.counts
            .iter()
            .fold(0u64, |total, count| total.saturating_add(*count))
    }

    /// `DurationBuckets::cumulative` gives, at each bound, the number of durations at or
    /// under that bound.
    pub fn cumulative(&self) -> [u64; Self::LEN] {
        let mut running = 0u64;
        self.counts.map(|count| {
            running = running.saturating_add(count);
            running
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duration_buckets_exact_bound_counts_inclusive() {
        let mut buckets = DurationBuckets::default();
        for bound in DurationBuckets::BOUNDS {
            buckets.record(bound);
        }
        buckets.record(MetricsDuration::from_nanos(
            DurationBuckets::BOUNDS[0].as_nanos() + 1,
        ));
        buckets.record(MetricsDuration::from_secs(601));
        let mut expected = [1u64; DurationBuckets::LEN];
        expected[1] = 2;
        assert_eq!(buckets.counts(), &expected);
        assert_eq!(buckets.total(), DurationBuckets::LEN as u64 + 1);
        assert_eq!(
            buckets.cumulative()[DurationBuckets::LEN - 1],
            buckets.total()
        );
    }
}
