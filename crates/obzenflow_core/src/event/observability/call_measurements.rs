// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! This module contains the record of the physical calls of one unit.

use super::control_measurements::unit_fields;
use super::CaptureStamp;
use crate::metrics::{ControlSurface, DurationBuckets};
use crate::StageKey;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

/// `EffectCallMeasurements` holds the counts of the physical calls of one unit at one capture.
/// The runtime counts each call of a command, an AI stage and a sink. A record has `failed` only
/// after a call of the unit fails.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EffectCallMeasurements {
    pub unit: StageKey,
    #[serde(flatten)]
    pub surface: ControlSurface,
    #[serde(default)]
    pub capture: Option<CaptureStamp>,
    pub succeeded_total: u64,
    pub failed_total: u64,
    pub unresolved_total: u64,
    pub in_flight: u64,
    pub succeeded: CallDurations,
    #[serde(default)]
    pub failed: Option<Box<CallDurations>>,
    pub wait_seconds_total: f64,
}

impl EffectCallMeasurements {
    /// `EffectCallMeasurements::new` returns the record of a unit that made no call.
    pub fn new(unit: StageKey, surface: ControlSurface) -> Self {
        Self {
            unit,
            surface,
            capture: None,
            succeeded_total: 0,
            failed_total: 0,
            unresolved_total: 0,
            in_flight: 0,
            succeeded: CallDurations::default(),
            failed: None,
            wait_seconds_total: 0.0,
        }
    }

    /// `EffectCallMeasurements::ended` returns the number of calls that ended, by any outcome.
    pub fn ended(&self) -> u64 {
        self.succeeded_total
            .saturating_add(self.failed_total)
            .saturating_add(self.unresolved_total)
    }

    /// `EffectCallMeasurements::started` returns the number of calls that ended plus the number
    /// of calls in flight.
    pub fn started(&self) -> u64 {
        self.ended().saturating_add(self.in_flight)
    }

    /// `EffectCallMeasurements::supersedes` is true when the record has more started calls than
    /// `current`. When the two are equal, more ended calls decide, and then more wait seconds.
    /// Each change of the counts of a unit increases one of the three.
    pub fn supersedes(&self, current: &Self) -> bool {
        (self.started(), self.ended())
            .cmp(&(current.started(), current.ended()))
            .then(
                self.wait_seconds_total
                    .total_cmp(&current.wait_seconds_total),
            )
            .is_gt()
    }

    /// `EffectCallMeasurements::is_valid` is false when an object holds more durations than its
    /// total, when an object with no call has a duration, or when `failed` is present and no
    /// call failed.
    pub fn is_valid(&self) -> bool {
        self.wait_seconds_total.is_finite()
            && self.succeeded.is_valid(self.succeeded_total)
            && self
                .failed
                .as_ref()
                .is_none_or(|failed| self.failed_total > 0 && failed.is_valid(self.failed_total))
    }
}

/// `CallDurations` holds the counted durations of the calls of one unit that ended in the same
/// way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallDurations {
    pub duration_buckets: DurationBuckets,
    pub duration_seconds_total: f64,
}

impl CallDurations {
    fn is_valid(&self, calls: u64) -> bool {
        self.duration_seconds_total.is_finite()
            && self.duration_buckets.total() <= calls
            && (calls > 0 || self.duration_seconds_total == 0.0)
    }
}

impl Serialize for EffectCallMeasurements {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_struct("EffectCallMeasurements", 11)?;
        unit_fields(
            &mut fields,
            &self.unit,
            &self.surface,
            self.capture.as_ref(),
        )?;
        fields.serialize_field("succeeded_total", &self.succeeded_total)?;
        fields.serialize_field("failed_total", &self.failed_total)?;
        fields.serialize_field("unresolved_total", &self.unresolved_total)?;
        fields.serialize_field("in_flight", &self.in_flight)?;
        fields.serialize_field("succeeded", &self.succeeded)?;
        match &self.failed {
            Some(failed) => fields.serialize_field("failed", failed)?,
            None => fields.skip_field("failed")?,
        }
        fields.serialize_field("wait_seconds_total", &self.wait_seconds_total)?;
        fields.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::observability::ObservationRecord;
    use crate::time::MetricsDuration;

    fn durations(calls: u64, seconds: f64) -> CallDurations {
        let mut duration_buckets = DurationBuckets::default();
        for _ in 0..calls {
            duration_buckets.record(MetricsDuration::from_millis(40));
        }
        CallDurations {
            duration_buckets,
            duration_seconds_total: seconds,
        }
    }

    fn record() -> EffectCallMeasurements {
        EffectCallMeasurements {
            succeeded_total: 2,
            succeeded: durations(2, 0.08),
            failed_total: 1,
            failed: Some(Box::new(durations(1, 0.04))),
            ..EffectCallMeasurements::new(
                "authorize_payment".into(),
                ControlSurface::Effect("payment.authorize".into()),
            )
        }
    }

    #[test]
    fn call_measurements_unbalanced_object_refused() {
        assert!(record().is_valid());
        for unbalanced in [
            EffectCallMeasurements {
                succeeded: durations(3, 0.12),
                ..record()
            },
            EffectCallMeasurements {
                succeeded_total: 0,
                succeeded: durations(0, 0.08),
                ..record()
            },
            EffectCallMeasurements {
                failed_total: 0,
                failed: Some(Box::default()),
                ..record()
            },
        ] {
            assert!(!unbalanced.is_valid(), "{unbalanced:?}");
        }
    }

    #[test]
    fn call_measurements_longer_wait_supersedes() {
        let waited = EffectCallMeasurements {
            wait_seconds_total: 4.0,
            ..record()
        };
        assert!(waited.supersedes(&record()));
        assert!(!record().supersedes(&waited));
    }

    #[test]
    fn call_measurements_json_matches_literal() {
        let mut buckets = [0; DurationBuckets::LEN];
        buckets[14] = 1;
        let answered = EffectCallMeasurements {
            succeeded_total: 1,
            succeeded: CallDurations {
                duration_buckets: DurationBuckets::from_counts(buckets),
                duration_seconds_total: 14.862417,
            },
            ..EffectCallMeasurements::new(
                "digest".into(),
                ControlSurface::Effect("obzenflow.ai.chat_completion".into()),
            )
        };
        let literal = serde_json::json!({
            "observation_type": "effect_call_measurements",
            "unit": "digest",
            "surface": "effect",
            "effect_type": "obzenflow.ai.chat_completion",
            "succeeded_total": 1,
            "failed_total": 0,
            "unresolved_total": 0,
            "in_flight": 0,
            "succeeded": {
                "duration_buckets": [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0],
                "duration_seconds_total": 14.862417,
            },
            "wait_seconds_total": 0.0,
        });
        let saved =
            serde_json::to_value(ObservationRecord::EffectCallMeasurements(answered.clone()))
                .unwrap();
        assert_eq!(saved, literal);
        let ObservationRecord::EffectCallMeasurements(restored) =
            serde_json::from_value(saved).unwrap()
        else {
            panic!("the record of a unit changed its kind");
        };
        assert_eq!(restored, answered);
    }
}
