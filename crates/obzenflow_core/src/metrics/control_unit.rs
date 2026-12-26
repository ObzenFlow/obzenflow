// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! This module contains the identity of one protected unit. The identity has the authored owner
//! of the policy and the surface that the policy protects.

use crate::event::context::{SimpleStageType, StageType};
use crate::event::EffectType;
use crate::{StageId, StageKey};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

/// `ControlSurface` is the surface that a policy protects. It serializes as `surface` and
/// `effect_type`, and `effect_type` is empty on `source_poll` and `ingress`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(try_from = "RawControlSurface")]
pub enum ControlSurface {
    SourcePoll,
    Ingress,
    #[non_exhaustive]
    Effect(EffectType),
    #[non_exhaustive]
    SinkDelivery(EffectType),
}

impl ControlSurface {
    /// `ControlSurface::of_call` returns the surface of a call that a stage of the kind
    /// `stage_type` makes. The call of a source is its poll. The call of a sink is its delivery.
    /// The call of each other stage is an effect of the type `effect_type`.
    pub fn of_call(stage_type: StageType, effect_type: &EffectType) -> Self {
        match stage_type.simple() {
            SimpleStageType::Source => Self::SourcePoll,
            SimpleStageType::Transform => Self::Effect(effect_type.clone()),
            SimpleStageType::Sink => Self::SinkDelivery(effect_type.clone()),
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::SourcePoll => "source_poll",
            Self::Ingress => "ingress",
            Self::Effect(_) => "effect",
            Self::SinkDelivery(_) => "sink_delivery",
        }
    }

    pub fn effect_type(&self) -> Option<&EffectType> {
        match self {
            Self::SourcePoll | Self::Ingress => None,
            Self::Effect(effect_type) | Self::SinkDelivery(effect_type) => Some(effect_type),
        }
    }

    /// `ControlSurface::effect_type_label` returns the value of the `effect_type` label.
    /// The value is empty on `source_poll` and `ingress`.
    pub fn effect_type_label(&self) -> &str {
        self.effect_type().map_or("", EffectType::as_str)
    }
}

impl Serialize for ControlSurface {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_struct("ControlSurface", 2)?;
        fields.serialize_field("surface", self.label())?;
        fields.serialize_field("effect_type", self.effect_type_label())?;
        fields.end()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawControlSurface {
    surface: RawSurface,
    effect_type: String,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RawSurface {
    SourcePoll,
    Ingress,
    Effect,
    SinkDelivery,
}

impl TryFrom<RawControlSurface> for ControlSurface {
    type Error = ControlSurfaceError;

    fn try_from(raw: RawControlSurface) -> Result<Self, Self::Error> {
        let has_effect_type = !raw.effect_type.is_empty();
        match (raw.surface, has_effect_type) {
            (RawSurface::SourcePoll, false) => Ok(Self::SourcePoll),
            (RawSurface::Ingress, false) => Ok(Self::Ingress),
            (RawSurface::Effect, true) => Ok(Self::Effect(EffectType::new(raw.effect_type))),
            (RawSurface::SinkDelivery, true) => {
                Ok(Self::SinkDelivery(EffectType::new(raw.effect_type)))
            }
            (RawSurface::SourcePoll, true) => Err(ControlSurfaceError::EffectTypeGiven {
                surface: "source_poll",
                effect_type: raw.effect_type,
            }),
            (RawSurface::Ingress, true) => Err(ControlSurfaceError::EffectTypeGiven {
                surface: "ingress",
                effect_type: raw.effect_type,
            }),
            (RawSurface::Effect, false) => {
                Err(ControlSurfaceError::EffectTypeMissing { surface: "effect" })
            }
            (RawSurface::SinkDelivery, false) => Err(ControlSurfaceError::EffectTypeMissing {
                surface: "sink_delivery",
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum ControlSurfaceError {
    #[error("the surface `{surface}` cannot have the effect type `{effect_type}`")]
    EffectTypeGiven {
        surface: &'static str,
        effect_type: String,
    },
    #[error("the surface `{surface}` must have an effect type")]
    EffectTypeMissing { surface: &'static str },
}

/// `ControlUnitOwner` is the authored stage or composite that owns the policy of a unit. All
/// generated members of a composite call the policy of the composite.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ControlUnitOwner {
    Stage(StageId),
    Composite(StageKey),
}

/// `ControlUnit` identifies one protected unit by the owner of its policy and the protected
/// surface. Each breaker, limiter and retry series reports one unit.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ControlUnit {
    pub owner: ControlUnitOwner,
    pub surface: ControlSurface,
}

impl ControlUnit {
    pub fn new(owner: ControlUnitOwner, surface: ControlSurface) -> Self {
        Self { owner, surface }
    }

    /// `ControlUnit::of_fact` returns the unit of a fact that the stage `stage_id` wrote for
    /// `unit`. A `stage_name` that differs from `unit` makes the composite `unit` the owner.
    pub fn of_fact(
        stage_id: StageId,
        stage_name: Option<&str>,
        unit: &StageKey,
        surface: &ControlSurface,
    ) -> Self {
        let owner = if stage_name.is_none_or(|name| name == unit.as_str()) {
            ControlUnitOwner::Stage(stage_id)
        } else {
            ControlUnitOwner::Composite(unit.clone())
        };
        Self::new(owner, surface.clone())
    }
}

/// `UnitActivity` is the kind of a wait or a probe on one protected unit. No journal fact holds
/// a wait or a probe that is in progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnitActivity {
    WaitingForLimiter,
    WaitingToRetry,
    WaitingForBreaker,
    ProbeInProgress,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::observability::{
        CircuitBreakerMeasurements, ObservationRecord, RateLimiterMeasurements,
    };
    use crate::event::payloads::execution_payload::{
        CircuitBreakerFact, RateLimiterFact, RateLimiterMode,
    };
    use crate::event::provenance::ControlAccounting;
    use serde::de::DeserializeOwned;
    use serde_json::{json, Value};

    fn forms() -> [ControlSurface; 4] {
        [
            ControlSurface::SourcePoll,
            ControlSurface::Ingress,
            ControlSurface::Effect("payment.authorize".into()),
            ControlSurface::SinkDelivery("obzenflow.console.output".into()),
        ]
    }

    fn carriers(surface: &ControlSurface) -> Vec<Value> {
        let unit = StageKey::from("authorize_payment");
        vec![
            serde_json::to_value(CircuitBreakerFact::HalfOpen {
                unit: unit.clone(),
                surface: surface.clone(),
                test_request_count: 1,
            })
            .unwrap(),
            serde_json::to_value(RateLimiterFact::ModeChange {
                unit: unit.clone(),
                surface: surface.clone(),
                mode_from: RateLimiterMode::Normal,
                mode_to: RateLimiterMode::Limiting,
                limit_rate: 4.0,
            })
            .unwrap(),
            serde_json::to_value(ObservationRecord::RateLimiterMeasurements(
                RateLimiterMeasurements {
                    unit: unit.clone(),
                    surface: surface.clone(),
                    capture: None,
                    events_total: 3,
                    delayed_total: 1,
                    tokens_consumed_total: 3.0,
                    delay_seconds_total: 0.5,
                    bucket_tokens: 1.0,
                    bucket_capacity: 2.0,
                    utilization: 0.5,
                },
            ))
            .unwrap(),
            serde_json::to_value(ObservationRecord::CircuitBreakerMeasurements(
                CircuitBreakerMeasurements {
                    unit,
                    surface: surface.clone(),
                    capture: None,
                    requests_total: 2,
                    successes_total: 1,
                    failures_total: 1,
                    slow_total: 0,
                    rejections_total: 0,
                    opened_total: 0,
                    consecutive_failures: 1,
                    time_closed_seconds: 1.0,
                    time_open_seconds: 0.0,
                    time_half_open_seconds: 0.0,
                },
            ))
            .unwrap(),
            serde_json::to_value(ControlAccounting::new(surface.clone())).unwrap(),
        ]
    }

    fn surface_of<T: DeserializeOwned>(
        value: Value,
        read: impl Fn(T) -> ControlSurface,
    ) -> ControlSurface {
        read(serde_json::from_value(value).unwrap())
    }

    #[test]
    fn control_surface_four_forms_returns_equal() {
        for surface in forms() {
            let [breaker, limiter, limiter_record, breaker_record, entry]: [Value; 5] =
                carriers(&surface).try_into().unwrap();
            for value in [&breaker, &limiter, &limiter_record, &breaker_record, &entry] {
                assert_eq!(value["surface"], json!(surface.label()));
                assert_eq!(value["effect_type"], json!(surface.effect_type_label()));
            }
            let read: [ControlSurface; 5] = [
                surface_of(breaker, |fact: CircuitBreakerFact| fact.surface().clone()),
                surface_of(limiter, |fact: RateLimiterFact| fact.surface().clone()),
                surface_of(limiter_record, |record: ObservationRecord| match record {
                    ObservationRecord::RateLimiterMeasurements(measurements) => {
                        measurements.surface
                    }
                    other => panic!("unexpected record {other:?}"),
                }),
                surface_of(breaker_record, |record: ObservationRecord| match record {
                    ObservationRecord::CircuitBreakerMeasurements(measurements) => {
                        measurements.surface
                    }
                    other => panic!("unexpected record {other:?}"),
                }),
                surface_of(entry, |entry: ControlAccounting| entry.surface),
            ];
            assert_eq!(read, std::array::from_fn(|_| surface.clone()));
        }
    }

    #[test]
    fn of_call_every_stage_type_decodes() {
        let effect_type = EffectType::new("payment.authorize");
        for (stage_type, surface, effect) in [
            (StageType::FiniteSource, "source_poll", ""),
            (StageType::InfiniteSource, "source_poll", ""),
            (StageType::Transform, "effect", "payment.authorize"),
            (StageType::Stateful, "effect", "payment.authorize"),
            (StageType::Join, "effect", "payment.authorize"),
            (StageType::Merge, "effect", "payment.authorize"),
            (StageType::Sink, "sink_delivery", "payment.authorize"),
        ] {
            let built = ControlSurface::of_call(stage_type, &effect_type);
            let encoded = serde_json::to_value(&built).unwrap();
            assert_eq!(
                encoded,
                json!({ "surface": surface, "effect_type": effect })
            );
            assert_eq!(
                serde_json::from_value::<ControlSurface>(encoded).unwrap(),
                built
            );
        }
    }

    #[test]
    fn control_surface_mismatched_pair_refused() {
        let mismatched = [
            ("source_poll", "payment.authorize"),
            ("ingress", "payment.authorize"),
            ("effect", ""),
            ("sink_delivery", ""),
        ];
        for (label, effect_type) in mismatched {
            let [breaker, limiter, limiter_record, breaker_record, entry]: [Value; 5] =
                carriers(&ControlSurface::Effect("payment.authorize".into()))
                    .try_into()
                    .unwrap();
            let refused = |mut value: Value, decode: fn(Value) -> bool| {
                value["surface"] = json!(label);
                value["effect_type"] = json!(effect_type);
                decode(value)
            };
            assert!(refused(breaker, |value| {
                serde_json::from_value::<CircuitBreakerFact>(value).is_err()
            }));
            assert!(refused(limiter, |value| {
                serde_json::from_value::<RateLimiterFact>(value).is_err()
            }));
            assert!(refused(limiter_record, |value| {
                serde_json::from_value::<ObservationRecord>(value).is_err()
            }));
            assert!(refused(breaker_record, |value| {
                serde_json::from_value::<ObservationRecord>(value).is_err()
            }));
            assert!(refused(entry, |value| {
                serde_json::from_value::<ControlAccounting>(value).is_err()
            }));
        }
    }
}
