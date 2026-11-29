// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Effect-result payloads for replay-safe user effects.

use crate::event::ChainPayload;
use std::fmt;

use crate::event::types::{EventId, EventType};
use crate::TypedPayload;
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

pub const EFFECT_EXECUTION_SUCCEEDED_EVENT_TYPE: &str = "effect.execution_succeeded";
pub const CAPTURE_EVENT_TYPE: &str = "effect.value_captured";
/// Descriptor type of the record an `fx.capture` call writes.
pub const CAPTURE_EFFECT_TYPE: &str = "obzenflow.capture";
/// Descriptor type of the record a stage with an effect runtime writes for an
/// input it settles with no effect, capture or fact.
pub const SETTLEMENT_EFFECT_TYPE: &str = "obzenflow.settlement";
pub const EFFECT_ATTEMPT_STARTED_EVENT_TYPE: &str = "obzenflow.effect_attempt_started";
pub const EFFECT_RECOVERY_ABANDONED_EVENT_TYPE: &str = "obzenflow.effect_recovery_abandoned";

macro_rules! string_newtype {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                self.0.as_str()
            }

            pub fn len(&self) -> usize {
                self.0.len()
            }

            pub fn is_empty(&self) -> bool {
                self.0.is_empty()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self::new(value)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self::new(value)
            }
        }

        impl PartialEq<&str> for $name {
            fn eq(&self, other: &&str) -> bool {
                self.as_str() == *other
            }
        }

        impl PartialEq<$name> for &str {
            fn eq(&self, other: &$name) -> bool {
                *self == other.as_str()
            }
        }
    };
}

macro_rules! u32_newtype {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(u32);

        impl $name {
            pub const fn new(value: u32) -> Self {
                Self(value)
            }

            pub const fn get(self) -> u32 {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl From<u32> for $name {
            fn from(value: u32) -> Self {
                Self::new(value)
            }
        }

        impl PartialEq<u32> for $name {
            fn eq(&self, other: &u32) -> bool {
                self.0 == *other
            }
        }

        impl PartialEq<$name> for u32 {
            fn eq(&self, other: &$name) -> bool {
                *self == other.0
            }
        }
    };
}

string_newtype!(
    RecordedFlowId,
    "Flow id whose journaled effect records are being replayed."
);
string_newtype!(
    EffectStageKey,
    "Stage key component of an effect replay cursor."
);
string_newtype!(EffectType, "Stable effect declaration name.");

impl EffectType {
    /// Whether this names an `fx.capture` record.
    pub fn is_capture(&self) -> bool {
        self.as_str() == CAPTURE_EFFECT_TYPE
    }

    /// Whether this names the record of an input settled without an action.
    pub fn is_settlement(&self) -> bool {
        self.as_str() == SETTLEMENT_EFFECT_TYPE
    }
}
string_newtype!(
    EffectLabel,
    "Per-call effect label included in descriptor drift checks."
);
string_newtype!(
    StageLogicVersion,
    "Stage logic version included in effect descriptor drift checks."
);
string_newtype!(
    CanonicalInputHash,
    "Stable hash of an effect's canonical input material."
);
string_newtype!(
    EffectFailureKind,
    "Stable classification for a recorded effect failure."
);
string_newtype!(
    EffectFailureSource,
    "Stable label for the component that caused a recorded effect failure."
);
string_newtype!(
    EffectFailureCode,
    "Stable machine-readable reason for a recorded effect failure."
);

/// Stage input position captured in an effect replay cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EffectInputPosition(u64);

impl EffectInputPosition {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for EffectInputPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl From<u64> for EffectInputPosition {
    fn from(value: u64) -> Self {
        Self::new(value)
    }
}

impl PartialEq<u64> for EffectInputPosition {
    fn eq(&self, other: &u64) -> bool {
        self.0 == *other
    }
}

impl PartialEq<EffectInputPosition> for u64 {
    fn eq(&self, other: &EffectInputPosition) -> bool {
        *self == other.0
    }
}

u32_newtype!(
    EffectOrdinal,
    "Per-input position of an fx.perform or fx.capture call."
);
u32_newtype!(
    EffectAttemptOrdinal,
    "One-based runtime-authorised execution attempt for one effect cursor."
);
u32_newtype!(
    EffectSchemaVersion,
    "Schema version of an effect declaration."
);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EffectCursor {
    pub recorded_flow_id: RecordedFlowId,
    pub stage_key: EffectStageKey,
    pub input_seq: EffectInputPosition,
    pub effect_ordinal: EffectOrdinal,
}

impl EffectCursor {
    pub fn new(
        recorded_flow_id: impl Into<RecordedFlowId>,
        stage_key: impl Into<EffectStageKey>,
        input_seq: impl Into<EffectInputPosition>,
        effect_ordinal: impl Into<EffectOrdinal>,
    ) -> Self {
        Self {
            recorded_flow_id: recorded_flow_id.into(),
            stage_key: stage_key.into(),
            input_seq: input_seq.into(),
            effect_ordinal: effect_ordinal.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectDescriptor {
    pub effect_type: EffectType,
    pub label: EffectLabel,
    pub schema_version: EffectSchemaVersion,
    pub stage_logic_version: StageLogicVersion,
    pub canonical_input_hash: CanonicalInputHash,
    pub binding: crate::effect_binding::EffectBindingIdentity,
}

impl EffectDescriptor {
    pub fn new(
        effect_type: impl Into<EffectType>,
        label: impl Into<EffectLabel>,
        schema_version: impl Into<EffectSchemaVersion>,
        stage_logic_version: impl Into<StageLogicVersion>,
        canonical_input_hash: impl Into<CanonicalInputHash>,
    ) -> Self {
        Self::with_binding(
            effect_type,
            label,
            schema_version,
            stage_logic_version,
            canonical_input_hash,
            crate::effect_binding::EffectBindingIdentity::Portless,
        )
    }

    pub fn with_binding(
        effect_type: impl Into<EffectType>,
        label: impl Into<EffectLabel>,
        schema_version: impl Into<EffectSchemaVersion>,
        stage_logic_version: impl Into<StageLogicVersion>,
        canonical_input_hash: impl Into<CanonicalInputHash>,
        binding: crate::effect_binding::EffectBindingIdentity,
    ) -> Self {
        Self {
            effect_type: effect_type.into(),
            label: label.into(),
            schema_version: schema_version.into(),
            stage_logic_version: stage_logic_version.into(),
            canonical_input_hash: canonical_input_hash.into(),
            binding,
        }
    }
}

/// Stable hash of the effect descriptor used to reject replay drift.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EffectDescriptorHash(String);

impl EffectDescriptorHash {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Display for EffectDescriptorHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<String> for EffectDescriptorHash {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for EffectDescriptorHash {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

/// Position of one fact inside a multi-fact effect outcome group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OutcomeFactOrdinal(u32);

impl OutcomeFactOrdinal {
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for OutcomeFactOrdinal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl From<u32> for OutcomeFactOrdinal {
    fn from(value: u32) -> Self {
        Self::new(value)
    }
}

/// Total number of facts in a multi-fact effect outcome group (FLOWIP-120q).
///
/// Stamped on every fact of the group so a reader can prove the group is
/// complete. Sizing the completeness check to this recorded count, rather than
/// to the number of records present, is what lets a group missing its
/// highest-ordinal fact be detected instead of passing as a smaller group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OutcomeFactCount(u32);

impl OutcomeFactCount {
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for OutcomeFactCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl From<u32> for OutcomeFactCount {
    fn from(value: u32) -> Self {
        Self::new(value)
    }
}

impl TryFrom<usize> for OutcomeFactOrdinal {
    type Error = std::num::TryFromIntError;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Ok(Self::new(u32::try_from(value)?))
    }
}

/// Deterministic identifier shared by every fact from the same effect outcome.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EffectOutcomeGroupId(String);

impl EffectOutcomeGroupId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Display for EffectOutcomeGroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<String> for EffectOutcomeGroupId {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for EffectOutcomeGroupId {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

/// Whether an effect-provenance fact is a reserved framework row or a user fact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectFactOwner {
    #[default]
    User,
    Framework,
}

impl<'de> Deserialize<'de> for EffectFactOwner {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct EffectFactOwnerVisitor;

        impl Visitor<'_> for EffectFactOwnerVisitor {
            type Value = EffectFactOwner;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("`user`, `framework`, or legacy framework-owned boolean")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(if value {
                    EffectFactOwner::Framework
                } else {
                    EffectFactOwner::User
                })
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                match value {
                    "user" => Ok(EffectFactOwner::User),
                    "framework" => Ok(EffectFactOwner::Framework),
                    other => Err(E::unknown_variant(other, &["user", "framework"])),
                }
            }
        }

        deserializer.deserialize_any(EffectFactOwnerVisitor)
    }
}

impl EffectFactOwner {
    pub const fn is_user(&self) -> bool {
        matches!(self, Self::User)
    }

    pub const fn is_framework(&self) -> bool {
        matches!(self, Self::Framework)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryDisposition {
    Retryable,
    #[default]
    NotRetryable,
}

impl<'de> Deserialize<'de> for RetryDisposition {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct RetryDispositionVisitor;

        impl Visitor<'_> for RetryDispositionVisitor {
            type Value = RetryDisposition;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("`retryable`, `not_retryable`, or legacy retryable boolean")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(RetryDisposition::from_bool(value))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                match value {
                    "retryable" => Ok(RetryDisposition::Retryable),
                    "not_retryable" => Ok(RetryDisposition::NotRetryable),
                    other => Err(E::unknown_variant(other, &["retryable", "not_retryable"])),
                }
            }
        }

        deserializer.deserialize_any(RetryDispositionVisitor)
    }
}

impl RetryDisposition {
    pub const fn from_bool(value: bool) -> Self {
        if value {
            Self::Retryable
        } else {
            Self::NotRetryable
        }
    }

    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::Retryable)
    }
}

/// Structured, policy-neutral cause attached to a recorded effect failure when
/// execution was rejected by a component other than the effect port itself,
/// for example a middleware guarding the effect boundary. `source` is the
/// rejecting component's label and `code` is a stable machine-readable reason.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectFailureCause {
    pub source: EffectFailureSource,
    pub code: EffectFailureCode,
}

/// Replay-stable structured detail for generic effect failures whose message
/// is diagnostic only and must never become a parsing authority.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EffectFailureDetail {
    /// The selected live/recorded target disagreed with credential-free
    /// binding evidence. The physical shape predates FLOWIP-132a; values that
    /// could disclose target or provider configuration are fixed sentinels.
    PortBindingInvariantViolation {
        port: String,
        expected: String,
        observed: String,
    },
    /// A source read failed. The source reports this diagnostic for it, live and
    /// when it rebuilds the read from its record.
    SourceRead(SourceReadFailure),
}

/// `SourceReadFailure` is the diagnostic that a source reports for a failed read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceReadFailure {
    pub category: super::execution_payload::SourcePollErrorKind,
    pub continuation: super::execution_payload::SourcePollContinuation,
    pub diagnostic: super::source_diagnostic::SourceDiagnostic,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum EffectOutcomePayload {
    Succeeded {
        output: Value,
    },
    SucceededFact {
        event_kind: super::chain_payload::EventKind,
        event_type: EventType,
        payload_schema_version: std::num::NonZeroU32,
        output: Value,
        outcome_fact_ordinal: OutcomeFactOrdinal,
        /// Cardinality of the outcome group this fact belongs to (FLOWIP-120q).
        /// Every fact of one effect outcome carries the same count.
        outcome_fact_count: OutcomeFactCount,
    },
    Failed {
        error_type: EffectFailureKind,
        error_message: String,
        #[serde(default, alias = "retryable")]
        retry: RetryDisposition,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<EffectFailureCause>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<EffectFailureDetail>,
    },
}

/// Durable admission cut for a possible effect execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectAttemptStarted {
    pub cursor: EffectCursor,
    pub descriptor_hash: EffectDescriptorHash,
    pub effect_type: EffectType,
    pub attempt: EffectAttemptOrdinal,
    pub outcome_group_id: EffectOutcomeGroupId,
    pub causal_input_id: EventId,
}

impl TypedPayload for EffectAttemptStarted {
    const EVENT_TYPE: &'static str = "obzenflow.effect_attempt_started";
    const SCHEMA_VERSION: u32 = 1;
    const EVENT_KIND: crate::event::payloads::chain_payload::EventKind =
        crate::event::payloads::chain_payload::EventKind::Execution;

    fn into_chain_payload(self) -> Result<ChainPayload, serde_json::Error> {
        Ok(ChainPayload::Execution(
            super::execution_payload::ExecutionPayload::EffectAttemptStarted(self),
        ))
    }
    fn accepts_payload(payload: &ChainPayload) -> bool {
        matches!(
            payload,
            ChainPayload::Execution(
                super::execution_payload::ExecutionPayload::EffectAttemptStarted(_)
            )
        )
    }
}

/// Logical terminal that records a recovery decision without claiming a new
/// physical effect result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectRecoveryAbandoned {
    pub cursor: EffectCursor,
    pub descriptor_hash: EffectDescriptorHash,
    pub effect_type: EffectType,
    pub outcome_group_id: EffectOutcomeGroupId,
    pub highest_started_attempt: EffectAttemptOrdinal,
    pub causal_input_id: EventId,
    pub cause: EffectFailureCause,
    pub message: String,
    pub retry: RetryDisposition,
}

impl TypedPayload for EffectRecoveryAbandoned {
    const EVENT_TYPE: &'static str = "obzenflow.effect_recovery_abandoned";
    const SCHEMA_VERSION: u32 = 1;
    const EVENT_KIND: crate::event::payloads::chain_payload::EventKind =
        crate::event::payloads::chain_payload::EventKind::Execution;

    fn into_chain_payload(self) -> Result<ChainPayload, serde_json::Error> {
        Ok(ChainPayload::Execution(
            super::execution_payload::ExecutionPayload::EffectRecoveryAbandoned(self),
        ))
    }
    fn accepts_payload(payload: &ChainPayload) -> bool {
        matches!(
            payload,
            ChainPayload::Execution(
                super::execution_payload::ExecutionPayload::EffectRecoveryAbandoned(_)
            )
        )
    }
}

/// Evidence observed by the runtime for this invocation. These variants carry
/// no permission to invoke an effect or repeat an attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "observation", rename_all = "snake_case", deny_unknown_fields)]
pub enum EffectObservation {
    ExecutionRejected {},
    ExecutionFailed {
        authority: EffectFailureAuthority,
        external_completion: ExternalCompletion,
    },
    /// The port returned successfully; local replayable-outcome preparation failed.
    OutcomePreparationFailed {},
    ExecutionUnresolved {
        reason: EffectUnresolvedReason,
        external_completion: ExternalCompletion,
    },
    ExecutionSucceeded {
        authority: EffectSuccessAuthority,
    },
    ValueCaptured {},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectFailureAuthority {
    PortReturn,
    TransactionalSettlement,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectSuccessAuthority {
    PortReturn,
    TransactionalSettlement,
}

/// A returned error or missing settlement cannot establish external completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalCompletion {
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectPortReturn {
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case", deny_unknown_fields)]
pub enum EffectUnresolvedReason {
    MissingTransactionalSettlement {
        port_return: EffectPortReturn,
    },
    RecoveryAbandoned {
        admission_event_id: EventId,
        attempt: EffectAttemptOrdinal,
    },
}

impl EffectObservation {
    pub const fn returned_failure() -> Self {
        Self::ExecutionFailed {
            authority: EffectFailureAuthority::PortReturn,
            external_completion: ExternalCompletion::Unknown,
        }
    }
    pub const fn returned_success() -> Self {
        Self::ExecutionSucceeded {
            authority: EffectSuccessAuthority::PortReturn,
        }
    }
    pub const fn settled_failure() -> Self {
        Self::ExecutionFailed {
            authority: EffectFailureAuthority::TransactionalSettlement,
            external_completion: ExternalCompletion::Unknown,
        }
    }
    pub const fn settled_success() -> Self {
        Self::ExecutionSucceeded {
            authority: EffectSuccessAuthority::TransactionalSettlement,
        }
    }
    pub const fn event_type(&self) -> &'static str {
        match self {
            Self::ExecutionRejected {} => "effect.execution_rejected",
            Self::ExecutionFailed { .. } => "effect.execution_failed",
            Self::OutcomePreparationFailed {} => "effect.outcome_preparation_failed",
            Self::ExecutionUnresolved { .. } => "effect.execution_unresolved",
            Self::ExecutionSucceeded { .. } => EFFECT_EXECUTION_SUCCEEDED_EVENT_TYPE,
            Self::ValueCaptured {} => CAPTURE_EVENT_TYPE,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectRecord {
    pub observation: EffectObservation,
    pub cursor: EffectCursor,
    pub descriptor_hash: EffectDescriptorHash,
    pub descriptor: EffectDescriptor,
    pub outcome: EffectOutcomePayload,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<EffectFactOrigin>,
    #[serde(default, skip_serializing_if = "CallKind::is_command")]
    pub call: CallKind,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_request"
    )]
    pub request: Option<Value>,
}

/// `CallKind` shows if an effect record answers a command that a stage performs or a
/// query that a source asks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallKind {
    #[default]
    Command,
    Query,
}

impl CallKind {
    fn is_command(&self) -> bool {
        matches!(self, Self::Command)
    }
}

fn present_request<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

/// `QUERY_ANSWERED_EVENT_TYPE` is the event type of a query that its system answered.
pub const QUERY_ANSWERED_EVENT_TYPE: &str = "query.answered";

/// `QUERY_FAILED_EVENT_TYPE` is the event type of a query that failed.
pub const QUERY_FAILED_EVENT_TYPE: &str = "query.failed";

/// Replay identity for an effect-produced fact.
///
/// Vector clocks and event causality explain what happened-before what.
/// `EffectProvenance` explains which effect call this fact satisfies during
/// replay. It keeps the effect cursor, descriptor, and multi-fact outcome group
/// outside the domain payload while still letting `fx.perform` find and validate
/// the recorded fact.
/// How an effect outcome fact came to exist.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EffectFactOrigin {
    /// The effect port executed and produced this outcome.
    Effect,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectProvenance {
    /// Deterministic position of the `fx.perform` call that authored this fact.
    pub cursor: EffectCursor,
    /// Hash of the effect descriptor expected during replay.
    pub descriptor_hash: EffectDescriptorHash,
    /// Descriptor material retained so replay can diagnose hash drift loudly.
    pub descriptor: EffectDescriptor,
    /// One-based effect-execution attempt that produced this terminal. Older
    /// records and zero-attempt logical terminals decode as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<EffectAttemptOrdinal>,
    /// Fact position inside the effect outcome group. Reserved framework rows
    /// do not set this; user-authored effect outcome facts must set it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome_fact_ordinal: Option<OutcomeFactOrdinal>,
    /// Cardinality of the effect outcome group (FLOWIP-120q). Set on the same
    /// user-authored outcome facts that set `outcome_fact_ordinal`; reserved
    /// framework rows leave it `None`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome_fact_count: Option<OutcomeFactCount>,
    /// Deterministic id shared by every fact from the same effect outcome.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_id: Option<EffectOutcomeGroupId>,
    /// Distinguishes reserved framework rows from user-visible outcome facts.
    #[serde(
        default,
        alias = "framework_owned",
        skip_serializing_if = "EffectFactOwner::is_user"
    )]
    pub fact_owner: EffectFactOwner,
    /// Origin marker for an effect-authored outcome group. Excluded from
    /// descriptor identity by construction; `None` on older journals and
    /// reserved framework rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<EffectFactOrigin>,
    /// The key the call sent for its system to deduplicate by, on a call
    /// whose port method takes one. Excluded from descriptor identity, since
    /// the request it derives from already is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<IdempotencyKey>,
}

/// The key a system deduplicates a repeated call by, derived from the
/// request's business identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct IdempotencyKey(pub String);

/// `EffectGuarantee` tells how many times one call through a port method can
/// change external data, such as a file or a database table. For an
/// `exactly_once` method, it also tells if the method takes an idempotency key or
/// a commit handle. `#[port]` selects it from the `#[effect]` attribute and the
/// parameters of the method, and the run manifest records it for each effectful
/// stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectGuarantee {
    /// The port method declares `exactly_once` and takes no idempotency key and no
    /// commit handle.
    ExactlyOnceIdempotent,
    /// The port method declares `exactly_once` and takes an idempotency key.
    ExactlyOnceKeyed,
    /// The port method declares `exactly_once` and takes a commit handle.
    ExactlyOnceTransactional,
    /// The port method declares `at_least_once`.
    AtLeastOnce,
    /// The port method declares `at_most_once`.
    AtMostOnce,
}

impl EffectGuarantee {
    /// `word` returns the guarantee as a port author writes it in `#[effect]`,
    /// for example `exactly_once`.
    pub const fn word(self) -> &'static str {
        match self {
            Self::ExactlyOnceIdempotent
            | Self::ExactlyOnceKeyed
            | Self::ExactlyOnceTransactional => "exactly_once",
            Self::AtLeastOnce => "at_least_once",
            Self::AtMostOnce => "at_most_once",
        }
    }
}

impl fmt::Display for EffectGuarantee {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.word())
    }
}

impl EffectProvenance {
    pub fn from_record(record: &EffectRecord, fact_owner: EffectFactOwner) -> Self {
        Self {
            cursor: record.cursor.clone(),
            descriptor_hash: record.descriptor_hash.clone(),
            descriptor: record.descriptor.clone(),
            attempt: None,
            outcome_fact_ordinal: None,
            outcome_fact_count: None,
            group_id: Some(effect_outcome_group_id(&record.cursor)),
            fact_owner,
            origin: record.origin.clone(),
            idempotency_key: None,
        }
    }
}

pub fn effect_outcome_group_id(cursor: &EffectCursor) -> EffectOutcomeGroupId {
    EffectOutcomeGroupId::new(format!(
        "effect-outcome:v1:{}:{}:{}:{}:{}:{}",
        cursor.recorded_flow_id.len(),
        cursor.recorded_flow_id.as_str(),
        cursor.stage_key.len(),
        cursor.stage_key.as_str(),
        cursor.input_seq.get(),
        cursor.effect_ordinal.get()
    ))
}

pub fn effect_escape_controls_group_id(
    cursor: &EffectCursor,
    attempt: EffectAttemptOrdinal,
) -> EffectOutcomeGroupId {
    EffectOutcomeGroupId::new(format!(
        "effect-escape-controls:v1:{}:{}:{}:{}:{}:{}:{}",
        cursor.recorded_flow_id.len(),
        cursor.recorded_flow_id.as_str(),
        cursor.stage_key.len(),
        cursor.stage_key.as_str(),
        cursor.input_seq.get(),
        cursor.effect_ordinal.get(),
        attempt.get()
    ))
}

/// The atomic group of recovery rows a call commits before its `wait`th wait,
/// counted from 1.
pub fn effect_recovery_progress_group_id(cursor: &EffectCursor, wait: u32) -> EffectOutcomeGroupId {
    EffectOutcomeGroupId::new(format!(
        "{EFFECT_RECOVERY_PROGRESS_GROUP_PREFIX}{}:{}:{}:{}:{}:{}:{}",
        cursor.recorded_flow_id.len(),
        cursor.recorded_flow_id.as_str(),
        cursor.stage_key.len(),
        cursor.stage_key.as_str(),
        cursor.input_seq.get(),
        cursor.effect_ordinal.get(),
        wait
    ))
}

/// The prefix every recovery progress group id starts with.
pub const EFFECT_RECOVERY_PROGRESS_GROUP_PREFIX: &str = "effect-recovery-progress:v1:";

impl EffectRecord {
    /// `event_type` returns the event type of the record. The event type of a query
    /// record is `query.answered` or `query.failed`.
    pub fn event_type(&self) -> &'static str {
        match (self.call, &self.outcome) {
            (CallKind::Command, _) => self.observation.event_type(),
            (CallKind::Query, EffectOutcomePayload::Failed { .. }) => QUERY_FAILED_EVENT_TYPE,
            (CallKind::Query, _) => QUERY_ANSWERED_EVENT_TYPE,
        }
    }

    /// `is_query` returns true if this record answers a query.
    pub fn is_query(&self) -> bool {
        self.call == CallKind::Query
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.is_query() != self.request.is_some() {
            return Err("a query record holds its request, and no other record holds one");
        }
        let capture =
            self.descriptor.effect_type.is_capture() || self.descriptor.effect_type.is_settlement();
        let valid = match (&self.observation, &self.outcome) {
            (EffectObservation::ValueCaptured {}, EffectOutcomePayload::Succeeded { .. }) => {
                capture
            }
            (
                EffectObservation::ExecutionSucceeded { .. },
                EffectOutcomePayload::Succeeded { .. } | EffectOutcomePayload::SucceededFact { .. },
            ) => !capture,
            (
                EffectObservation::ExecutionRejected {}
                | EffectObservation::ExecutionFailed { .. }
                | EffectObservation::OutcomePreparationFailed {}
                | EffectObservation::ExecutionUnresolved { .. },
                EffectOutcomePayload::Failed { .. },
            ) => !capture,
            _ => false,
        };
        if !valid {
            return Err(
                "event descriptor does not match payload: contradictory effect observation",
            );
        }
        if let EffectObservation::ExecutionUnresolved {
            reason: EffectUnresolvedReason::RecoveryAbandoned { attempt, .. },
            ..
        } = &self.observation
        {
            if attempt.get() == 0 {
                return Err("recovery abandonment requires an earlier admission");
            }
        }
        Ok(())
    }
}

pub fn is_framework_effect_event_type(event_type: &str) -> bool {
    matches!(
        event_type,
        "effect.execution_rejected"
            | "effect.execution_failed"
            | "effect.outcome_preparation_failed"
            | "effect.execution_unresolved"
            | "effect.execution_succeeded"
            | "effect.value_captured"
            | QUERY_ANSWERED_EVENT_TYPE
            | QUERY_FAILED_EVENT_TYPE
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keyed_guarantee_serializes_exactly_once_keyed() {
        let json = serde_json::to_value(EffectGuarantee::ExactlyOnceKeyed).unwrap();
        assert_eq!(json, "exactly_once_keyed");
        let read: EffectGuarantee = serde_json::from_value(json).unwrap();
        assert_eq!(read, EffectGuarantee::ExactlyOnceKeyed);
        assert_eq!(
            serde_json::to_value(EffectGuarantee::ExactlyOnceIdempotent).unwrap(),
            "exactly_once_idempotent"
        );
        assert_eq!(
            serde_json::to_value(EffectGuarantee::ExactlyOnceTransactional).unwrap(),
            "exactly_once_transactional"
        );
    }

    #[test]
    fn keyed_guarantee_word_returns_exactly_once() {
        assert_eq!(EffectGuarantee::ExactlyOnceKeyed.word(), "exactly_once");
        assert_eq!(
            EffectGuarantee::ExactlyOnceIdempotent.word(),
            "exactly_once"
        );
        assert_eq!(
            EffectGuarantee::ExactlyOnceTransactional.word(),
            "exactly_once"
        );
        assert_eq!(
            EffectGuarantee::ExactlyOnceKeyed.to_string(),
            "exactly_once"
        );
    }

    fn effect_record(cursor: EffectCursor) -> EffectRecord {
        EffectRecord {
            observation:
                crate::event::payloads::effect_payload::EffectObservation::returned_success(),
            cursor,
            descriptor_hash: "hash".into(),
            descriptor: EffectDescriptor::new("test.effect", "test", 1, "v1", "input"),
            outcome: EffectOutcomePayload::Succeeded {
                output: json!({"ok": true}),
            },
            origin: None,
            call: CallKind::Command,
            request: None,
        }
    }

    #[test]
    fn query_record_names_follow_outcome() {
        let mut record = effect_record(EffectCursor::new("flow", "stage", 1, 0));
        record.call = CallKind::Query;
        record.request = Some(json!({"after": null}));
        assert_eq!(record.event_type(), QUERY_ANSWERED_EVENT_TYPE);
        record.observation = EffectObservation::returned_failure();
        record.outcome = EffectOutcomePayload::Failed {
            error_type: "rate_limited".into(),
            error_message: String::new(),
            retry: RetryDisposition::Retryable,
            cause: None,
            detail: None,
        };
        assert_eq!(record.event_type(), QUERY_FAILED_EVENT_TYPE);
        assert!(is_framework_effect_event_type(record.event_type()));
    }

    #[test]
    fn terminal_names_follow_typed_evidence_and_reject_contradictions() {
        let failure = EffectOutcomePayload::Failed {
            // Open dependency codes and diagnostic prose carry no occurrence authority.
            error_type: "anything_including_recovery_abandoned".into(),
            error_message: "success timeout rejected".into(),
            retry: RetryDisposition::NotRetryable,
            cause: None,
            detail: None,
        };
        for (observation, expected) in [
            (
                EffectObservation::ExecutionRejected {},
                "effect.execution_rejected",
            ),
            (
                EffectObservation::returned_failure(),
                "effect.execution_failed",
            ),
            (
                EffectObservation::settled_failure(),
                "effect.execution_failed",
            ),
            (
                EffectObservation::OutcomePreparationFailed {},
                "effect.outcome_preparation_failed",
            ),
            (
                EffectObservation::ExecutionUnresolved {
                    reason: EffectUnresolvedReason::MissingTransactionalSettlement {
                        port_return: EffectPortReturn::Succeeded,
                    },
                    external_completion: ExternalCompletion::Unknown,
                },
                "effect.execution_unresolved",
            ),
        ] {
            let mut record = effect_record(EffectCursor::new("flow", "stage", 1, 0));
            record.observation = observation;
            assert!(
                record.validate().is_err(),
                "failure evidence cannot accompany a success body"
            );
            record.outcome = failure.clone();
            assert!(record.validate().is_ok());
            assert_eq!(record.event_type(), expected);
            record.descriptor.effect_type = "obzenflow.capture".into();
            assert!(
                record.validate().is_err(),
                "a capture cannot claim execution failure"
            );
        }
        let mut record = effect_record(EffectCursor::new("flow", "stage", 1, 0));
        assert_eq!(record.event_type(), "effect.execution_succeeded");
        record.observation = EffectObservation::ValueCaptured {};
        assert!(record.validate().is_err());
        record.descriptor.effect_type = "obzenflow.capture".into();
        assert!(record.validate().is_ok());
        assert_eq!(record.event_type(), "effect.value_captured");
        let contradictory =
            json!({"observation": "execution_rejected", "authority": "port_return"});
        assert!(serde_json::from_value::<EffectObservation>(contradictory).is_err());
    }

    #[test]
    fn effect_payloads_compare_as_their_recorded_form() {
        use crate::event::payloads::execution_payload::ExecutionPayload;

        let cursor = EffectCursor::new("flow", "stage", 1, 0);
        let mut failed = effect_record(cursor.clone());
        failed.observation = EffectObservation::returned_failure();
        failed.outcome = EffectOutcomePayload::Failed {
            error_type: "remote".into(),
            error_message: "try again".to_string(),
            retry: RetryDisposition::Retryable,
            cause: Some(EffectFailureCause {
                source: EffectFailureSource::new("dependency"),
                code: EffectFailureCode::new("timeout"),
            }),
            detail: None,
        };
        let started = EffectAttemptStarted {
            cursor: cursor.clone(),
            descriptor_hash: "hash".into(),
            effect_type: EffectType::new("test.effect"),
            attempt: EffectAttemptOrdinal::new(1),
            outcome_group_id: effect_outcome_group_id(&cursor),
            causal_input_id: EventId::new(),
        };
        let abandoned = EffectRecoveryAbandoned {
            cursor: cursor.clone(),
            descriptor_hash: "hash".into(),
            effect_type: EffectType::new("test.effect"),
            outcome_group_id: effect_outcome_group_id(&cursor),
            highest_started_attempt: EffectAttemptOrdinal::new(2),
            causal_input_id: EventId::new(),
            cause: EffectFailureCause {
                source: EffectFailureSource::new("recovery"),
                code: EffectFailureCode::new("abandoned"),
            },
            message: "recovery stopped".to_string(),
            retry: RetryDisposition::NotRetryable,
        };
        for (payload, event_type) in [
            (
                ChainPayload::Execution(ExecutionPayload::EffectRecord(Box::new(effect_record(
                    cursor.clone(),
                )))),
                EFFECT_EXECUTION_SUCCEEDED_EVENT_TYPE,
            ),
            (
                ChainPayload::Execution(ExecutionPayload::EffectRecord(Box::new(failed))),
                "effect.execution_failed",
            ),
            (
                ChainPayload::Execution(ExecutionPayload::EffectAttemptStarted(started)),
                EFFECT_ATTEMPT_STARTED_EVENT_TYPE,
            ),
            (
                ChainPayload::Execution(ExecutionPayload::EffectRecoveryAbandoned(abandoned)),
                EFFECT_RECOVERY_ABANDONED_EVENT_TYPE,
            ),
            (
                ChainPayload::Fact(json!({"id": 7, "label": "fact", "ratio": 0.25})),
                "test.fact",
            ),
        ] {
            let recorded = serde_json::to_value(&payload).expect("the payload serializes");
            let version = payload
                .framework_schema_version()
                .unwrap_or(std::num::NonZeroU32::MIN);
            let decoded =
                ChainPayload::decode(payload.kind(), event_type, version, recorded.clone())
                    .expect("the recorded form decodes");
            assert_eq!(
                decoded, payload,
                "{event_type} decodes to the value it recorded"
            );
            assert_eq!(
                serde_json::to_value(&decoded).expect("the payload serializes"),
                recorded,
                "{event_type} records the same form again"
            );
        }
    }

    #[test]
    fn effect_outcome_group_id_is_derived_from_cursor() {
        let cursor = EffectCursor::new("flow:with:colons", "stage", 7, 2);
        let record = effect_record(cursor.clone());
        let expected = effect_outcome_group_id(&cursor);

        let provenance = EffectProvenance::from_record(&record, EffectFactOwner::Framework);

        assert_eq!(provenance.group_id.as_ref(), Some(&expected));
        assert_eq!(
            provenance
                .group_id
                .as_ref()
                .map(EffectOutcomeGroupId::as_str),
            Some("effect-outcome:v1:16:flow:with:colons:5:stage:7:2")
        );
    }

    #[test]
    fn effect_outcome_group_id_distinguishes_delimiter_boundaries() {
        let left = EffectCursor::new("a:b", "c", 1, 0);
        let right = EffectCursor::new("a", "b:c", 1, 0);

        assert_ne!(
            effect_outcome_group_id(&left),
            effect_outcome_group_id(&right)
        );
    }

    #[test]
    fn effect_fact_owner_reads_legacy_framework_owned_bool() {
        let provenance: EffectProvenance = serde_json::from_value(json!({
            "cursor": {
                "recorded_flow_id": "flow",
                "stage_key": "stage",
                "input_seq": 1,
                "effect_ordinal": 0
            },
            "descriptor_hash": "hash",
            "descriptor": {
                "effect_type": "test.effect",
                "label": "test",
                "schema_version": 1,
                "stage_logic_version": "v1",
                "canonical_input_hash": "input",
                "binding": { "mode": "portless" }
            },
            "framework_owned": true
        }))
        .expect("legacy framework_owned provenance should deserialize");

        assert_eq!(provenance.fact_owner, EffectFactOwner::Framework);

        let serialized = serde_json::to_value(&provenance).expect("provenance should serialize");
        assert_eq!(serialized["fact_owner"], "framework");
        assert!(serialized.get("framework_owned").is_none());
    }

    #[test]
    fn effect_failure_reads_legacy_retryable_bool() {
        let outcome: EffectOutcomePayload = serde_json::from_value(json!({
            "outcome": "failed",
            "error_type": "remote",
            "error_message": "try again",
            "retryable": true
        }))
        .expect("legacy retryable failure should deserialize");

        assert_eq!(
            outcome,
            EffectOutcomePayload::Failed {
                error_type: "remote".into(),
                error_message: "try again".to_string(),
                retry: RetryDisposition::Retryable,
                cause: None,
                detail: None,
            }
        );

        let serialized = serde_json::to_value(outcome).expect("failure should serialize");
        assert_eq!(serialized["retry"], "retryable");
        assert!(serialized.get("retryable").is_none());
    }

    #[test]
    fn effect_failure_cause_uses_typed_fields_with_string_wire_shape() {
        let cause: EffectFailureCause = serde_json::from_value(json!({
            "source": "circuit_breaker",
            "code": "circuit_open"
        }))
        .expect("string wire cause should deserialize into typed fields");

        assert_eq!(cause.source, "circuit_breaker");
        assert_eq!(cause.code, "circuit_open");

        let serialized = serde_json::to_value(&cause).expect("cause should serialize");
        assert_eq!(
            serialized,
            json!({
                "source": "circuit_breaker",
                "code": "circuit_open"
            })
        );
    }

    #[test]
    fn effect_provenance_origin_defaults_on_pre_120h_events() {
        let provenance: EffectProvenance = serde_json::from_value(json!({
            "cursor": {
                "recorded_flow_id": "flow",
                "stage_key": "stage",
                "input_seq": 1,
                "effect_ordinal": 0
            },
            "descriptor_hash": "hash",
            "descriptor": {
                "effect_type": "test.effect",
                "label": "test",
                "schema_version": 1,
                "stage_logic_version": "v1",
                "canonical_input_hash": "input",
                "binding": { "mode": "portless" }
            }
        }))
        .expect("pre-120h provenance should deserialize with origin defaulted");

        assert_eq!(provenance.origin, None);
    }
}
