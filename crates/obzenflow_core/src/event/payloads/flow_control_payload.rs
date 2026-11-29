// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Flow signal payloads (EOF, watermark, checkpoint, drain, contracts)

use std::fmt;

use crate::event::types::{
    Count, JournalIndex, JournalPath, ReaderGeneration, SeqNo, ViolationCause,
};
use crate::event::vector_clock::VectorClock;
use crate::event::vocabulary;
use crate::id::StageKey;
use crate::StageId;
use crate::WriterId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Whether an EOF represents normal source exhaustion, a poison/forced close,
/// or replay exhaustion of an archive with no committed EOF (FLOWIP-095k).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EofKind {
    Natural,
    Poison,
    Truncated,
}

impl EofKind {
    pub const fn from_natural(natural: bool) -> Self {
        if natural {
            Self::Natural
        } else {
            Self::Poison
        }
    }

    pub const fn is_natural(self) -> bool {
        matches!(self, Self::Natural)
    }

    pub const fn is_poison(self) -> bool {
        matches!(self, Self::Poison)
    }

    /// Fan-in join: worst wins, Natural < Truncated < Poison (FLOWIP-095k).
    /// Commutative, associative, idempotent; Natural is the identity.
    pub const fn worst(self, other: Self) -> Self {
        const fn rank(kind: EofKind) -> u8 {
            match kind {
                EofKind::Natural => 0,
                EofKind::Truncated => 1,
                EofKind::Poison => 2,
            }
        }
        if rank(other) > rank(self) {
            other
        } else {
            self
        }
    }
}

/// `EofCause` tells whether a stop of the run that writes an end cut its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EofCause {
    /// The input had no more records, its recording ended, or a stage held it.
    #[default]
    Input,
    /// A stop of the run cut the input.
    Stop,
}

impl EofCause {
    /// `worst` joins the causes of two ends. `Stop` wins, and `Input` is the identity.
    pub const fn worst(self, other: Self) -> Self {
        if matches!(other, Self::Stop) {
            other
        } else {
            self
        }
    }
}

/// Source identifier attached to a watermark. This is a render/control label,
/// not the canonical `StageId` newtype.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WatermarkStageId(String);

impl WatermarkStageId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Display for WatermarkStageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<String> for WatermarkStageId {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for WatermarkStageId {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

/// Checkpoint identity carried by flow-control checkpoint signals.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CheckpointId(String);

impl CheckpointId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Display for CheckpointId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<String> for CheckpointId {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for CheckpointId {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "flow_control_type", rename_all = "snake_case")]
pub enum FlowControlPayload {
    /// End of data stream
    #[serde(rename = "eof")]
    Eof {
        kind: EofKind,
        cause: EofCause,
        #[serde(default = "current_timestamp")]
        timestamp: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        writer_id: Option<WriterId>,
        #[serde(skip_serializing_if = "Option::is_none")]
        writer_seq: Option<SeqNo>,
        #[serde(
            default,
            skip_serializing_if = "BTreeMap::is_empty",
            with = "crate::event::types::descriptor_counts"
        )]
        writer_seq_by_event_type: BTreeMap<crate::EventDescriptor, SeqNo>,
        /// True even for a complete empty frontier. False means unavailable.
        writer_seq_by_event_type_complete: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        vector_clock: Option<VectorClock>,
        #[serde(skip_serializing_if = "Option::is_none")]
        last_event_id: Option<crate::event::types::EventId>,
    },

    /// Watermark for event-time processing
    #[serde(rename = "watermark")]
    Watermark {
        timestamp: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        stage_id: Option<WatermarkStageId>,
    },

    /// Catch-up watermark (FLOWIP-120n): the recorded-generation boundary on
    /// one edge, authored EOF one notch weaker. Authored by a stage into its
    /// own output once its recorded input is finished; never forwarded.
    /// `stage_key` is the author's replay-stable key, matched fail-closed at
    /// the arrival edge (never the per-run `StageId`); `generation` is the
    /// depth being entered, so re-admitted boundaries stack on a resume of a
    /// resume.
    #[serde(rename = "catch_up_complete")]
    CatchUpComplete {
        generation: ReaderGeneration,
        stage_key: StageKey,
    },

    /// Checkpoint for fault tolerance
    #[serde(rename = "checkpoint")]
    Checkpoint {
        id: CheckpointId,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::serde_support::present_json"
        )]
        metadata: Option<Value>,
    },

    /// Drain request
    #[serde(rename = "drain")]
    Drain,

    /// Pipeline abort signal (fatal gating failure)
    #[serde(rename = "pipeline_abort")]
    PipelineAbort {
        reason: ViolationCause,
        #[serde(skip_serializing_if = "Option::is_none")]
        upstream: Option<StageId>,
    },

    /// Producer-authored totals at the same committed frontier as its EOF.
    ProductionFinal {
        produced_count: Count,
        #[serde(with = "crate::event::types::descriptor_counts")]
        produced_by_event_type: BTreeMap<crate::EventDescriptor, SeqNo>,
        end_kind: EofKind,
        last_event_id: Option<crate::EventId>,
    },

    /// Subscriber progress update
    #[serde(rename = "consumption_progress")]
    ConsumptionProgress {
        scope: crate::contracts::SubscriptionScope,
        consumed_count: Count,
        reader_seq: SeqNo,
        #[serde(skip_serializing_if = "Option::is_none")]
        last_event_id: Option<crate::event::types::EventId>,
        #[serde(skip_serializing_if = "Option::is_none")]
        vector_clock: Option<VectorClock>,
        eof_seen: bool,
        reader_path: JournalPath,
        reader_index: JournalIndex,
        #[serde(skip_serializing_if = "Option::is_none")]
        advertised_writer_seq: Option<SeqNo>,
        #[serde(skip_serializing_if = "Option::is_none")]
        advertised_vector_clock: Option<VectorClock>,
    },

    /// Subscriber detected a gap in upstream sequence
    #[serde(rename = "consumption_gap")]
    ConsumptionGap {
        from_seq: SeqNo,
        to_seq: SeqNo,
        upstream: StageId,
    },

    /// Subscriber finalized consumption for an upstream
    #[serde(rename = "consumption_final")]
    ConsumptionFinal {
        scope: crate::contracts::SubscriptionScope,
        pass: bool,
        consumed_count: Count,
        #[serde(skip_serializing_if = "Option::is_none")]
        expected_count: Option<Count>,
        eof_seen: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        last_event_id: Option<crate::event::types::EventId>,
        reader_seq: SeqNo,
        #[serde(skip_serializing_if = "Option::is_none")]
        advertised_writer_seq: Option<SeqNo>,
        #[serde(skip_serializing_if = "Option::is_none")]
        advertised_vector_clock: Option<VectorClock>,
        #[serde(skip_serializing_if = "Option::is_none")]
        failure_reason: Option<ViolationCause>,
    },

    /// Subscriber detected an at-least-once violation
    #[serde(rename = "at_least_once_violation")]
    AtLeastOnceViolation {
        upstream: StageId,
        reason: ViolationCause,
        reader_seq: SeqNo,
        #[serde(skip_serializing_if = "Option::is_none")]
        advertised_writer_seq: Option<SeqNo>,
    },

    /// A recorded fan-in's choice of input, appended to its own journal before
    /// the first delivery of each selection. Downstream readers never deliver it.
    #[serde(rename = "input_selection")]
    InputSelection {
        input: SelectedInput,
        /// The fan-in's delivered count before the selection, which is also the
        /// position of its first delivery.
        delivered_count: Count,
        /// The input's delivered count before the selection.
        input_delivered_count: Count,
    },
}

/// The input a recorded fan-in selected, named by the upstream's stable stage
/// key and, for a reader filtered to selected feeds, those feeds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedInput {
    pub stage_key: StageKey,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feed: Vec<crate::contracts::SubscriptionFeed>,
}

impl FlowControlPayload {
    pub fn event_type(&self) -> &'static str {
        match self {
            Self::Eof { .. } => vocabulary::stream::EOF_DECLARED,
            Self::Watermark { .. } => vocabulary::stream::WATERMARK_DECLARED,
            Self::CatchUpComplete { .. } => vocabulary::stream::CATCH_UP_COMPLETED,
            Self::Checkpoint { .. } => vocabulary::stream::CHECKPOINT_DECLARED,
            Self::Drain => vocabulary::stream::DRAIN_REQUESTED,
            Self::PipelineAbort { .. } => vocabulary::pipeline::ABORT_REQUESTED,
            Self::ConsumptionProgress { .. } => vocabulary::subscription::PROGRESS_REPORTED,
            Self::ConsumptionGap { .. } => vocabulary::subscription::GAP_DETECTED,
            Self::ProductionFinal { .. } => vocabulary::source::PRODUCTION_FINALIZED,
            Self::ConsumptionFinal { .. } => vocabulary::subscription::CONSUMPTION_FINALIZED,
            Self::AtLeastOnceViolation { .. } => vocabulary::subscription::AT_LEAST_ONCE_VIOLATED,
            Self::InputSelection { .. } => vocabulary::subscription::INPUT_SELECTED,
        }
    }

    pub fn eof_kind(&self) -> Option<EofKind> {
        match self {
            Self::Eof { kind, .. } => Some(*kind),
            _ => None,
        }
    }

    /// `eof_cause` returns the cause of an end signal. It returns `None` for any
    /// other signal.
    pub fn eof_cause(&self) -> Option<EofCause> {
        match self {
            Self::Eof { cause, .. } => Some(*cause),
            _ => None,
        }
    }

    pub fn is_natural_eof(&self) -> bool {
        self.eof_kind().is_some_and(EofKind::is_natural)
    }

    /// FLOWIP-095d: whether this row is reader telemetry rather than
    /// behavioural flow control.
    ///
    /// The stage journal carries two lanes. Behavioural flow control (EOF,
    /// drain, watermarks, checkpoints, pipeline abort)
    /// participates in transport order: it is delivered to downstream
    /// subscriptions and takes per-reader ordinals in the canonical
    /// deterministic merge. Production and subscription reports (progress, gaps,
    /// finals, at-least-once violations) are observability
    /// emitted at wall-clock-gated times, so its journal positions are not a
    /// function of stream content; they are excluded from `TransportOnly`
    /// delivery so per-reader ordinals stay a pure function of the per-input
    /// streams across live, replay, and resume.
    ///
    /// `InputSelection` stays in the writing stage's journal, like the reports.
    ///
    /// Deliberately an exhaustive match with no wildcard arm: adding a new
    /// variant must force a lane decision here.
    pub fn is_reporting_telemetry(&self) -> bool {
        match self {
            Self::ConsumptionProgress { .. }
            | Self::ConsumptionGap { .. }
            | Self::ConsumptionFinal { .. }
            | Self::ProductionFinal { .. }
            | Self::AtLeastOnceViolation { .. }
            | Self::InputSelection { .. } => true,
            Self::Eof { .. }
            | Self::Watermark { .. }
            | Self::CatchUpComplete { .. }
            | Self::Checkpoint { .. }
            | Self::Drain
            | Self::PipelineAbort { .. } => false,
        }
    }
}

fn current_timestamp() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::EofCause;

    #[test]
    fn eof_cause_fold_returns_stop() {
        let causes = [EofCause::Input, EofCause::Stop];
        for a in causes {
            assert_eq!(a.worst(EofCause::Input), a);
            assert_eq!(a.worst(a), a);
            assert_eq!(a.worst(EofCause::Stop), EofCause::Stop);
            for b in causes {
                assert_eq!(a.worst(b), b.worst(a));
                for c in causes {
                    assert_eq!(a.worst(b).worst(c), a.worst(b.worst(c)));
                }
            }
        }
    }

    #[test]
    fn eof_cause_serde_round_trips() {
        for (cause, persisted) in [(EofCause::Input, "input"), (EofCause::Stop, "stop")] {
            let value = serde_json::to_value(cause).unwrap();
            assert_eq!(value, persisted);
            assert_eq!(serde_json::from_value::<EofCause>(value).unwrap(), cause);
        }
    }
}
