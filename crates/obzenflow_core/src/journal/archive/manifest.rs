// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Run manifest schema for on-disk archives
//!
//! This is a pure schema module (no I/O). Infra is responsible for reading and
//! writing `run_manifest.json` in the run directory.

use crate::event::context::StageType;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

pub const RUN_MANIFEST_FILENAME: &str = "run_manifest.json";
/// One version for the journal records, physical frames, and run manifest.
/// Breaking any of these contracts requires a bump here and fresh archives.
/// Framework package versions are provenance only, never archive admission gates.
pub const JOURNAL_SCHEMA_VERSION: &str = "29.0";
pub const EFFECT_ATTEMPT_HISTORY_CAPABILITY: &str = "effect_attempt_history";
pub const BOUNDED_DIRECT_FACT_ADMISSION_CAPABILITY: &str = "bounded_direct_fact_admission";
/// Every persisted effect descriptor carries an explicit portless/named binding identity.
pub const EFFECT_BINDING_DESCRIPTOR_CAPABILITY: &str = "effect_binding_descriptor";
/// Family-stamped optional attachments, independent of protected accounting.
pub const OBSERVABILITY_CAPTURE_CAPABILITY: &str = "observability_capture";
/// Every AI stage records the credential-free model spec of each AI effect.
pub const AI_MODEL_SPECS_CAPABILITY: &str = "ai_model_specs";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunManifest {
    pub journal_schema_version: String,
    pub obzenflow_version: String,
    pub flow_id: String,
    /// Namespace for this run's deterministic identities, taken from the opened
    /// archive on a resume or replay. `None` reads as `flow_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recorded_flow_id: Option<String>,
    /// Authoritative pipeline lifecycle writer allocated for this output run.
    pub pipeline_writer_id: crate::event::WriterId,
    pub flow_name: String,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay: Option<RunManifestReplayConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebuild: Option<RunManifestRebuildConfig>,
    /// Present when this run is a resume of a recorded archive (FLOWIP-120n).
    /// Omission is the current schema's representation of a non-resume run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<RunManifestResumeConfig>,
    /// Each journal of the opened archive, or of an ancestor it merged, that
    /// ends at an interrupted append whose bytes were left in place.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interrupted_appends: Vec<RunManifestInterruptedAppend>,
    pub stages: HashMap<String, RunManifestStage>,
    pub system_journal_file: String,
    pub metrics_journals: Option<RunManifestMetrics>,
    /// FLOWIP-010 §6a: redacted effective config with provenance, recorded
    /// at flow build. Omission is the current schema's representation of no
    /// effective-config evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_config: Option<crate::config::EffectiveConfigEvidence>,
    /// Versioned runtime contracts required to interpret this archive.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub capabilities: BTreeMap<String, u32>,
    /// Descriptor-proved live direct-fact bounds, sorted by stage key and
    /// exact versioned physical input event type.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bounded_direct_fact_admission: Vec<RunManifestDirectFactAdmission>,
    pub cycle_members: Vec<String>,
}

impl RunManifest {
    /// Namespace for this run's deterministic identities, falling back to
    /// `flow_id`.
    pub fn lineage_namespace(&self) -> &str {
        self.recorded_flow_id.as_deref().unwrap_or(&self.flow_id)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunManifestMetrics {
    pub writer_id: crate::event::WriterId,
    pub coordination_journal_file: String,
    pub export_journal_file: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct RunManifestDirectFactAdmission {
    pub stage_key: String,
    pub input_event_type: String,
    pub max_live_data_rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunManifestReplayConfig {
    /// The archive this run read, canonicalized (FLOWIP-134i B16).
    pub replay_from: String,
    pub allow_incomplete_archive: bool,
}

/// `RunManifestRebuildConfig` records the canonical path of the run that a rebuild
/// read and the sink stages that the operator selected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunManifestRebuildConfig {
    pub rebuilt_from: String,
    pub stages: Vec<String>,
}

/// Present when this run is a resume of a recorded archive (FLOWIP-120n).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunManifestResumeConfig {
    /// The archive this run resumed from, canonicalized.
    pub resumed_from: PathBuf,
    /// The generation this run enters (max recorded generation + 1).
    pub resume_generation: u64,
    /// Ancestors merged because `resumed_from` had not recorded reconstruction
    /// completion, nearest first (FLOWIP-134i B6).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merged_from: Vec<PathBuf>,
}

/// A journal that ends at an append a crash or power cut interrupted, its
/// `left_bytes` after `committed_end` left in place.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunManifestInterruptedAppend {
    /// The merged ancestor holding the journal, absent for the archive this run
    /// opened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ancestor: Option<PathBuf>,
    /// The journal's file name in its run directory.
    pub journal: String,
    pub committed_end: u64,
    pub left_bytes: u64,
    pub tail_kind: TailKind,
}

/// The shape of the bytes an interrupted append left after the committed end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TailKind {
    /// Part of a frame, or any other bytes that are not all zero.
    TornFrame,
    /// Only zeros, as when a file's size reached storage before its data.
    ZeroFilled,
}

impl TailKind {
    /// The token logs and the manifest use.
    pub const fn as_token(self) -> &'static str {
        match self {
            Self::TornFrame => "torn_frame",
            Self::ZeroFilled => "zero_filled",
        }
    }
}

impl std::fmt::Display for TailKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_token())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunManifestStage {
    pub dsl_var: String,
    pub stage_type: StageType,
    /// Required authoring capability from `StageDescriptor::is_effectful()`,
    /// distinct from the runtime stage family.
    pub is_effectful: bool,
    pub stage_id: String,
    /// FLOWIP-120a: the stage logic version, sourced at flow build from
    /// `StageDescriptor::stage_logic_version()` and folded into the effect
    /// descriptor hash so a deliberate bump invalidates effect replay matches for a
    /// changed stage. It is a real, handler-supplied field, not a runtime default.
    /// Most stages report `"1"` today because the descriptor and handler traits
    /// default to `"1"` unless a handler overrides the method.
    pub stage_logic_version: String,
    pub data_journal_file: String,
    pub error_journal_file: String,
    /// FLOWIP-095j: upstream stage keys delivering into this stage over forward
    /// edges, sorted and deduplicated. Together with `delivery_order` this makes
    /// the archive self-describing for order-certification at verify time.
    pub inbound: Vec<String>,
    /// How this stage's input order is fixed, written once at flow build.
    pub delivery_order: DeliveryOrder,
    /// The model each AI effect of an `ai!` stage used, which reconstruction
    /// reads instead of current configuration.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ai_models: Vec<crate::ai::AiModelSpec>,
    /// The open-key limit a keyed `ai!` stage applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_open_keys: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_continuation: Option<crate::source::SourceContinuation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guarantees: Vec<EffectGuarantee>,
}

/// `EffectGuarantee` tells how many times one call through a port method can
/// change external data, such as a file or a database table. For an
/// `exactly_once` method, it also tells if the method takes an idempotency key or
/// a commit handle.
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

impl std::fmt::Display for EffectGuarantee {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.word())
    }
}

/// How a stage's input delivery order is fixed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOrder {
    /// Several inputs with no order guarantee, such as cycle members.
    Unordered,
    /// Zero or one inbound edge, so the stage inherits its upstream's order.
    SingleInput,
    /// The stage's structure fixes the order, as in a hydrating join with one
    /// stream reader.
    Structural,
    /// An ordered fan-in whose roots are all finite; the canonical merge gives
    /// the same order in every run.
    Canonical,
    /// An ordered fan-in with a live root; its order is chosen at run time and
    /// written as decision rows.
    Recorded,
}

impl DeliveryOrder {
    /// Whether independent runs over the same inputs deliver in the same order.
    pub const fn agrees_across_runs(self) -> bool {
        matches!(self, Self::SingleInput | Self::Structural | Self::Canonical)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(recorded_flow_id: Option<&str>) -> RunManifest {
        RunManifest {
            journal_schema_version: JOURNAL_SCHEMA_VERSION.to_string(),
            obzenflow_version: "0.2.6".to_string(),
            flow_id: "flow_resume".to_string(),
            recorded_flow_id: recorded_flow_id.map(str::to_string),
            pipeline_writer_id: crate::SystemId::new().into(),
            flow_name: "test".to_string(),
            created_at: Utc::now(),
            replay: None,
            rebuild: None,
            resume: None,
            interrupted_appends: Vec::new(),
            stages: HashMap::new(),
            system_journal_file: "system.log".to_string(),
            metrics_journals: None,
            effective_config: None,
            capabilities: BTreeMap::new(),
            bounded_direct_fact_admission: Vec::new(),
            cycle_members: Vec::new(),
        }
    }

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

    #[test]
    fn manifest_without_interrupted_appends_reads_empty() {
        let mut recorded = manifest(None);
        recorded.interrupted_appends = vec![
            RunManifestInterruptedAppend {
                ancestor: None,
                journal: "system.log".into(),
                committed_end: 81920,
                left_bytes: 1214,
                tail_kind: TailKind::TornFrame,
            },
            RunManifestInterruptedAppend {
                ancestor: Some("/runs/r0".into()),
                journal: "system.log".into(),
                committed_end: 327680,
                left_bytes: 4096,
                tail_kind: TailKind::ZeroFilled,
            },
        ];
        let json = serde_json::to_value(&recorded).unwrap();
        assert_eq!(
            json["interrupted_appends"],
            serde_json::json!([
                {"journal": "system.log", "committed_end": 81920, "left_bytes": 1214, "tail_kind": "torn_frame"},
                {"ancestor": "/runs/r0", "journal": "system.log", "committed_end": 327680, "left_bytes": 4096, "tail_kind": "zero_filled"}
            ])
        );
        let read: RunManifest = serde_json::from_value(json).unwrap();
        assert_eq!(read.interrupted_appends, recorded.interrupted_appends);

        let older = serde_json::to_value(manifest(None)).unwrap();
        assert!(older.get("interrupted_appends").is_none());
        let read: RunManifest = serde_json::from_value(older).unwrap();
        assert!(read.interrupted_appends.is_empty());
    }

    #[test]
    fn the_recorded_namespace_round_trips_and_an_absent_one_reads_as_the_flow_id() {
        let recorded = manifest(Some("flow_killed"));
        let json = serde_json::to_value(&recorded).unwrap();
        assert_eq!(json["recorded_flow_id"], "flow_killed");
        let read: RunManifest = serde_json::from_value(json).unwrap();
        assert_eq!(read.lineage_namespace(), "flow_killed");

        let mut older = serde_json::to_value(manifest(None)).unwrap();
        assert!(older.get("recorded_flow_id").is_none());
        older.as_object_mut().unwrap().remove("recorded_flow_id");
        let read: RunManifest = serde_json::from_value(older).unwrap();
        assert_eq!(read.recorded_flow_id, None);
        assert_eq!(read.lineage_namespace(), "flow_resume");
    }
}
