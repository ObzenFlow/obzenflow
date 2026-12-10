// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Errors and refusal reasons for replay output verification (FLOWIP-095j).
//!
//! A [`RefusalReason`] is a verdict: the comparison was declined for a stated
//! reason and the process exits with code 3. A [`VerifyError`] is an
//! operational failure (I/O, corruption) that is neither a verdict nor a
//! refusal.

use std::fmt;
use std::path::PathBuf;

use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum VerifyError {
    #[error("failed to read {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("failed to parse {path}: {message}")]
    Parse { path: PathBuf, message: String },

    #[error("corrupt journal record in {journal} at line {line}: {message}")]
    CorruptRecord {
        journal: String,
        line: u64,
        message: String,
    },

    #[error("failed to write verification report to {path}: {source}")]
    ReportWrite {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error(transparent)]
    CallLog(#[from] crate::simulated::CallLogError),
}

/// Why verification refused to compare (exit code 3). Refusals are part of
/// the product contract: each carries enough context for the operator to act.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum RefusalReason {
    /// A run directory or its manifest is missing.
    ArchiveUnavailable { path: PathBuf },

    /// The manifest was written under a different (older or newer) schema
    /// version. Pre-release there is no migration path: re-record the run.
    JournalSchemaVersion {
        path: PathBuf,
        found: String,
        supported: String,
    },

    /// The two runs are not runs of the same flow.
    FlowNameMismatch { baseline: String, candidate: String },

    /// The stage sets differ; the supported diff workflow is same-topology,
    /// changed-handler.
    StageSetMismatch {
        added: Vec<String>,
        removed: Vec<String>,
    },

    /// The recorded inbound edges differ for a stage, so the topologies are
    /// not the same shape even though the stage names match.
    InboundMismatch { stage: String },

    /// The candidate was recorded with `--allow-incomplete-archive`; its source
    /// archive may be partial, so whole-run equality is not a certificate.
    IncompleteArchiveReplayCandidate,

    /// A run did not reach a comparable terminal status
    /// (`Completed | Cancelled`, the same gate replay itself applies).
    StatusGate { run: PathBuf, status: String },

    /// The two runs have different effect-lane namespaces, so they belong to different
    /// replay lineages. Identity comparison does not apply to these runs.
    LineageMismatch {
        stage: String,
        baseline_namespace: String,
        candidate_namespace: String,
    },

    /// No run directory names the lineage that call logs are judged against.
    NoRunDirectories,

    /// The run directories belong to more than one lineage, each named by the
    /// run that started it.
    SeveralLineages { first_runs: Vec<String> },
}

impl fmt::Display for RefusalReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ArchiveUnavailable { path } => {
                write!(f, "run directory unavailable: {}", path.display())
            }
            Self::JournalSchemaVersion {
                path,
                found,
                supported,
            } => write!(
                f,
                "unsupported journal schema version: {found} at {} (supported: {supported}); re-record the run with this build of ObzenFlow",
                path.display()
            ),
            Self::FlowNameMismatch {
                baseline,
                candidate,
            } => write!(
                f,
                "runs belong to different flows: baseline '{baseline}', candidate '{candidate}'"
            ),
            Self::StageSetMismatch { added, removed } => write!(
                f,
                "stage sets differ (added in candidate: [{}], removed from candidate: [{}]); verification compares same-topology runs only",
                added.join(", "),
                removed.join(", ")
            ),
            Self::InboundMismatch { stage } => write!(
                f,
                "stage '{stage}' has different inbound edges in the two runs; verification compares same-topology runs only"
            ),
            Self::IncompleteArchiveReplayCandidate => write!(
                f,
                "candidate replayed with --allow-incomplete-archive; the source archive may be partial, so whole-run verification cannot certify this candidate"
            ),
            Self::StatusGate { run, status } => write!(
                f,
                "run at {} has status '{status}'; verification requires a completed or cancelled run",
                run.display()
            ),
            Self::LineageMismatch {
                stage,
                baseline_namespace,
                candidate_namespace,
            } => write!(
                f,
                "the runs have different replay lineages (stage '{stage}': baseline effect namespace '{baseline_namespace}', candidate '{candidate_namespace}')"
            ),
            Self::NoRunDirectories => {
                write!(f, "no run directory given. List every run of the lineage.")
            }
            Self::SeveralLineages { first_runs } => write!(
                f,
                "the manifests belong to {} lineages, started by {}. List the runs of one lineage.",
                first_runs.len(),
                and_list(first_runs)
            ),
        }
    }
}

fn and_list(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [only] => only.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}
