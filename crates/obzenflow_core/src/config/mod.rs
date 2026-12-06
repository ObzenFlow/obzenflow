// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Configuration vocabulary (FLOWIP-010).
//!
//! The `config` module holds pure data that each crate of the workspace uses. This data is the
//! provenance axes (source and winning scope), the evidence shapes of the run manifest, the secret
//! references and the per-run value structs that the data path reads. The knob registry, the
//! resolver and the resolved model are in `obzenflow_runtime::runtime_config`. This module holds
//! only what Core must see, which is the manifest schema and the event factories.

pub mod evidence;
pub mod provenance;
pub mod secret;
pub mod values;

pub use evidence::{
    EffectiveConfigEvidence, ResolvedForDoc, ResolvedValueDoc, EVIDENCE_SCHEMA_VERSION,
};
pub use provenance::{ConfigAddress, ConfigScope, ConfigSource, ConfigSubject, ConfigValueMeta};
pub use secret::{is_env_name, InvalidSecretRef, SecretRef, SecretResolveError, SecretString};
pub use values::{LineagePolicy, DEFAULT_MAX_LINEAGE_DEPTH};
