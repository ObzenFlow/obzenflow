// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Runtime configuration model and resolver (FLOWIP-010).
//!
//! Owns the knob registry, the scoped candidate table, the
//! scope-before-source resolution ladder, the immutable resolved snapshot,
//! and the flow-build materialization view. Source acquisition (file, env,
//! CLI) lives in `obzenflow_infra`; the provenance vocabulary and evidence
//! shapes live in `obzenflow_core::config`. Placement follows the
//! `bootstrap` precedent: runtime-owned, visible to dsl, adapters, and
//! infra. Nothing here touches the process-global bootstrap install.

pub mod ai;
pub mod app;
pub mod candidates;
pub mod difference;
pub mod error;
pub mod flow_view;
pub mod model;
pub mod resolve;
pub mod schema;

pub use ai::{
    AiConfigError, AiEndpointTable, AiEndpointTables, ResolvedAiModel, AI_EMBEDDINGS_SECTION,
    AI_MODELS_SECTION, BUILTIN_AI_ENDPOINTS, DEFAULT_MAX_OPEN_KEYS, MAX_OPEN_KEYS_KEY,
};
pub use app::{AppTable, ApplicationSettingsError, ConfigDeError};
pub use candidates::{CandidateSet, ConfigValue, DslCandidates, DslConfigDefault, ScopedCandidate};
pub use difference::{app_leaves, config_differences, ConfigDifference};
pub use error::ConfigResolveError;
pub use flow_view::{
    BackpressureMode, ExactConfigView, FlowEffectiveConfig, FlowResolutionContext,
};
pub use model::{
    diff, doc_for, doc_for_at, ConfigDiffEntry, Resolved, ResolvedRuntimeConfig,
    RuntimeConfigOverlay,
};
pub use resolve::{materialize_flow_config, ResolutionPoint};
pub use schema::{
    canonical_env_name, knob, knob_registry, schema_view, EdgeEndpoint, EnvBinding, JournalSync,
    KnobDefault, KnobRole, KnobSchemaDoc, KnobSpec, KnobTarget, KnobType, Mutability, Redaction,
    CIRCUIT_BREAKER_CONSECUTIVE_FAILURES_KEY, CIRCUIT_BREAKER_COUNT_WINDOW_KEY,
    CIRCUIT_BREAKER_FAILURE_RATE_THRESHOLD_KEY, CIRCUIT_BREAKER_MAX_OPEN_FOR_MS_KEY,
    CIRCUIT_BREAKER_MINIMUM_CALLS_KEY, CIRCUIT_BREAKER_MODE_KEY, CIRCUIT_BREAKER_OPEN_FOR_MODE_KEY,
    CIRCUIT_BREAKER_OPEN_FOR_MS_KEY, CIRCUIT_BREAKER_OPEN_FOR_MULTIPLIER_KEY,
    CIRCUIT_BREAKER_PROBES_KEY, CIRCUIT_BREAKER_RATE_LIMITED_COUNTS_AS_FAILURE_KEY,
    CIRCUIT_BREAKER_SLOW_CALL_DURATION_MS_KEY, CIRCUIT_BREAKER_SLOW_CALL_RATE_THRESHOLD_KEY,
    DEFAULT_RETRY_MAX_OUTAGE_WAIT_MS, JOURNAL_ROOT_KEY, JOURNAL_SYNC_KEY,
    RATE_LIMITER_BURST_CAPACITY_KEY, RATE_LIMITER_COST_PER_ATTEMPT_KEY,
    RATE_LIMITER_EVENTS_PER_SECOND_KEY, RETRY_ATTEMPT_START_WINDOW_MS_KEY,
    RETRY_FIXED_DELAY_MS_KEY, RETRY_KIND_KEY, RETRY_MAX_ATTEMPTS_KEY, RETRY_MAX_BACKOFF_MS_KEY,
    RETRY_MAX_OUTAGE_WAIT_MS_KEY, RETRY_ON_REFUSAL_KEY,
};

pub const SINK_BATCH_SIZE: &str = "runtime.sink_batches.size";
pub const REBUILD_KEY: &str = "runtime.rebuild";
pub const SINK_BATCH_MAX_WAIT_MS: &str = "runtime.sink_batches.max_wait_ms";
