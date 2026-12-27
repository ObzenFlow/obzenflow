// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Metrics traits and types for the core domain
//!
//! This module defines abstract interfaces for metrics collection
//! and export, using the wide events approach.

#[doc(hidden)]
pub mod composite;
pub mod control_unit;
pub mod duration_buckets;
pub mod observer;
pub mod primitives;
pub mod snapshot_exporter;
pub mod snapshots;
pub mod throughput;

pub use throughput::{ThroughputMeasurement, ThroughputSnapshot, ThroughputSource};

pub use composite::{
    BoundaryDirection, CompositeBoundaryTraffic, CompositeContract, CompositeDurationBucket,
    CompositeDurationHistogram, CompositeDurationInvalid, CompositeMemberHealth,
};
#[doc(hidden)]
pub use composite::{
    BoundaryMetricsView, CompositeBoundary, CompositeBoundaryEdge, CompositeBoundarySpec,
    CompositeDurationAccumulator,
};
pub use control_unit::{ControlSurface, ControlUnit, ControlUnitOwner, UnitActivity};
pub use duration_buckets::DurationBuckets;
pub use primitives::{Counter, Gauge, Histogram};
pub use snapshot_exporter::MetricsSnapshotExporter;
pub use snapshots::{
    AiChunkingMetricsSnapshot, AppMetricsSnapshot, ContractMetricEdgeKey, ContractMetricResultKey,
    ContractMetricViolationKey, ContractMetricsSnapshot, ContractViolationCauseLabel,
    FlowLifecycleMetricsSnapshot, FlowMetricsSnapshot, HistogramSnapshot, InfraMetricsSnapshot,
    JournalMetricsSnapshot, JournalReaderPosition, JournalWriteHealth, StageInfraMetrics,
    StageMetadata, StageMetricsSnapshot, WorkStatus,
};
