// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Calculates a composite group's status from its member stages.
//!
//! Supply membership through [`CompositeDefinition`] and apply stage events in
//! journal order. Each consumer, such as Studio, uses these rules, so each consumer gets the same
//! status for the group.

mod projection;

pub use projection::{
    CompositeDefinition, CompositeLifecycleProjection, CompositeProjectionError, CompositeStatus,
};
