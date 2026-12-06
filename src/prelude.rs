// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! The `prelude` module holds the small vocabulary that an ordinary flow application uses.
//!
//! Import specialised capabilities explicitly from their owning facade module.

pub use crate::application::FlowApplication;
pub use crate::error::HandlerError;
pub use crate::flow::{
    ai, ai_map_reduce, effectful_stateful, effectful_transform, flow, inference, join, merge,
    placeholder, sink, source, stateful, transform, FlowDefinition,
};
pub use crate::schema::TypedPayload;
