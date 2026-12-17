// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! The `ai` module holds the AI effects, the handler values that `ai!` stages take, and the
//! errors of a model.

mod error_mapping;
mod shapes;

#[doc(hidden)]
pub use error_mapping::{ai_provider_error_to_effect_error, resolution_error_to_port};
pub use obzenflow_runtime::ai::{ChatCompletion, EmbeddingGeneration};
pub use shapes::{infer, map, Chunked, Infer, Keyed, Map, MapReduce, TriggeredMapReduce, Unkeyed};
#[doc(hidden)]
pub use shapes::{AiKeySpec, AiTrigger, InferHasNoKey, KeyByBeforeChunks};
