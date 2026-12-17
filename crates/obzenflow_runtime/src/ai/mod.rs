// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! AI roles, the model ports, their effects and the generated members of `ai!` stages.

mod chat;
mod collect;
mod effect;
mod embedding;
mod grouping;
mod handlers;
mod models;
mod resolvers;
mod role;
mod unavailable;
mod unreachable;

pub use chat::ChatCompletion;
#[doc(hidden)]
pub use effect::AiBinding;
pub use effect::{AiBindingError, AiEffect, AiModelSource, AiRequestError, AiResolverPort};
pub use embedding::EmbeddingGeneration;
pub use models::{ChatModel, ChatModelResolver, EmbeddingModel, EmbeddingModelResolver};
pub use resolvers::AiModelResolvers;
pub use role::{AiReply, AiRequest, AiRole};

#[doc(hidden)]
pub use collect::{AiCollector, AiCollectorState};
#[doc(hidden)]
pub use grouping::{AiGrouping, AiGroupingState, AiKeyFn, AiKeying};
#[doc(hidden)]
pub use handlers::{
    AiInferHandler, AiMapHandler, AiMapPartialFacts, AiPartialMapHandler, AiReduceFacts,
    AiReduceHandler,
};
