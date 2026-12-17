// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::effects::EffectError;
use crate::systems::Port;
use async_trait::async_trait;
use obzenflow_core::ai::{
    AiEndpoint, AiModelSpec, AiProvider, AiResolutionError, ChatModelDescription, ChatRequest,
    ChatResponse, EmbeddingModelDescription, EmbeddingRequest, EmbeddingResponse,
};
use std::time::Duration;

/// `ChatModel` is the port of a chat model. An `ai!` stage calls it, and the flow build binds
/// the model behind it from the configuration of the stage.
#[crate::effects::port]
#[async_trait]
pub trait ChatModel: Send + Sync {
    /// `chat` sends one request to the model one time. The retry middleware sends it again.
    #[effect(
        type = "obzenflow.ai.chat_completion",
        at_least_once,
        records = reply,
        schema_version = 4
    )]
    async fn chat(&self, request: &ChatRequest) -> Result<ChatResponse, EffectError>;
}

/// `EmbeddingModel` is the port of an embedding model. An `ai!` stage calls it, and the flow
/// build binds the model behind it from the configuration of the stage.
#[crate::effects::port]
#[async_trait]
pub trait EmbeddingModel: Send + Sync {
    /// `embed` sends one request to the model one time. The retry middleware sends it again.
    #[effect(
        type = "obzenflow.ai.embedding_generation",
        at_least_once,
        records = reply,
        schema_version = 2
    )]
    async fn embed(&self, request: &EmbeddingRequest) -> Result<EmbeddingResponse, EffectError>;
}

/// `ChatModelResolver` is the resolver of the chat models that an operator configures. Its
/// methods return the description of a model and build the port of a stage for it. A host
/// installs one in the build context.
pub trait ChatModelResolver: Send + Sync + 'static {
    /// `serves` returns `true` when the endpoints of `provider` serve chat through this resolver.
    fn serves(&self, provider: &AiProvider) -> bool;

    /// `describe` returns the description of one configured model. It does no I/O and reads no
    /// secret.
    fn describe(
        &self,
        endpoint: &AiEndpoint,
        model: &str,
    ) -> Result<ChatModelDescription, AiResolutionError>;

    /// `describe_recorded` returns the description of a recorded model from its spec. It does no
    /// I/O.
    fn describe_recorded(
        &self,
        spec: &AiModelSpec,
    ) -> Result<ChatModelDescription, AiResolutionError>;

    /// `port` builds the port of a stage for a description. The port builds its model at the
    /// first live call of a run, with `request_timeout` as the deadline of each call. A strict
    /// replay never calls `port`.
    fn port(
        &self,
        endpoint: &AiEndpoint,
        description: &ChatModelDescription,
        request_timeout: Duration,
    ) -> Port<dyn ChatModel>;
}

/// `EmbeddingModelResolver` is the resolver of the embedding models that an operator
/// configures. Its methods return the description of a model and build the port of a stage for
/// it. A host installs one in the build context.
pub trait EmbeddingModelResolver: Send + Sync + 'static {
    /// `serves` returns `true` when the endpoints of `provider` serve embeddings through this
    /// resolver.
    fn serves(&self, provider: &AiProvider) -> bool;

    /// `describe` returns the description of one configured model. It does no I/O and reads no
    /// secret.
    fn describe(
        &self,
        endpoint: &AiEndpoint,
        model: &str,
    ) -> Result<EmbeddingModelDescription, AiResolutionError>;

    /// `describe_recorded` returns the description of a recorded model from its spec. It does no
    /// I/O.
    fn describe_recorded(
        &self,
        spec: &AiModelSpec,
    ) -> Result<EmbeddingModelDescription, AiResolutionError>;

    /// `port` builds the port of a stage for a description. The port builds its model at the
    /// first live call of a run, with `request_timeout` as the deadline of each call. A strict
    /// replay never calls `port`.
    fn port(
        &self,
        endpoint: &AiEndpoint,
        description: &EmbeddingModelDescription,
        request_timeout: Duration,
    ) -> Port<dyn EmbeddingModel>;
}
