// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::effects::{
    BoundEffect, ConfiguredEffect, EffectBinding, EffectBindingBuildError, EffectBindingUse,
    EffectName, RecordedReply,
};
use obzenflow_core::ai::{
    AiEndpoint, AiModelSpec, AiProvider, AiResolutionError, ChatModelResolver,
    EmbeddingModelResolver,
};
use serde::{de::DeserializeOwned, Serialize};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

/// The model resolver port of one AI family.
pub trait AiResolverPort: Send + Sync + 'static {
    /// Whether endpoints of `provider` can serve this family.
    fn serves(&self, provider: &AiProvider) -> bool;
}

impl AiResolverPort for dyn ChatModelResolver {
    fn serves(&self, provider: &AiProvider) -> bool {
        ChatModelResolver::serves(self, provider)
    }
}

impl AiResolverPort for dyn EmbeddingModelResolver {
    fn serves(&self, provider: &AiProvider) -> bool {
        EmbeddingModelResolver::serves(self, provider)
    }
}

/// An effect only an `ai!` stage performs, one model call bound from configuration
/// at the stage's point or from the run's archive on reconstruction.
pub trait AiEffect:
    ConfiguredEffect<
        OutcomeSemantics = RecordedReply,
        Outcome: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    > + EffectName<Effect = Self>
{
    /// What a role prepares for one call.
    type Request: Clone + Send + Sync + 'static;
    /// What a role receives when the call replies.
    type Reply: Clone + Send + Sync + 'static;
    /// The model resolver port of this effect's family.
    type Resolver: ?Sized + AiResolverPort;

    /// The configuration section that selects this family's models.
    const SECTION: &'static str;
    /// `AiEffect::FAMILY` is the name of the model port of the effect, such as `ChatModel`. An AI
    /// row gives it as its port, and a build with no resolver for the port names it in its error.
    const FAMILY: &'static str;

    /// The effect value for one prepared request on the stage's binding.
    /// `citing` holds the citation numbers the call's input carries, and stays
    /// out of the effect's identity.
    fn effect(
        label: &'static str,
        request: &Self::Request,
        citing: Option<Range<u64>>,
        binding: EffectBindingUse<Self>,
    ) -> Result<Self, AiRequestError>;

    /// The role-facing reply for one recorded outcome.
    fn reply(request: Self::Request, outcome: Self::Outcome) -> Self::Reply;

    /// Bind one configured or recorded model.
    fn bind(source: AiModelSource<Self::Resolver>) -> Result<AiBinding<Self>, AiBindingError>;
}

/// Where an AI stage's model comes from. A connected model writes
/// `request_timeout` as the deadline of each call.
pub enum AiModelSource<R: ?Sized> {
    /// Current configuration at the stage's point.
    Configured {
        stage: String,
        endpoint: AiEndpoint,
        model: String,
        request_timeout: Duration,
        resolver: Arc<R>,
    },
    /// The spec a reconstructed run's archive recorded. Strict replay never
    /// calls it, and a call through it answers that the endpoint is unreachable.
    Recorded {
        stage: String,
        spec: AiModelSpec,
        resolver: Arc<R>,
    },
    /// A spec an earlier run recorded, kept on resume for cursors with history.
    /// It connects through `endpoint` while that endpoint still serves the
    /// recorded target, and is otherwise unreachable.
    Kept {
        stage: String,
        spec: AiModelSpec,
        endpoint: Option<AiEndpoint>,
        request_timeout: Duration,
        resolver: Arc<R>,
    },
}

/// One AI stage's binding for one effect, with the spec the run records.
pub struct AiBinding<E: BoundEffect> {
    pub binding: EffectBinding<E>,
    pub spec: AiModelSpec,
}

impl<E: BoundEffect> Clone for AiBinding<E> {
    fn clone(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            spec: self.spec.clone(),
        }
    }
}

impl<E: BoundEffect> fmt::Debug for AiBinding<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AiBinding")
            .field("binding", &self.binding)
            .field("spec", &self.spec)
            .finish()
    }
}

/// Why an AI effect's binding could not be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AiBindingError {
    #[error(transparent)]
    Resolution(#[from] AiResolutionError),
    #[error("binding evidence is invalid: {0}")]
    Evidence(String),
    #[error(transparent)]
    Registration(#[from] EffectBindingBuildError),
}

/// A prepared request that could not become an effect.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct AiRequestError(pub String);
