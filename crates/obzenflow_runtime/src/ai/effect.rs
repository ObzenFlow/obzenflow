// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::{ChatModelResolver, EmbeddingModelResolver};
use crate::effects::{
    BoundEffect, EffectBindingBuildError, EffectBindingUse, EffectDeclaration, EffectError,
    EffectName, RecordedReply,
};
use obzenflow_core::ai::{
    AiEndpoint, AiModelSpec, AiProvider, AiResolutionError, CanonicalizationComponent,
    LlmObservability,
};
use serde::{de::DeserializeOwned, Serialize};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

const MAX_CANONICALIZATION_DETAIL_BYTES: usize = 512;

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

/// `AiEffect` is the call of a model port's method, which only an `ai!` stage performs. The
/// configuration binds the port at the stage's point, or the run's archive gives it on
/// reconstruction.
pub trait AiEffect:
    BoundEffect<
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
    #[doc(hidden)]
    type Description: Clone + Send + Sync + 'static;

    /// The configuration section that selects this family's models.
    const SECTION: &'static str;
    /// `AiEffect::FAMILY` is the name of the model port of the effect, such as `ChatModel`. A
    /// build with no resolver for the port names it in its error.
    const FAMILY: &'static str;

    /// `effect` gives the call of one prepared request through the port of the model that
    /// `description` describes.
    #[doc(hidden)]
    fn effect(
        description: &Self::Description,
        request: &Self::Request,
        binding: EffectBindingUse<Self>,
    ) -> Result<Self, AiRequestError>;

    /// `observation` gives the observation of one call before its reply, with its hashes, its
    /// provider and model, and the estimate of its input.
    #[doc(hidden)]
    fn observation(
        description: &Self::Description,
        effect: &Self,
    ) -> Result<LlmObservability, AiRequestError>;

    /// `reply` gives the reply of the role for one recorded outcome. `citing` holds the citation
    /// numbers that the input of the call carries.
    #[doc(hidden)]
    fn reply(
        request: Self::Request,
        observation: LlmObservability,
        outcome: Self::Outcome,
        citing: Option<Range<u64>>,
    ) -> Result<Self::Reply, EffectError>;

    /// `bind` binds one configured, kept or recorded model.
    #[doc(hidden)]
    fn bind(source: AiModelSource<Self::Resolver>) -> Result<AiBinding<Self>, AiBindingError>;
}

/// Where an AI stage's model comes from. A connected model writes
/// `request_timeout` as the deadline of each call.
pub enum AiModelSource<R: ?Sized> {
    /// Current configuration at the stage's point.
    Configured {
        endpoint: AiEndpoint,
        model: String,
        request_timeout: Duration,
        resolver: Arc<R>,
    },
    /// The spec a reconstructed run's archive recorded. Strict replay never
    /// calls it, and a call through it answers that the endpoint is unreachable.
    Recorded { spec: AiModelSpec, resolver: Arc<R> },
    /// A spec an earlier run recorded, kept on resume for cursors with history.
    /// It connects through `endpoint` while that endpoint still serves the
    /// recorded target, and is otherwise unreachable.
    Kept {
        spec: AiModelSpec,
        endpoint: Option<AiEndpoint>,
        request_timeout: Duration,
        resolver: Arc<R>,
    },
}

/// `AiBinding` is the port of one AI stage for one effect, with the description of its model
/// and the spec that the run records.
#[doc(hidden)]
pub struct AiBinding<E: AiEffect> {
    pub declaration: EffectDeclaration,
    pub description: E::Description,
    pub spec: AiModelSpec,
}

impl<E: AiEffect> Clone for AiBinding<E> {
    fn clone(&self) -> Self {
        Self {
            declaration: self.declaration.clone(),
            description: self.description.clone(),
            spec: self.spec.clone(),
        }
    }
}

impl<E: AiEffect> fmt::Debug for AiBinding<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AiBinding")
            .field("declaration", &self.declaration)
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

/// Why an AI effect's binding could not be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AiBindingError {
    #[error(transparent)]
    Resolution(#[from] AiResolutionError),
    #[error(transparent)]
    Registration(#[from] EffectBindingBuildError),
}

/// A prepared request that could not become an effect.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct AiRequestError(pub String);

pub(super) fn canonicalization_failed(
    family: &str,
    component: CanonicalizationComponent,
    error: impl fmt::Display,
) -> AiRequestError {
    let mut detail = error.to_string();
    if detail.len() > MAX_CANONICALIZATION_DETAIL_BYTES {
        let mut boundary = MAX_CANONICALIZATION_DETAIL_BYTES;
        while !detail.is_char_boundary(boundary) {
            boundary -= 1;
        }
        detail.truncate(boundary);
    }
    AiRequestError(format!(
        "{family} request {component:?} canonicalization failed: {detail}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalization_detail_utf8_boundary_truncated() {
        let diagnostic = format!("{}é", "x".repeat(MAX_CANONICALIZATION_DETAIL_BYTES - 1));

        let AiRequestError(message) =
            canonicalization_failed("chat", CanonicalizationComponent::Prompt, diagnostic);
        let detail = message
            .strip_prefix("chat request Prompt canonicalization failed: ")
            .expect("the message names the component");

        assert_eq!(detail, "x".repeat(MAX_CANONICALIZATION_DETAIL_BYTES - 1));
        assert!(detail.len() <= MAX_CANONICALIZATION_DETAIL_BYTES);
    }
}
