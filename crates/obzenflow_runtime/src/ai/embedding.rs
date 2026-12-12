// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::effect::canonicalization_failed;
use super::unreachable::UnreachableEmbeddingModel;
use super::{
    AiBinding, AiBindingError, AiEffect, AiModelSource, AiRequestError, EmbeddingModel,
    EmbeddingModelResolver,
};
use crate::commands::AnswersEffect;
use crate::effects::{Call, Effect, EffectBindingUse, EffectError};
use crate::systems::Port;
use obzenflow_core::ai::{
    params_hash_for_embedding, prompt_hash_for_embedding_inputs, AiModelSpec,
    CanonicalizationComponent, EmbeddingDimensions, EmbeddingGenerationOutcome,
    EmbeddingGenerationReply, EmbeddingModelDescription, EmbeddingRequest, EmbeddingRequestSpec,
    EmbeddingResponse, LlmHashes, LlmObservability,
};
use obzenflow_core::event::{EffectFailureCode, EffectFailureSource, RetryDisposition};
use std::ops::Range;

/// `EmbeddingGeneration` is the call of [`EmbeddingModel::embed`] that an AI role selects.
pub type EmbeddingGeneration = Call<EmbeddingRequest>;

impl AiEffect for EmbeddingGeneration {
    type Request = EmbeddingRequestSpec;
    type Reply = EmbeddingGenerationReply;
    type Resolver = dyn EmbeddingModelResolver;
    type Description = EmbeddingModelDescription;

    const SECTION: &'static str = "ai.embeddings";
    const FAMILY: &'static str = "EmbeddingModel";

    fn effect(
        description: &EmbeddingModelDescription,
        request: &EmbeddingRequestSpec,
        binding: EffectBindingUse<Self>,
    ) -> Result<Self, AiRequestError> {
        if request.inputs.is_empty() {
            return Err(AiRequestError(
                "embedding request requires at least one input".to_string(),
            ));
        }
        Ok(Call::new(request.bind_target(&description.target), binding))
    }

    fn observation(
        _: &EmbeddingModelDescription,
        effect: &Self,
    ) -> Result<LlmObservability, AiRequestError> {
        let request = &effect.request;
        let prompt_hash = prompt_hash_for_embedding_inputs(&request.inputs).map_err(|error| {
            canonicalization_failed("embedding", CanonicalizationComponent::Prompt, error)
        })?;
        let params_hash = params_hash_for_embedding(request).map_err(|error| {
            canonicalization_failed("embedding", CanonicalizationComponent::Parameters, error)
        })?;
        Ok(LlmObservability::new(
            request.provider.clone(),
            request.model.clone(),
            LlmHashes::new(prompt_hash, params_hash),
        ))
    }

    fn reply(
        request: EmbeddingRequestSpec,
        mut observation: LlmObservability,
        response: EmbeddingResponse,
        _: Option<Range<u64>>,
    ) -> Result<EmbeddingGenerationReply, EffectError> {
        let response = validate_response(&request, response)?;
        observation.usage = response.usage.clone();
        Ok(EmbeddingGenerationReply::new(
            request,
            EmbeddingGenerationOutcome {
                response,
                observability: observation,
            },
        ))
    }

    fn bind(
        source: AiModelSource<dyn EmbeddingModelResolver>,
    ) -> Result<AiBinding<Self>, AiBindingError> {
        let (endpoint, description, port): (String, _, Port<dyn EmbeddingModel>) = match source {
            AiModelSource::Configured {
                endpoint,
                model,
                request_timeout,
                resolver,
            } => {
                let description = resolver.describe(&endpoint, &model)?;
                let port = resolver.port(&endpoint, &description, request_timeout);
                (endpoint.name, description, port)
            }
            AiModelSource::Recorded { spec, resolver } => {
                let description = resolver.describe_recorded(&spec)?;
                let port = Port::to(UnreachableEmbeddingModel::new(&spec));
                (spec.endpoint, description, port)
            }
            AiModelSource::Kept {
                spec,
                endpoint,
                request_timeout,
                resolver,
            } => {
                let description = resolver.describe_recorded(&spec)?;
                let serving = endpoint.filter(|endpoint| {
                    resolver
                        .describe(endpoint, &spec.model)
                        .is_ok_and(|current| {
                            current.target.binding_fingerprint
                                == description.target.binding_fingerprint
                        })
                });
                let port = match serving {
                    Some(endpoint) => resolver.port(&endpoint, &description, request_timeout),
                    None => Port::to(UnreachableEmbeddingModel::new(&spec)),
                };
                (spec.endpoint, description, port)
            }
        };
        let spec = AiModelSpec {
            effect_type: Self::EFFECT_TYPE.to_string(),
            endpoint,
            provider: description.target.provider.clone(),
            model: description.target.model.clone(),
            binding_fingerprint: description.target.binding_fingerprint.as_str().to_string(),
            estimator: None,
        };
        let declaration = <Port<dyn EmbeddingModel> as AnswersEffect<Self>>::declaration(&port)
            .map_err(|error| AiBindingError::Registration(error.into_build_error()))?;
        Ok(AiBinding {
            declaration,
            description,
            spec,
        })
    }
}

fn validate_response(
    request: &EmbeddingRequestSpec,
    mut response: EmbeddingResponse,
) -> Result<EmbeddingResponse, EffectError> {
    if response.vectors.len() != request.inputs.len() {
        return Err(invalid_response(format!(
            "embedding response cardinality mismatch: expected {}, observed {}",
            request.inputs.len(),
            response.vectors.len()
        )));
    }

    let observed_width = response.vectors.first().map(Vec::len).unwrap_or_default();
    let observed_width = u32::try_from(observed_width)
        .ok()
        .and_then(|width| EmbeddingDimensions::try_from(width).ok())
        .ok_or_else(|| invalid_response("embedding response vectors must have non-zero width"))?;

    if response
        .vectors
        .iter()
        .any(|vector| vector.len() != observed_width.get() as usize)
    {
        return Err(invalid_response(
            "embedding response vectors must have one common width",
        ));
    }
    if response.vector_dim != observed_width {
        return Err(invalid_response(format!(
            "embedding response vector_dim mismatch: declared {}, observed {}",
            response.vector_dim, observed_width
        )));
    }
    if let Some(requested) = request.params.dimensions {
        if requested != observed_width {
            return Err(invalid_response(format!(
                "embedding response width mismatch: requested {}, observed {}",
                requested, observed_width
            )));
        }
    }

    response.vector_dim = observed_width;
    Ok(response)
}

fn invalid_response(message: impl Into<String>) -> EffectError {
    EffectError::BoundaryRejected {
        rejected_by: EffectFailureSource::new("embedding_model"),
        code: EffectFailureCode::new("invalid_response"),
        message: message.into(),
        retry: RetryDisposition::NotRetryable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::effects::{EffectGuarantee, EffectOutcomeKind};
    use obzenflow_core::ai::{
        AiEndpoint, AiProvider, AiResolutionError, EmbeddingBindingFingerprint, EmbeddingParams,
        EmbeddingTarget,
    };
    use std::sync::Arc;
    use std::time::Duration;

    struct RecordedOnly;

    impl EmbeddingModelResolver for RecordedOnly {
        fn serves(&self, _: &AiProvider) -> bool {
            true
        }

        fn describe(
            &self,
            _: &AiEndpoint,
            _: &str,
        ) -> Result<EmbeddingModelDescription, AiResolutionError> {
            unreachable!("a strict replay describes only the recorded spec")
        }

        fn describe_recorded(
            &self,
            spec: &AiModelSpec,
        ) -> Result<EmbeddingModelDescription, AiResolutionError> {
            Ok(EmbeddingModelDescription {
                target: EmbeddingTarget::new(
                    spec.provider.clone(),
                    spec.model.clone(),
                    EmbeddingBindingFingerprint::new(spec.binding_fingerprint.clone()),
                ),
            })
        }

        fn port(
            &self,
            _: &AiEndpoint,
            _: &EmbeddingModelDescription,
            _: Duration,
        ) -> Port<dyn EmbeddingModel> {
            unreachable!("a strict replay builds no model")
        }
    }

    fn recorded() -> AiBinding<EmbeddingGeneration> {
        EmbeddingGeneration::bind(AiModelSource::Recorded {
            spec: AiModelSpec {
                effect_type: EmbeddingGeneration::EFFECT_TYPE.to_string(),
                endpoint: "ollama".to_string(),
                provider: AiProvider::new("ollama"),
                model: "nomic-embed-text".to_string(),
                binding_fingerprint: "sha256:recorded".to_string(),
                estimator: None,
            },
            resolver: Arc::new(RecordedOnly),
        })
        .expect("a recorded spec binds its stand-in")
    }

    #[test]
    fn embedding_port_recorded_returns_unreachable_type() {
        assert_eq!(
            recorded()
                .declaration
                .system()
                .map(|system| system.type_path()),
            Some("obzenflow_runtime::ai::unreachable::UnreachableEmbeddingModel")
        );
    }

    #[test]
    fn embedding_call_contract_matches_release() {
        let declaration = recorded().declaration;
        assert_eq!(
            EmbeddingGeneration::EFFECT_TYPE,
            "obzenflow.ai.embedding_generation"
        );
        assert_eq!(EmbeddingGeneration::SCHEMA_VERSION, 2);
        assert_eq!(EmbeddingGeneration::GUARANTEE, EffectGuarantee::AtLeastOnce);
        assert_eq!(declaration.outcome_kind(), EffectOutcomeKind::RecordedReply);
        assert!(declaration.public_outcome_fact_types().is_empty());
    }

    fn request(dimensions: Option<EmbeddingDimensions>) -> EmbeddingRequestSpec {
        EmbeddingRequestSpec {
            inputs: vec!["one".to_string(), "two".to_string()],
            params: EmbeddingParams { dimensions },
        }
    }

    #[test]
    fn embedding_reply_mixed_width_refused() {
        let dimensions = EmbeddingDimensions::try_from(2).unwrap();
        let response = EmbeddingResponse {
            vectors: vec![vec![1.0, 2.0], vec![3.0, 4.0]],
            vector_dim: dimensions,
            usage: None,
        };
        assert_eq!(
            validate_response(&request(Some(dimensions)), response)
                .unwrap()
                .vector_dim,
            dimensions
        );

        let mixed = EmbeddingResponse {
            vectors: vec![vec![1.0, 2.0], vec![3.0]],
            vector_dim: dimensions,
            usage: None,
        };
        assert!(matches!(
            validate_response(&request(Some(dimensions)), mixed),
            Err(EffectError::BoundaryRejected { .. })
        ));
    }
}
