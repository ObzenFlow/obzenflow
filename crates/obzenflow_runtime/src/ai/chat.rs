// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::effect::canonicalization_failed;
use super::unreachable::UnreachableChatModel;
use super::{
    AiBinding, AiBindingError, AiEffect, AiModelSource, AiRequestError, ChatModel,
    ChatModelResolver,
};
use crate::commands::AnswersEffect;
use crate::effects::{Call, Effect, EffectBindingUse, EffectError};
use crate::systems::Port;
use obzenflow_core::ai::{
    params_hash_for_chat, prompt_hash_for_chat, schema_hash_for_response_format, AiModelSpec,
    CanonicalizationComponent, ChatCompletionOutcome, ChatCompletionReply, ChatModelDescription,
    ChatRequest, ChatRequestSpec, ChatResponse, ChatResponseFormat, LlmHashes, LlmObservability,
};
use std::collections::BTreeSet;
use std::ops::Range;

/// `ChatCompletion` is the call of [`ChatModel::chat`] that an AI role selects.
pub type ChatCompletion = Call<ChatRequest>;

impl AiEffect for ChatCompletion {
    type Request = ChatRequestSpec;
    type Reply = ChatCompletionReply;
    type Resolver = dyn ChatModelResolver;
    type Description = ChatModelDescription;

    const SECTION: &'static str = "ai.models";
    const FAMILY: &'static str = "ChatModel";

    fn effect(
        description: &ChatModelDescription,
        request: &ChatRequestSpec,
        binding: EffectBindingUse<Self>,
    ) -> Result<Self, AiRequestError> {
        Ok(Call::new(request.bind_target(&description.target), binding))
    }

    fn observation(
        description: &ChatModelDescription,
        effect: &Self,
    ) -> Result<LlmObservability, AiRequestError> {
        let request = &effect.request;
        let prompt_hash = prompt_hash_for_chat(&request.messages).map_err(|error| {
            canonicalization_failed("chat", CanonicalizationComponent::Prompt, error)
        })?;
        let schema_hash = schema_hash_for_response_format(request.response_format.as_ref())
            .map_err(|error| {
                canonicalization_failed("chat", CanonicalizationComponent::ResponseSchema, error)
            })?;
        let params_hash = params_hash_for_chat(request).map_err(|error| {
            canonicalization_failed("chat", CanonicalizationComponent::Parameters, error)
        })?;
        let mut hashes = LlmHashes::new(prompt_hash, params_hash);
        hashes.schema_hash = schema_hash;
        let mut observation =
            LlmObservability::new(request.provider.clone(), request.model.clone(), hashes);
        observation.estimated_input_tokens = Some(
            description
                .estimator
                .estimator()
                .estimate_chat_request(request),
        );
        observation.estimated_input_resolution = Some(description.estimator.info().clone());
        Ok(observation)
    }

    fn reply(
        request: ChatRequestSpec,
        mut observation: LlmObservability,
        mut response: ChatResponse,
        citing: Option<Range<u64>>,
    ) -> Result<ChatCompletionReply, EffectError> {
        observation.removed_citations = match (&citing, &request.response_format) {
            (Some(numbers), None | Some(ChatResponseFormat::Text)) => {
                response.remove_citations_outside(numbers)
            }
            _ => BTreeSet::new(),
        };
        observation.usage = response.usage.clone();
        Ok(ChatCompletionReply::new(
            request,
            ChatCompletionOutcome {
                response,
                observability: observation,
            },
        ))
    }

    fn bind(
        source: AiModelSource<dyn ChatModelResolver>,
    ) -> Result<AiBinding<Self>, AiBindingError> {
        let (endpoint, description, port): (String, _, Port<dyn ChatModel>) = match source {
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
                let port = Port::to(UnreachableChatModel::new(&spec));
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
                    None => Port::to(UnreachableChatModel::new(&spec)),
                };
                (spec.endpoint, description, port)
            }
        };
        let spec = AiModelSpec {
            effect_type: Self::EFFECT_TYPE.to_string(),
            endpoint,
            provider: description.target.provider.clone(),
            model: description.target.model.clone(),
            binding_fingerprint: description
                .target
                .binding_fingerprint
                .as_ref()
                .map(|fingerprint| fingerprint.as_str().to_string())
                .unwrap_or_default(),
            estimator: Some(description.estimator.info().clone()),
        };
        let declaration = <Port<dyn ChatModel> as AnswersEffect<Self>>::declaration(&port)
            .map_err(|error| AiBindingError::Registration(error.into_build_error()))?;
        Ok(AiBinding {
            declaration,
            description,
            spec,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::systems::SystemAddress;
    use obzenflow_core::ai::{
        AiEndpoint, AiProvider, AiResolutionError, ChatBindingFingerprint, ChatTarget,
        HeuristicTokenEstimator, ResolvedTokenEstimator, TokenEstimatorFallbackReason,
        TokenEstimatorResolutionInfo,
    };
    use std::sync::Arc;
    use std::time::Duration;

    struct RecordedOnly;

    impl ChatModelResolver for RecordedOnly {
        fn serves(&self, _: &AiProvider) -> bool {
            true
        }

        fn describe(
            &self,
            _: &AiEndpoint,
            _: &str,
        ) -> Result<ChatModelDescription, AiResolutionError> {
            unreachable!("a strict replay describes only the recorded spec")
        }

        fn describe_recorded(
            &self,
            spec: &AiModelSpec,
        ) -> Result<ChatModelDescription, AiResolutionError> {
            Ok(ChatModelDescription {
                target: ChatTarget::with_binding_fingerprint(
                    spec.provider.clone(),
                    spec.model.clone(),
                    ChatBindingFingerprint::new(spec.binding_fingerprint.clone()),
                ),
                estimator: ResolvedTokenEstimator::new(
                    Arc::new(HeuristicTokenEstimator::default()),
                    TokenEstimatorResolutionInfo::heuristic(
                        &spec.model,
                        TokenEstimatorFallbackReason::ExplicitHeuristic,
                        None,
                    ),
                ),
            })
        }

        fn port(
            &self,
            _: &AiEndpoint,
            _: &ChatModelDescription,
            _: Duration,
        ) -> Port<dyn ChatModel> {
            unreachable!("a strict replay builds no model")
        }
    }

    fn recorded() -> AiBinding<ChatCompletion> {
        ChatCompletion::bind(AiModelSource::Recorded {
            spec: AiModelSpec {
                effect_type: ChatCompletion::EFFECT_TYPE.to_string(),
                endpoint: "ollama".to_string(),
                provider: AiProvider::new("ollama"),
                model: "llama3.1:8b".to_string(),
                binding_fingerprint: "sha256:recorded".to_string(),
                estimator: None,
            },
            resolver: Arc::new(RecordedOnly),
        })
        .expect("a recorded spec binds its stand-in")
    }

    #[test]
    fn chat_port_recorded_returns_unreachable_type() {
        assert_eq!(
            recorded()
                .declaration
                .system()
                .map(|system| system.type_path()),
            Some("obzenflow_runtime::ai::unreachable::UnreachableChatModel")
        );
    }

    #[test]
    fn chat_port_recorded_states_model_address() {
        let binding = recorded();
        assert_eq!(
            binding
                .declaration
                .system()
                .and_then(|system| system.address()),
            Some(&SystemAddress::Model {
                endpoint: "ollama".to_string(),
                model: "llama3.1:8b".to_string(),
            })
        );
        assert_eq!(binding.declaration.port(), Some("ChatModel"));
        assert_eq!(binding.declaration.method(), Some("chat"));
    }
}
