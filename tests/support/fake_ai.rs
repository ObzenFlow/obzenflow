// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use async_trait::async_trait;
use obzenflow_adapters::ai::ai_provider_error_to_effect_error;
use obzenflow_core::ai::{
    chat_binding_fingerprint, embedding_binding_fingerprint, AiEndpoint, AiModelSpec,
    AiProviderError, AiResolutionError, ChatBindingFingerprint, ChatModelDescription, ChatRequest,
    ChatResponse, ChatTarget, EmbeddingBindingFingerprint, EmbeddingDimensions,
    EmbeddingModelDescription, EmbeddingRequest, EmbeddingResponse, EmbeddingTarget,
    HeuristicTokenEstimator, ResolvedTokenEstimator, TokenEstimatorFallbackReason,
    TokenEstimatorResolutionInfo,
};
use obzenflow_core::config::{ConfigScope, ConfigSource};
use obzenflow_runtime::ai::{
    AiModelResolvers, ChatModel, ChatModelResolver, EmbeddingModel, EmbeddingModelResolver,
};
use obzenflow_runtime::effects::{EffectError, EffectPortResolutionError};
use obzenflow_runtime::run_context::FlowBuildContext;
use obzenflow_runtime::runtime_config::{
    AiEndpointTables, CandidateSet, ConfigValue, ResolvedRuntimeConfig, ScopedCandidate,
};
use obzenflow_runtime::systems::{Port, SystemAddress, SystemConfig};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub type Reply = Arc<dyn Fn(&ChatRequest) -> Result<ChatResponse, AiProviderError> + Send + Sync>;

pub type HangFilter = Arc<dyn Fn(&ChatRequest) -> bool + Send + Sync>;

#[derive(Debug, Clone)]
pub struct RecordedCall {
    pub endpoint: String,
    pub url: Option<String>,
    pub credential: Option<String>,
    pub model: String,
    pub request: ChatRequest,
}

#[derive(Clone)]
pub struct FakeChatModels {
    pub calls: Arc<AtomicUsize>,
    pub connects: Arc<AtomicUsize>,
    pub recorded: Arc<Mutex<Vec<RecordedCall>>>,
    pub request_timeouts: Arc<Mutex<Vec<Duration>>>,
    reply: Reply,
    forbidden: bool,
    hang: Option<(HangFilter, Arc<tokio::sync::Notify>)>,
    gate: Option<Arc<tokio::sync::Semaphore>>,
    call_log: Option<std::path::PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LoggedCall {
    pub endpoint: String,
    pub model: String,
    pub prompt: String,
}

impl FakeChatModels {
    pub fn replying(text: impl Fn(&ChatRequest) -> String + Send + Sync + 'static) -> Self {
        Self::with_reply(move |request| Ok(response(text(request))))
    }

    pub fn with_reply(
        reply: impl Fn(&ChatRequest) -> Result<ChatResponse, AiProviderError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
            connects: Arc::new(AtomicUsize::new(0)),
            recorded: Arc::new(Mutex::new(Vec::new())),
            request_timeouts: Arc::new(Mutex::new(Vec::new())),
            reply: Arc::new(reply),
            forbidden: false,
            hang: None,
            gate: None,
            call_log: None,
        }
    }

    pub fn with_call_log(mut self, path: std::path::PathBuf) -> Self {
        self.call_log = Some(path);
        self
    }

    pub fn hanging_when(
        entered: Arc<tokio::sync::Notify>,
        filter: impl Fn(&ChatRequest) -> bool + Send + Sync + 'static,
        text: &'static str,
    ) -> Self {
        Self {
            hang: Some((Arc::new(filter), entered)),
            ..Self::replying(move |_| text.to_string())
        }
    }

    pub fn gated(release: Arc<tokio::sync::Semaphore>, text: &'static str) -> Self {
        Self {
            gate: Some(release),
            ..Self::replying(move |_| text.to_string())
        }
    }

    pub fn forbidden() -> Self {
        Self {
            forbidden: true,
            ..Self::replying(|_| String::new())
        }
    }

    pub fn hanging(entered: Arc<tokio::sync::Notify>) -> Self {
        Self::hanging_when(entered, |_| true, "")
    }

    pub fn resolvers(&self) -> AiModelResolvers {
        AiModelResolvers::default().chat(self.clone())
    }

    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn connect_count(&self) -> usize {
        self.connects.load(Ordering::SeqCst)
    }
}

pub fn response(text: impl Into<String>) -> ChatResponse {
    ChatResponse {
        text: text.into(),
        tool_calls: Vec::new(),
        usage: None,
        raw: None,
    }
}

pub fn last_user_message(request: &ChatRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role.as_str() == "user")
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

fn heuristic(model: &str) -> TokenEstimatorResolutionInfo {
    TokenEstimatorResolutionInfo::heuristic(
        model,
        TokenEstimatorFallbackReason::ExplicitHeuristic,
        None,
    )
}

fn endpoint_identity(endpoint: &AiEndpoint) -> String {
    endpoint.base_url.as_ref().map_or_else(
        || format!("builtin:{}", endpoint.name),
        |url| url.to_string(),
    )
}

impl ChatModelResolver for FakeChatModels {
    fn serves(&self, _: &obzenflow_core::ai::AiProvider) -> bool {
        true
    }

    fn describe(
        &self,
        endpoint: &AiEndpoint,
        model: &str,
    ) -> Result<ChatModelDescription, AiResolutionError> {
        Ok(ChatModelDescription {
            target: ChatTarget::with_binding_fingerprint(
                endpoint.provider.clone(),
                model,
                chat_binding_fingerprint(&endpoint.provider, model, &endpoint_identity(endpoint)),
            ),
            estimator: ResolvedTokenEstimator::new(
                Arc::new(HeuristicTokenEstimator::default()),
                heuristic(model),
            ),
        })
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
                spec.estimator
                    .clone()
                    .unwrap_or_else(|| heuristic(&spec.model)),
            ),
        })
    }

    fn port(
        &self,
        endpoint: &AiEndpoint,
        description: &ChatModelDescription,
        request_timeout: Duration,
    ) -> Port<dyn ChatModel> {
        Port::deferred(FakeModelConfig {
            models: self.clone(),
            endpoint: endpoint.clone(),
            model: description.target.model.clone(),
            request_timeout,
        })
    }
}

struct FakeModelConfig<M> {
    models: M,
    endpoint: AiEndpoint,
    model: String,
    request_timeout: Duration,
}

impl<M> FakeModelConfig<M> {
    fn model_address(&self) -> SystemAddress {
        SystemAddress::Model {
            endpoint: self.endpoint.name.clone(),
            model: self.model.clone(),
        }
    }
}

impl SystemConfig for FakeModelConfig<FakeChatModels> {
    type System = FakeChatModel;

    fn resolve(&self) -> Result<FakeChatModel, EffectPortResolutionError> {
        self.models.connects.fetch_add(1, Ordering::SeqCst);
        self.models
            .request_timeouts
            .lock()
            .unwrap()
            .push(self.request_timeout);
        Ok(FakeChatModel {
            model: self.model.clone(),
            endpoint: self.endpoint.name.clone(),
            url: self.endpoint.base_url.as_ref().map(|url| url.to_string()),
            credential: self
                .endpoint
                .api_key_env
                .as_ref()
                .map(|env| env.env_name().to_string()),
            models: self.models.clone(),
        })
    }

    fn address(&self) -> Option<SystemAddress> {
        Some(self.model_address())
    }
}

struct FakeChatModel {
    model: String,
    endpoint: String,
    url: Option<String>,
    credential: Option<String>,
    models: FakeChatModels,
}

#[async_trait]
impl ChatModel for FakeChatModel {
    async fn chat(&self, request: &ChatRequest) -> Result<ChatResponse, EffectError> {
        self.models.calls.fetch_add(1, Ordering::SeqCst);
        assert!(
            !self.models.forbidden,
            "a strict replay must not call the model"
        );
        self.models
            .recorded
            .lock()
            .expect("recorded calls")
            .push(RecordedCall {
                endpoint: self.endpoint.clone(),
                url: self.url.clone(),
                credential: self.credential.clone(),
                model: self.model.clone(),
                request: request.clone(),
            });
        if let Some(path) = &self.models.call_log {
            let mut line = serde_json::to_vec(&LoggedCall {
                endpoint: self.endpoint.clone(),
                model: self.model.clone(),
                prompt: last_user_message(request),
            })
            .expect("a call log line encodes");
            line.push(b'\n');
            std::io::Write::write_all(
                &mut std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .expect("the call log opens"),
                &line,
            )
            .expect("the call log records the call");
        }
        if let Some((filter, entered)) = &self.models.hang {
            if filter(request) {
                entered.notify_one();
                return std::future::pending().await;
            }
        }
        if let Some(release) = &self.models.gate {
            release
                .acquire()
                .await
                .expect("the provider gate remains open")
                .forget();
        }
        (self.models.reply)(request)
            .map_err(|error| ai_provider_error_to_effect_error(error, "chat_model"))
    }
}

pub type EmbeddingReply =
    Arc<dyn Fn(&EmbeddingRequest) -> Result<EmbeddingResponse, AiProviderError> + Send + Sync>;

#[derive(Clone)]
pub struct FakeEmbeddingModels {
    pub calls: Arc<AtomicUsize>,
    pub connects: Arc<AtomicUsize>,
    pub request_timeouts: Arc<Mutex<Vec<Duration>>>,
    reply: EmbeddingReply,
    forbidden: bool,
    hang: Option<Arc<tokio::sync::Notify>>,
    serves_only: Option<obzenflow_core::ai::AiProvider>,
}

impl FakeEmbeddingModels {
    pub fn constant(vector: Vec<f32>) -> Self {
        Self::with_reply(move |request| {
            Ok(EmbeddingResponse {
                vectors: request.inputs.iter().map(|_| vector.clone()).collect(),
                vector_dim: EmbeddingDimensions::try_from(vector.len() as u32)
                    .expect("a fixture vector has a valid width"),
                usage: None,
            })
        })
    }

    pub fn with_reply(
        reply: impl Fn(&EmbeddingRequest) -> Result<EmbeddingResponse, AiProviderError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
            connects: Arc::new(AtomicUsize::new(0)),
            request_timeouts: Arc::new(Mutex::new(Vec::new())),
            reply: Arc::new(reply),
            forbidden: false,
            hang: None,
            serves_only: None,
        }
    }

    pub fn forbidden() -> Self {
        Self {
            forbidden: true,
            ..Self::constant(vec![0.0])
        }
    }

    pub fn hanging(entered: Arc<tokio::sync::Notify>) -> Self {
        Self {
            hang: Some(entered),
            ..Self::constant(vec![0.0])
        }
    }

    pub fn serving_only(provider: &str) -> Self {
        Self {
            serves_only: Some(obzenflow_core::ai::AiProvider::new(provider)),
            ..Self::constant(vec![0.0])
        }
    }

    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn connect_count(&self) -> usize {
        self.connects.load(Ordering::SeqCst)
    }
}

impl EmbeddingModelResolver for FakeEmbeddingModels {
    fn serves(&self, provider: &obzenflow_core::ai::AiProvider) -> bool {
        self.serves_only
            .as_ref()
            .is_none_or(|served| served == provider)
    }

    fn describe(
        &self,
        endpoint: &AiEndpoint,
        model: &str,
    ) -> Result<EmbeddingModelDescription, AiResolutionError> {
        Ok(EmbeddingModelDescription {
            target: EmbeddingTarget::new(
                endpoint.provider.clone(),
                model,
                embedding_binding_fingerprint(
                    &endpoint.provider,
                    model,
                    &endpoint_identity(endpoint),
                ),
            ),
        })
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
        endpoint: &AiEndpoint,
        description: &EmbeddingModelDescription,
        request_timeout: Duration,
    ) -> Port<dyn EmbeddingModel> {
        Port::deferred(FakeModelConfig {
            models: self.clone(),
            endpoint: endpoint.clone(),
            model: description.target.model.clone(),
            request_timeout,
        })
    }
}

impl SystemConfig for FakeModelConfig<FakeEmbeddingModels> {
    type System = FakeEmbeddingModel;

    fn resolve(&self) -> Result<FakeEmbeddingModel, EffectPortResolutionError> {
        self.models.connects.fetch_add(1, Ordering::SeqCst);
        self.models
            .request_timeouts
            .lock()
            .unwrap()
            .push(self.request_timeout);
        Ok(FakeEmbeddingModel {
            models: self.models.clone(),
        })
    }

    fn address(&self) -> Option<SystemAddress> {
        Some(self.model_address())
    }
}

struct FakeEmbeddingModel {
    models: FakeEmbeddingModels,
}

#[async_trait]
impl EmbeddingModel for FakeEmbeddingModel {
    async fn embed(&self, request: &EmbeddingRequest) -> Result<EmbeddingResponse, EffectError> {
        self.models.calls.fetch_add(1, Ordering::SeqCst);
        assert!(
            !self.models.forbidden,
            "a strict replay must not call the model"
        );
        if let Some(entered) = &self.models.hang {
            entered.notify_one();
            return std::future::pending().await;
        }
        (self.models.reply)(request)
            .map_err(|error| ai_provider_error_to_effect_error(error, "embedding_model"))
    }
}

pub fn resolvers(chat: &FakeChatModels, embedding: &FakeEmbeddingModels) -> AiModelResolvers {
    AiModelResolvers::default()
        .chat(chat.clone())
        .embedding(embedding.clone())
}

pub type Candidate = (&'static str, ConfigScope, ConfigValue);

pub fn chat_model(model: &str) -> Candidate {
    (
        "ai.models.model",
        ConfigScope::Global,
        ConfigValue::Text(model.to_string()),
    )
}

pub fn embedding_model(model: &str) -> Candidate {
    (
        "ai.embeddings.model",
        ConfigScope::Global,
        ConfigValue::Text(model.to_string()),
    )
}

pub fn enforced_backpressure(window: u64) -> Vec<Candidate> {
    vec![
        (
            "runtime.backpressure.mode",
            ConfigScope::Flow,
            ConfigValue::Text("enforce".to_owned()),
        ),
        (
            "runtime.backpressure.window",
            ConfigScope::Flow,
            ConfigValue::U64(window),
        ),
        (
            "runtime.backpressure.stall_timeout_ms",
            ConfigScope::Flow,
            ConfigValue::U64(3_000),
        ),
    ]
}

pub fn runtime_config(
    candidates: impl IntoIterator<Item = Candidate>,
    endpoints: AiEndpointTables,
) -> Arc<ResolvedRuntimeConfig> {
    let mut set = CandidateSet::default();
    for (key, scope, value) in candidates {
        set.admit(ScopedCandidate::unqualified(
            key,
            scope,
            ConfigSource::File,
            value,
        ))
        .expect("the test candidate admits");
    }
    Arc::new(ResolvedRuntimeConfig::new(set).with_ai_endpoints(endpoints))
}

pub fn build_context(models: &FakeChatModels, model: &str) -> FlowBuildContext {
    build_context_with(models, [chat_model(model)])
}

pub fn build_context_with(
    models: &FakeChatModels,
    candidates: impl IntoIterator<Item = Candidate>,
) -> FlowBuildContext {
    FlowBuildContext::new(runtime_config(candidates, AiEndpointTables::default()))
        .with_ai_models(models.resolvers())
}
