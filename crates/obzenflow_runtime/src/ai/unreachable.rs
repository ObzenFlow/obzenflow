// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::{ChatModel, EmbeddingModel};
use crate::effects::EffectError;
use crate::systems::SystemAddress;
use async_trait::async_trait;
use obzenflow_core::ai::{
    AiModelSpec, ChatRequest, ChatResponse, EmbeddingRequest, EmbeddingResponse,
};
use obzenflow_core::event::{EffectFailureCode, EffectFailureSource, RetryDisposition};

pub(crate) struct UnreachableChatModel {
    endpoint: String,
    model: String,
}

impl UnreachableChatModel {
    pub(crate) fn new(spec: &AiModelSpec) -> Self {
        Self {
            endpoint: spec.endpoint.clone(),
            model: spec.model.clone(),
        }
    }
}

#[async_trait]
impl ChatModel for UnreachableChatModel {
    fn address(&self) -> Option<SystemAddress> {
        Some(SystemAddress::Model {
            endpoint: self.endpoint.clone(),
            model: self.model.clone(),
        })
    }

    async fn chat(&self, _: &ChatRequest) -> Result<ChatResponse, EffectError> {
        Err(unreachable("chat_model", &self.endpoint))
    }
}

pub(crate) struct UnreachableEmbeddingModel {
    endpoint: String,
    model: String,
}

impl UnreachableEmbeddingModel {
    pub(crate) fn new(spec: &AiModelSpec) -> Self {
        Self {
            endpoint: spec.endpoint.clone(),
            model: spec.model.clone(),
        }
    }
}

#[async_trait]
impl EmbeddingModel for UnreachableEmbeddingModel {
    fn address(&self) -> Option<SystemAddress> {
        Some(SystemAddress::Model {
            endpoint: self.endpoint.clone(),
            model: self.model.clone(),
        })
    }

    async fn embed(&self, _: &EmbeddingRequest) -> Result<EmbeddingResponse, EffectError> {
        Err(unreachable("embedding_model", &self.endpoint))
    }
}

fn unreachable(source: &'static str, endpoint: &str) -> EffectError {
    EffectError::DependencyFailed {
        failure_source: EffectFailureSource::new(source),
        code: EffectFailureCode::new("remote"),
        message: format!(
            "endpoint `{endpoint}` recorded this call, and the current configuration does not reach it"
        ),
        retry: RetryDisposition::NotRetryable,
    }
}
