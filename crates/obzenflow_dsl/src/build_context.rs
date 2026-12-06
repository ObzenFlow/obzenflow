// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_adapters::middleware::control::ControlPolicyTelemetryRegistry;
use obzenflow_core::metrics::MetricsSnapshotExporter;
use obzenflow_runtime::ai::AiModelResolvers;
use obzenflow_runtime::runtime_config::{ApplicationSettingsError, ResolvedRuntimeConfig};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::{Arc, OnceLock};

/// `FlowBuildContext` holds the inputs that a host gives to the build of one flow. These are the
/// resolved runtime configuration, the metrics exporter and the telemetry registry of the run when
/// the run reports metrics, and the model resolvers of AI stages. The context also keeps the one
/// extraction of the `[app]` table that the build makes.
#[derive(Clone)]
pub struct FlowBuildContext {
    runtime_config: Arc<ResolvedRuntimeConfig>,
    metrics_exporter: Option<Arc<dyn MetricsSnapshotExporter>>,
    control_policy_telemetry: Option<Arc<ControlPolicyTelemetryRegistry>>,
    app_settings: Arc<OnceLock<serde_json::Value>>,
    ai_models: AiModelResolvers,
}

impl FlowBuildContext {
    pub fn new(runtime_config: Arc<ResolvedRuntimeConfig>) -> Self {
        Self {
            runtime_config,
            metrics_exporter: None,
            control_policy_telemetry: None,
            app_settings: Arc::new(OnceLock::new()),
            ai_models: AiModelResolvers::default(),
        }
    }

    /// `FlowBuildContext::with_ai_models` gives the context the model resolvers that the build
    /// uses to bind AI stages.
    pub fn with_ai_models(mut self, resolvers: AiModelResolvers) -> Self {
        self.ai_models = resolvers;
        self
    }

    pub fn ai_models(&self) -> &AiModelResolvers {
        &self.ai_models
    }

    pub fn with_metrics_exporter(mut self, exporter: Arc<dyn MetricsSnapshotExporter>) -> Self {
        self.metrics_exporter = Some(exporter);
        self
    }

    pub fn metrics_exporter(&self) -> Option<&Arc<dyn MetricsSnapshotExporter>> {
        self.metrics_exporter.as_ref()
    }

    /// `FlowBuildContext::with_control_policy_telemetry` gives the context the registry that
    /// holds the breakers and limiters of the run. The metrics read model samples this registry.
    pub fn with_control_policy_telemetry(
        mut self,
        registry: Arc<ControlPolicyTelemetryRegistry>,
    ) -> Self {
        self.control_policy_telemetry = Some(registry);
        self
    }

    /// `FlowBuildContext::control_policy_telemetry` gives the registry of the run, or `None` when
    /// the host gave the build no registry.
    pub fn control_policy_telemetry(&self) -> Option<&Arc<ControlPolicyTelemetryRegistry>> {
        self.control_policy_telemetry.as_ref()
    }

    pub fn runtime_config(&self) -> &Arc<ResolvedRuntimeConfig> {
        &self.runtime_config
    }

    #[doc(hidden)]
    pub fn extract_app_settings<T: DeserializeOwned + Serialize>(
        &self,
    ) -> Result<T, ApplicationSettingsError> {
        if self.app_settings.get().is_some() {
            return Err(ApplicationSettingsError::AlreadyExtracted);
        }
        let (settings, evidence) = self.runtime_config.app().extract::<T>()?;
        self.app_settings
            .set(evidence)
            .map_err(|_| ApplicationSettingsError::AlreadyExtracted)?;
        Ok(settings)
    }

    /// `FlowBuildContext::app_settings_evidence` gives the serialized settings that the build
    /// extracted, or `None` when the build extracted no settings.
    pub fn app_settings_evidence(&self) -> Option<&serde_json::Value> {
        self.app_settings.get()
    }

    /// `FlowBuildContext::ensure_app_settings_extracted` refuses an `[app]` table that has keys
    /// when the build extracted no settings from it.
    pub fn ensure_app_settings_extracted(&self) -> Result<(), ApplicationSettingsError> {
        let app = self.runtime_config.app();
        if app.is_empty() || self.app_settings.get().is_some() {
            Ok(())
        } else {
            Err(app.unextracted())
        }
    }

    /// `FlowBuildContext::for_tests` gives a context with only the built-in defaults, for tests
    /// and harnesses that build a flow without a host.
    pub fn for_tests() -> Self {
        Self::new(Arc::new(ResolvedRuntimeConfig::builtin_defaults()))
    }
}

impl std::fmt::Debug for FlowBuildContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlowBuildContext")
            .field("runtime_config", &self.runtime_config)
            .field("metrics_enabled", &self.metrics_exporter.is_some())
            .field(
                "control_policy_telemetry",
                &self.control_policy_telemetry.is_some(),
            )
            .field("app_settings_extracted", &self.app_settings.get().is_some())
            .field("ai_models", &self.ai_models)
            .finish()
    }
}
