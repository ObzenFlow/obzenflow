// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Spring Boot-style application framework for ObzenFlow
//!
//! Provides automatic lifecycle management for flows including:
//! - CLI argument parsing
//! - Runtime creation and configuration
//! - Observability setup (tracing, console-subscriber)
//! - HTTP server management
//! - Graceful shutdown handling

use super::error::replay_error_text;
use super::managed_lifecycle::{ApplicationLifecycle, ApplicationTask};
use super::observability::PreparedObservability;
use super::presentation::shell_path;
use super::web_surface::label_endpoint;
use super::{
    ApplicationError, ArchiveOffers, FlowConfig, HostedIngress, Presentation,
    RunPresentationOutcome, WebSurfaceAttachment, WebSurfaceWiringContext,
};
#[cfg(feature = "warp-server")]
use crate::application::config::CorsModeArg;
use crate::application::config::{ConsoleDefaults, ResolvedStartupConfig};
use crate::web::endpoints::event_ingestion::{Ingress, IngressHandle};
#[cfg(feature = "warp-server")]
use crate::web::host_config::{HostConfig, HostCorsConfig, HostCorsMode};
#[cfg(feature = "warp-server")]
use crate::web::surface_metrics::{HttpSurfaceMetricsCollector, HttpSurfaceMetricsEmitter};
#[cfg(feature = "warp-server")]
use crate::web::RuntimeInstanceId;
use journal_health::JournalHealthSampler;
use obzenflow_adapters::monitoring::MetricsReadModel;
use obzenflow_core::ingress::HostedIngressBindingSlot;
use obzenflow_core::journal::factory::CurrentRunLocator;
use obzenflow_core::metrics::{InfraMetricsSnapshot, MetricsSnapshotExporter};
use obzenflow_core::web::HttpEndpoint;
use obzenflow_core::TypedPayload;
use obzenflow_dsl::FlowDefinition;
use obzenflow_runtime::bootstrap::{install_bootstrap_config, try_install_bootstrap_config};
use obzenflow_runtime::events::Events;
use obzenflow_runtime::pipeline::RunClock;
use obzenflow_runtime::prelude::FlowHandle;
use obzenflow_runtime::stages::LivenessSnapshots;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
#[cfg(feature = "warp-server")]
use tokio::sync::watch;
use tokio::task::JoinHandle;

type FlowHandleHook =
    Box<dyn Fn(&Arc<FlowHandle>) -> Result<JoinHandle<()>, ApplicationError> + Send + Sync>;

#[derive(Default)]
struct LaunchParams {
    console_defaults: ConsoleDefaults,
    log_level: Option<LogLevel>,
    builder_config_file: Option<PathBuf>,
    enable_autodiscovery: bool,
    web_surfaces: Vec<WebSurfaceAttachment>,
    extra_endpoints: Vec<Box<dyn HttpEndpoint>>,
    flow_handle_hooks: Vec<FlowHandleHook>,
    presentation: Option<Presentation>,
    cli_args: Option<Vec<OsString>>,
    ingress_slots: Vec<HostedIngressBindingSlot>,
    hosted_ingress: HostedIngress,
    ai_models: Option<obzenflow_runtime::ai::AiModelResolvers>,
    #[cfg(all(test, feature = "tokio-console"))]
    test_console_bound_address: Option<tokio::sync::oneshot::Sender<std::net::SocketAddr>>,
    #[cfg(all(test, feature = "warp-server"))]
    test_shutdown_signal: Option<tokio::sync::oneshot::Receiver<ShutdownSignal>>,
    #[cfg(all(test, feature = "warp-server"))]
    test_bound_address: Option<tokio::sync::oneshot::Sender<std::net::SocketAddr>>,
    #[cfg(all(test, feature = "warp-server"))]
    test_host_task: Option<(
        futures::future::BoxFuture<
            'static,
            Result<(), crate::web::host_error::ManagedWebHostError>,
        >,
        bool,
    )>,
}

impl LaunchParams {
    fn autodiscovery_enabled() -> Self {
        Self {
            enable_autodiscovery: true,
            ..Self::default()
        }
    }

    fn prepare(&mut self) -> Result<PreparedLaunch, ApplicationError> {
        let config = resolve_startup_config(
            self.builder_config_file.take(),
            self.enable_autodiscovery,
            self.cli_args.take(),
            std::mem::take(&mut self.console_defaults),
        )?;
        let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            tracing_subscriber::EnvFilter::new(
                self.log_level
                    .as_ref()
                    .unwrap_or(&LogLevel::Info)
                    .as_filter_string(),
            )
        });
        let observability = PreparedObservability::install(&config.tokio_console, filter)?;
        Ok(PreparedLaunch {
            config,
            observability,
        })
    }
}

struct PreparedLaunch {
    config: ResolvedStartupConfig,
    observability: PreparedObservability,
}

/// Application identity and shutdown ownership passed together to the host.
#[cfg(feature = "warp-server")]
struct HostLifecycle {
    throughput: Option<Arc<dyn obzenflow_core::metrics::ThroughputSource>>,
    runtime_config: Arc<obzenflow_runtime::runtime_config::ResolvedRuntimeConfig>,
    instance_id: RuntimeInstanceId,
    shutdown: watch::Sender<bool>,
}

mod journal_health;
#[cfg(all(test, feature = "warp-server"))]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShutdownSignal {
    Sigint,
    Sigterm,
}

fn resolve_startup_config(
    builder_config_file: Option<PathBuf>,
    enable_autodiscovery: bool,
    cli_args: Option<Vec<OsString>>,
    console_defaults: ConsoleDefaults,
) -> Result<ResolvedStartupConfig, ApplicationError> {
    let env_config_file = std::env::var_os(super::config::CONFIG_FILE_ENV);
    let result = if let Some(cli_args) = cli_args {
        FlowConfig::parse_and_resolve_from(
            cli_args,
            builder_config_file,
            env_config_file,
            enable_autodiscovery,
            console_defaults,
        )
    } else {
        FlowConfig::parse_and_resolve(
            builder_config_file,
            env_config_file,
            enable_autodiscovery,
            console_defaults,
        )
    };

    result.map_err(|err| ApplicationError::InvalidConfiguration(err.to_string()))
}

fn followed_link_line(
    verb: obzenflow_runtime::bootstrap::ReplayVerb,
    opened: &std::path::Path,
    requested: &std::path::Path,
    rebuilt_by: Option<&std::path::Path>,
) -> String {
    let start = match verb {
        obzenflow_runtime::bootstrap::ReplayVerb::Rebuild => "This rebuild reads",
        obzenflow_runtime::bootstrap::ReplayVerb::Replay
        | obzenflow_runtime::bootstrap::ReplayVerb::Resume => "This resume continues",
    };
    match rebuilt_by {
        Some(rebuild) => format!(
            "{start} {}, the run that {} read.",
            opened.display(),
            rebuild.display()
        ),
        None => format!(
            "{start} {}, the run that {} replays.",
            opened.display(),
            requested.display()
        ),
    }
}

fn replay_verify_offered(run_mode: &super::run_mode::RunMode) -> bool {
    match run_mode {
        super::run_mode::RunMode::Replay(ctx) => {
            !ctx.verify && crate::verify::validate::admits_baseline(&ctx.archive_path)
        }
        _ => false,
    }
}

fn footer_outcome(
    status: Option<obzenflow_core::journal::ArchiveStatus>,
    flow_name: String,
    location: Option<CurrentRunLocator>,
    run_mode: super::run_mode::RunMode,
    offers: ArchiveOffers,
) -> RunPresentationOutcome {
    if status == Some(obzenflow_core::journal::ArchiveStatus::Completed) {
        RunPresentationOutcome::Completed {
            flow_name,
            location,
            run_mode,
            offers,
        }
    } else {
        RunPresentationOutcome::Stopped {
            flow_name,
            location,
            run_mode,
            offers,
        }
    }
}

/// Configuration for log level filtering
#[derive(Debug, Clone)]
pub enum LogLevel {
    /// Show all logs (trace, debug, info, warn, error)
    Trace,
    /// Show debug and above (debug, info, warn, error)
    Debug,
    /// Show info and above (info, warn, error) - default
    Info,
    /// Show warnings and errors only
    Warn,
    /// Show errors only
    Error,
    /// Custom filter string (e.g., "info,obzenflow=debug")
    Custom(String),
}

impl LogLevel {
    fn as_filter_string(&self) -> String {
        match self {
            LogLevel::Trace => "trace".to_string(),
            LogLevel::Debug => "debug".to_string(),
            LogLevel::Info => "info".to_string(),
            LogLevel::Warn => "warn".to_string(),
            LogLevel::Error => "error".to_string(),
            LogLevel::Custom(s) => s.clone(),
        }
    }
}

/// Builder for advanced FlowApplication configuration.
///
/// **Prefer `FlowApplication::run()` with `#[tokio::main]` for most use cases.** The builder
/// is needed for an owned runtime, web endpoints, presentation or flow handle hooks.
/// `FlowApplication::run` and the builder read the same diagnostics settings from the
/// command line and from TOML. To set only a log level, use the `RUST_LOG` environment variable.
///
/// # Example
/// ```ignore
/// fn main() -> anyhow::Result<()> {
///     let flow = build_flow(); // returns a deferred FlowDefinition
///     FlowApplication::builder()
///         .with_web_endpoint(my_endpoint)
///         .run_blocking(flow)?;
///     Ok(())
/// }
/// ```
#[derive(Default)]
pub struct FlowApplicationBuilder {
    console_subscriber: bool,
    #[cfg(feature = "tokio-console")]
    console_bind: Option<String>,
    log_level: Option<LogLevel>,
    config_file: Option<PathBuf>,
    web_surfaces: Vec<WebSurfaceAttachment>,
    web_endpoints: Vec<Box<dyn HttpEndpoint>>,
    flow_handle_hooks: Vec<FlowHandleHook>,
    presentation: Option<Presentation>,
    cli_args: Option<Vec<OsString>>,
    /// FLOWIP-084l: registered hosted ingress, given `[server.ingress]` at launch.
    ingress_slots: Vec<HostedIngressBindingSlot>,
    hosted_ingress: HostedIngress,
    ai_models: Option<obzenflow_runtime::ai::AiModelResolvers>,
    #[cfg(all(test, feature = "tokio-console"))]
    test_console_bound_address: Option<tokio::sync::oneshot::Sender<std::net::SocketAddr>>,
    #[cfg(all(test, feature = "warp-server"))]
    test_bound_address: Option<tokio::sync::oneshot::Sender<std::net::SocketAddr>>,
}

impl FlowApplicationBuilder {
    /// Enable Tokio Console by default; explicit CLI/file settings take precedence.
    ///
    /// This allows you to connect with `tokio-console` CLI tool to inspect
    /// tasks, async operations, and resource usage in real-time.
    ///
    /// This method is always available. An explicit request fails at startup if
    /// the `tokio-console` feature or `tokio_unstable` compile support is missing.
    ///
    /// # Example
    /// ```ignore
    /// // Build with --features tokio-console and --cfg tokio_unstable.
    /// FlowApplication::builder()
    ///     .with_console_subscriber()
    ///     .run_blocking(build_flow())
    /// ```
    pub fn with_console_subscriber(mut self) -> Self {
        self.console_subscriber = true;
        self
    }

    /// Set the default Console bind address, below CLI, file and TOKIO_CONSOLE_BIND.
    ///
    /// Default is "127.0.0.1:6669"
    #[cfg(feature = "tokio-console")]
    pub fn with_console_bind(mut self, bind: impl Into<String>) -> Self {
        self.console_bind = Some(bind.into());
        self
    }

    /// Set the log level for tracing output
    ///
    /// This filters which log levels are displayed. If not set, defaults to Info.
    /// Can be overridden by the `RUST_LOG` environment variable.
    pub fn with_log_level(mut self, level: LogLevel) -> Self {
        self.log_level = Some(level);
        self
    }

    /// Use an explicit startup config file for builder-driven runs.
    ///
    /// When not set, builder-driven runs also participate in `obzenflow.toml`
    /// autodiscovery from the current working directory. CLI `--config <path>`
    /// still wins when both are present.
    pub fn with_config_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.config_file = Some(path.into());
        self
    }

    /// Use explicit application argv for config parsing instead of process argv.
    ///
    /// This is useful for embedded callers and tests where process argv belongs
    /// to a host/test harness. The first item should be the binary name, matching
    /// normal CLI parsing conventions.
    pub fn with_cli_args<I, T>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString>,
    {
        self.cli_args = Some(args.into_iter().map(Into::into).collect());
        self
    }

    /// Add multiple HTTP endpoints to be hosted by FlowApplication when running with `--server`.
    ///
    /// This appends to any endpoints already registered via `with_web_endpoint(...)`.
    pub fn with_web_endpoints(mut self, mut endpoints: Vec<Box<dyn HttpEndpoint>>) -> Self {
        self.web_endpoints.append(&mut endpoints);
        self
    }

    /// Register a managed web surface to be hosted by FlowApplication when running with `--server`.
    ///
    /// Use this method for an HTTP capability that follows the lifecycle, readiness and
    /// shutdown of `FlowApplication`.
    pub fn with_web_surface(mut self, surface: WebSurfaceAttachment) -> Self {
        self.web_surfaces.push(surface);
        self
    }

    /// `hosted_ingress` returns the [`HostedIngress`] of this application. Give it to the
    /// factory of the flow, which registers each hosted HTTP endpoint with it.
    pub fn hosted_ingress(&self) -> HostedIngress {
        self.hosted_ingress.clone()
    }

    /// `ingress` registers an ingress for an application-owned protocol and returns its
    /// event system. Build its port with `Port::to`. Before you give the ingress to
    /// `ingress`, clone its submission handle with `Ingress::handle`.
    pub fn ingress<T>(&mut self, ingress: Ingress<T>) -> impl Events + 'static
    where
        T: TypedPayload + Send + Sync + 'static,
    {
        let (events, handle) = ingress.into_parts();
        self.attach_ingress_handle(handle);
        events
    }

    /// Wire a developer-owned ingress handle to the built flow.
    pub fn with_ingress_handle<T>(mut self, handle: IngressHandle<T>) -> Self
    where
        T: TypedPayload + Send + Sync + 'static,
    {
        self.attach_ingress_handle(handle);
        self
    }

    fn attach_ingress_handle<T>(&mut self, handle: IngressHandle<T>)
    where
        T: TypedPayload + Send + Sync + 'static,
    {
        let state = handle.state();
        let slot = state.ingress_slot();
        if !self
            .ingress_slots
            .iter()
            .any(|registered| registered.same_binding(&slot))
        {
            self.ingress_slots.push(slot);
        }
        self.flow_handle_hooks.push(Box::new(move |flow_handle| {
            state.bind_flow_handle(flow_handle)
        }));
    }

    /// Add a single HTTP endpoint to be hosted by FlowApplication when running with `--server`.
    pub fn with_web_endpoint(mut self, endpoint: Box<dyn HttpEndpoint>) -> Self {
        self.web_endpoints.push(endpoint);
        self
    }

    /// Register a hook that runs after the flow is built (but before the server starts).
    ///
    /// This is useful for wiring FlowHandle state into other subsystems (e.g. ingestion readiness).
    pub fn with_flow_handle_hook<F>(mut self, hook: F) -> Self
    where
        F: Fn(&Arc<FlowHandle>) -> JoinHandle<()> + Send + Sync + 'static,
    {
        self.flow_handle_hooks
            .push(Box::new(move |flow_handle| Ok(hook(flow_handle))));
        self
    }

    pub fn with_presentation(mut self, presentation: Presentation) -> Self {
        self.presentation = Some(presentation);
        self
    }

    /// Serve `ai!` stages with these model resolvers instead of the built-in ones.
    pub fn with_ai_models(mut self, resolvers: obzenflow_runtime::ai::AiModelResolvers) -> Self {
        self.ai_models = Some(resolvers);
        self
    }

    /// Run the flow in a blocking context (without #[tokio::main])
    ///
    /// This builds the tokio runtime, initializes observability, and runs the flow.
    /// Use this when you have a plain `fn main()` and want FlowApplication to
    /// manage the entire runtime lifecycle, including a bounded exit: blocking
    /// work still running after the flow ends, such as a synchronous source
    /// call held on a FIFO, is abandoned once `runtime.shutdown_timeout` passes.
    pub fn run_blocking(self, flow: FlowDefinition) -> Result<(), ApplicationError> {
        let mut params = self.into_launch_params();
        let prepared = params.prepare()?;
        let shutdown_timeout = prepared.config.runtime.shutdown_timeout;
        // Tracing is installed before runtime construction and task creation.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| ApplicationError::RuntimeCreationFailed(e.to_string()))?;

        let result = runtime.block_on(FlowApplication::launch_prepared(flow, params, prepared));
        // Blocking work cannot be cancelled, so the runtime owner bounds the
        // wait; healthy work finishes long before it (FLOWIP-134i B20).
        runtime.shutdown_timeout(shutdown_timeout);
        result
    }

    /// Run the flow in an existing async context (with #[tokio::main])
    ///
    /// Use this when you already have a tokio runtime (e.g., from #[tokio::main])
    /// and want FlowApplication to handle startup and observability. Console
    /// observes framework tasks created after setup; it cannot reconstruct the
    /// creation of tasks already running in the caller's runtime.
    ///
    /// Your runtime owns process exit. Dropping it waits for blocking work that
    /// never returns, such as a synchronous source call held on a FIFO; shut it
    /// down with [`tokio::runtime::Runtime::shutdown_timeout`], or use
    /// [`FlowApplicationBuilder::run_blocking`], which does.
    pub async fn run_async(self, flow: FlowDefinition) -> Result<(), ApplicationError> {
        FlowApplication::launch(flow, self.into_launch_params()).await
    }

    fn into_launch_params(self) -> LaunchParams {
        LaunchParams {
            console_defaults: ConsoleDefaults {
                enabled: self.console_subscriber,
                #[cfg(feature = "tokio-console")]
                bind: self.console_bind,
            },
            log_level: self.log_level,
            builder_config_file: self.config_file,
            enable_autodiscovery: true,
            web_surfaces: self.web_surfaces,
            extra_endpoints: self.web_endpoints,
            flow_handle_hooks: self.flow_handle_hooks,
            presentation: self.presentation,
            cli_args: self.cli_args,
            ingress_slots: self.ingress_slots,
            hosted_ingress: self.hosted_ingress,
            ai_models: self.ai_models,
            #[cfg(all(test, feature = "tokio-console"))]
            test_console_bound_address: self.test_console_bound_address,
            #[cfg(all(test, feature = "warp-server"))]
            test_bound_address: self.test_bound_address,
            #[cfg(all(test, feature = "warp-server"))]
            test_shutdown_signal: None,
            #[cfg(all(test, feature = "warp-server"))]
            test_host_task: None,
        }
    }
}

/// The main application framework for running ObzenFlow flows
///
/// This provides a Spring Boot-style experience where users just call
/// `FlowApplication::run()` with their flow and the framework handles everything:
/// - CLI parsing (--server, --server-port)
/// - Server startup if requested
/// - Flow execution
/// - Graceful shutdown
///
/// # Example with #[tokio::main]
/// ```ignore
/// use obzenflow_infra::application::FlowApplication;
///
/// #[tokio::main]
/// async fn main() -> anyhow::Result<()> {
///     FlowApplication::run(build_flow()).await?;
///     Ok(())
/// }
/// ```
///
/// # Example with builder (owned runtime, no #[tokio::main])
/// ```ignore
/// use obzenflow_infra::application::{FlowApplication, LogLevel};
///
/// fn main() -> anyhow::Result<()> {
///     FlowApplication::builder()
///         .with_log_level(LogLevel::Info)
///         .run_blocking(build_flow())?;
///     Ok(())
/// }
/// ```
pub struct FlowApplication;

impl FlowApplication {
    /// Create a builder for advanced configuration
    ///
    /// Use this when you need:
    /// - Custom log levels
    /// - Runtime creation without #[tokio::main]
    ///
    /// # Example
    /// ```ignore
    /// FlowApplication::builder()
    ///     .with_log_level(LogLevel::Info)
    ///     .run_blocking(build_flow())
    /// ```
    pub fn builder() -> FlowApplicationBuilder {
        FlowApplicationBuilder::default()
    }

    /// Run a flow with automatic lifecycle management
    ///
    /// This is the only public method users need to call. It:
    /// 1. Parses CLI arguments automatically
    /// 2. Builds the flow from the provided future
    /// 3. Starts HTTP server if --server flag is present
    /// 4. Runs the flow to completion
    /// 5. Manages server lifecycle after flow completes
    ///
    /// # Arguments
    /// * `flow` - A flow definition produced by `flow!`
    ///
    /// # Returns
    /// * `Ok(())` if flow completes successfully
    /// * `Err(ApplicationError)` if flow fails or cannot start
    ///
    /// The flow runs in your runtime, which owns process exit. Dropping it waits
    /// for blocking work that never returns, such as a synchronous source call
    /// held on a FIFO. [`FlowApplicationBuilder::run_blocking`] owns the runtime
    /// and bounds that wait by `runtime.shutdown_timeout`.
    pub async fn run(flow: FlowDefinition) -> Result<(), ApplicationError> {
        Self::run_with_web_endpoints(flow, Vec::new()).await
    }

    pub async fn run_with_presentation(
        flow: FlowDefinition,
        presentation: Presentation,
    ) -> Result<(), ApplicationError> {
        Self::launch(
            flow,
            LaunchParams {
                presentation: Some(presentation),
                ..LaunchParams::autodiscovery_enabled()
            },
        )
        .await
    }

    /// Run a flow and host additional web endpoints when `--server` is enabled.
    pub async fn run_with_web_endpoints(
        flow: FlowDefinition,
        extra_endpoints: Vec<Box<dyn HttpEndpoint>>,
    ) -> Result<(), ApplicationError> {
        Self::run_with_web_endpoints_and_hooks(flow, extra_endpoints, Vec::new()).await
    }

    pub async fn run_with_web_endpoints_and_hooks(
        flow: FlowDefinition,
        extra_endpoints: Vec<Box<dyn HttpEndpoint>>,
        flow_handle_hooks: Vec<FlowHandleHook>,
    ) -> Result<(), ApplicationError> {
        Self::launch(
            flow,
            LaunchParams {
                extra_endpoints,
                flow_handle_hooks,
                ..LaunchParams::autodiscovery_enabled()
            },
        )
        .await
    }

    async fn launch(
        flow: FlowDefinition,
        mut params: LaunchParams,
    ) -> Result<(), ApplicationError> {
        let prepared = params.prepare()?;
        Self::launch_prepared(flow, params, prepared).await
    }

    async fn launch_prepared(
        flow: FlowDefinition,
        mut params: LaunchParams,
        prepared: PreparedLaunch,
    ) -> Result<(), ApplicationError> {
        let diagnostics = prepared.observability.start()?;
        #[cfg(all(test, feature = "tokio-console"))]
        if let (Some(sender), Some(address)) = (
            params.test_console_bound_address.take(),
            diagnostics.address(),
        ) {
            sender
                .send(address)
                .expect("the test awaits the Console address");
        }
        let result = Self::launch_inner(flow, &mut params, prepared.config).await;
        diagnostics.finish(result).await
    }

    async fn launch_inner(
        flow: FlowDefinition,
        params: &mut LaunchParams,
        config: ResolvedStartupConfig,
    ) -> Result<(), ApplicationError> {
        let LaunchParams {
            mut web_surfaces,
            extra_endpoints,
            mut flow_handle_hooks,
            presentation,
            ingress_slots,
            hosted_ingress,
            ai_models,
            #[cfg(all(test, feature = "warp-server"))]
            test_shutdown_signal,
            #[cfg(all(test, feature = "warp-server"))]
            test_bound_address,
            #[cfg(all(test, feature = "warp-server"))]
            test_host_task,
            ..
        } = std::mem::take(params);

        // FLOWIP-084l: one timing for every hosted ingress, before any source runs.
        for slot in &ingress_slots {
            if let Err(installed) = slot.install_timing(config.server.ingress) {
                if slot.timing() != installed {
                    return Err(ApplicationError::InvalidConfiguration(format!(
                        "hosted ingress '{}' is already hosted with different [server.ingress] \
                         timing",
                        slot.ingress_key()
                    )));
                }
            }
        }

        // FLOWIP-120i: resolve the run mode once, for banner and footer copy.
        let run_mode = match &config.replay {
            Some(replay) => match replay.verb {
                obzenflow_runtime::bootstrap::ReplayVerb::Replay => {
                    super::run_mode::RunMode::replay_from_archive(
                        replay.from.clone(),
                        replay.verify,
                    )
                }
                obzenflow_runtime::bootstrap::ReplayVerb::Resume => {
                    super::run_mode::RunMode::resume_from_archive(replay.from.clone())
                }
                obzenflow_runtime::bootstrap::ReplayVerb::Rebuild => {
                    super::run_mode::RunMode::rebuild_from_archive(
                        replay.from.clone(),
                        &replay.stages,
                    )
                }
            },
            None => super::run_mode::RunMode::Live,
        };

        // FLOWIP-095j pre-flight: verification re-reads the source archive
        // after completion, so it must remain present through the run.
        if config.replay.as_ref().is_some_and(|replay| replay.verify) {
            if let Some(replay) = &config.replay {
                tracing::info!(
                    archive = %replay.from.display(),
                    "--verify: the source archive must remain present through completion"
                );
            }
        }

        let presentation_enabled = presentation.is_some();

        let grace_timeout = config.runtime.shutdown_timeout;
        #[cfg(feature = "warp-server")]
        let surface_metrics_interval = config.runtime.surface_metrics_interval;

        // One private owner retains every resource from preparation through joined cleanup.
        let mut application = ApplicationLifecycle::new(grace_timeout, config.server.on_terminal);
        let metrics_model = ((cfg!(feature = "prometheus") && config.metrics.enabled)
            || (cfg!(feature = "warp-server") && config.server.enabled))
            .then(|| Arc::new(MetricsReadModel::default()));
        let metrics_exporter = metrics_model
            .as_ref()
            .map(|model| model.clone() as Arc<dyn MetricsSnapshotExporter>);

        let mut resumed_replayed_run = None;
        let print_banner = |resumed_replayed_run: &Option<String>| {
            if let Some(presentation) = &presentation {
                let rendered = presentation.render_banner(&run_mode);
                for warning in rendered.warnings {
                    tracing::warn!("{warning}");
                }
                print!("{}", rendered.text);
            }
            if let Some(line) = resumed_replayed_run {
                println!("{line}");
            }
        };

        let mut config_changes = Vec::new();
        let (result, flow_name, run_state, built_flow) = 'run: {
            if (!extra_endpoints.is_empty() || !web_surfaces.is_empty()) && !config.server.enabled {
                break 'run (
                    Err(ApplicationError::InvalidConfiguration(
                        "Web endpoints or surfaces were configured, but FlowApplication is not running with --server"
                            .to_string(),
                    )),
                    None,
                    None,
                    None,
                );
            }

            // FLOWIP-120u: the host opens the replay/resume input archive and the
            // bootstrap snapshot carries it; the build consumes it without the
            // factory opening anything. A bad archive fails here, before any
            // journal is created.
            let mut opened_archive = None;
            let mut archive_admission = None;
            let bootstrap_config = {
                let mut bootstrap_config = config.bootstrap_config();
                if config.server.enabled || config.replay.is_some() {
                    bootstrap_config.startup_mode =
                        obzenflow_runtime::bootstrap::StartupMode::Manual;
                }
                if let Some(replay) = bootstrap_config.replay.clone() {
                    use crate::journal::disk::replay_archive::{admission_run, DiskReplayArchive};
                    use obzenflow_core::journal::archive::ReplayArchive;
                    // A resume continues the head of a history, merging a torn
                    // run with its ancestors (FLOWIP-134i B6, B7, B13); a
                    // replay reproduces exactly one run.
                    let archive = match replay.verb {
                        obzenflow_runtime::bootstrap::ReplayVerb::Resume => {
                            DiskReplayArchive::open_for_resume(
                                replay.archive_path.clone(),
                                replay.allow_incomplete_archive,
                            )
                            .await
                        }
                        obzenflow_runtime::bootstrap::ReplayVerb::Rebuild => {
                            DiskReplayArchive::open_for_rebuild(
                                replay.archive_path.clone(),
                                replay.allow_incomplete_archive,
                            )
                            .await
                        }
                        obzenflow_runtime::bootstrap::ReplayVerb::Replay => {
                            DiskReplayArchive::open(
                                replay.archive_path.clone(),
                                replay.allow_incomplete_archive,
                            )
                            .await
                        }
                    }
                    .map_err(super::archive_open_error)?;
                    if std::fs::canonicalize(&replay.archive_path)
                        .is_ok_and(|requested| requested != archive.archive_path())
                    {
                        resumed_replayed_run = Some(followed_link_line(
                            replay.verb,
                            archive.archive_path(),
                            &replay.archive_path,
                            archive.rebuilt_by(),
                        ));
                    }
                    if let Some(admitted) = bootstrap_config.replay.as_mut() {
                        admitted.archive_path =
                            admission_run(&replay.archive_path, archive.archive_path());
                    }
                    opened_archive = Some((
                        replay.archive_path.clone(),
                        archive.archive_path().to_path_buf(),
                    ));
                    bootstrap_config.archive_evidence = Some(archive.evidence());
                    archive_admission = bootstrap_config
                        .replay
                        .clone()
                        .zip(bootstrap_config.archive_evidence.clone());
                    bootstrap_config.replay_archive = Some(Arc::new(archive));
                }
                bootstrap_config
            };

            let _bootstrap_guard = if cfg!(debug_assertions) {
                // In debug/test builds, allow Rust's parallel test runner to serialize installs
                // rather than failing unrelated tests with an overlapping-run error.
                install_bootstrap_config(bootstrap_config)
            } else {
                try_install_bootstrap_config(bootstrap_config).map_err(|_| {
                    ApplicationError::InvalidConfiguration(
                        "Overlapping FlowApplication runs in the same process are not supported"
                            .to_string(),
                    )
                })?
            };

            tracing::info!("🚀 Starting FlowApplication");

            #[cfg(not(feature = "warp-server"))]
            if config.server.enabled {
                break 'run (
                    Err(ApplicationError::FeatureNotEnabled("web-host".into())),
                    None,
                    None,
                    None,
                );
            }

            // Build the flow (this executes the flow! macro) against the
            // explicit per-run context (FLOWIP-010 §7): the host owns the
            // resolved snapshot; the build consumes it as an input.
            let build_context = obzenflow_runtime::run_context::FlowBuildContext::new(
                config.runtime_config.clone(),
            )
            .with_ai_models(ai_models.unwrap_or_else(crate::ai::builtin_ai_models));
            let build_context = match metrics_exporter.clone() {
                Some(exporter) => build_context.with_metrics_exporter(exporter),
                None => build_context,
            };
            hosted_ingress.serve(config.server.enabled);
            let flow_handle = match flow.build(build_context).await {
                Ok(handle) => handle,
                Err(failure) => {
                    // FLOWIP-120u F2: the failure carrier holds substrate state; None
                    // means the build failed before substrate selection, so no run
                    // directory exists to point at.
                    let error = match &failure.error {
                        obzenflow_dsl::FlowBuildError::ArchiveVerbRefused { refusal, flow } => {
                            use obzenflow_core::journal::archive_actions::ArchiveRefusal;
                            let resume = match (refusal, &opened_archive) {
                                (
                                    ArchiveRefusal::Failed { .. }
                                    | ArchiveRefusal::Interrupted { .. }
                                    | ArchiveRefusal::NotStarted { .. },
                                    Some((requested, opened)),
                                ) => Some(
                                    super::ResumeAdvice::for_replay_refusal(
                                        requested, opened, flow,
                                    )
                                    .await,
                                ),
                                _ => None,
                            };
                            ApplicationError::archive_refusal(refusal, resume.as_ref())
                        }
                        obzenflow_dsl::FlowBuildError::ResumeRefusedClaim(error) => {
                            ApplicationError::ResumeRefused(replay_error_text(error))
                        }
                        obzenflow_dsl::FlowBuildError::ApplicationSettings(error) => {
                            ApplicationError::InvalidConfiguration(error.to_string())
                        }
                        obzenflow_dsl::FlowBuildError::JournalRootUnused { .. }
                        | obzenflow_dsl::FlowBuildError::JournalSyncUnused { .. } => {
                            ApplicationError::InvalidConfiguration(failure.error.to_string())
                        }
                        other => ApplicationError::FlowBuildFailed(other.to_string()),
                    };
                    break 'run (Err(error), None, failure.run, None);
                }
            };

            for registration in hosted_ingress.take_registrations() {
                let slot = registration.slot();
                if let Err(installed) = slot.install_timing(config.server.ingress) {
                    if slot.timing() != installed {
                        let error = ApplicationError::InvalidConfiguration(format!(
                            "hosted ingress '{}' is already hosted with different \
                             [server.ingress] timing",
                            slot.ingress_key()
                        ));
                        break 'run (Err(error), None, None, None);
                    }
                }
                let state = registration.state;
                flow_handle_hooks.push(Box::new(move |flow_handle| {
                    state.bind_flow_handle(flow_handle)
                }));
                web_surfaces.push(registration.surface);
            }

            print_banner(&resumed_replayed_run);
            if let Some((replay, evidence)) = &archive_admission {
                if let Ok(Some(warning)) = obzenflow_core::journal::archive_actions::decide(
                    replay.verb,
                    &replay.archive_path,
                    evidence,
                    flow_handle.archive_flow_evidence(),
                    obzenflow_core::journal::archive_actions::ArchiveOverrides {
                        allow_incomplete_archive: replay.allow_incomplete_archive,
                    },
                    &replay.stages,
                ) {
                    println!("{warning}");
                }
            }
            application.protect_flow(&flow_handle);

            for line in super::config_report::settings_lines(
                &flow_handle,
                config.runtime_config.app().origin(),
            ) {
                println!("{line}");
            }

            config_changes = super::config_report::rebuilt_config_changes(&flow_handle);
            for line in super::config_report::startup_lines(&config_changes) {
                println!("{line}");
            }

            // The selected run substrate (FLOWIP-120u): durable with its locator,
            // or ephemeral with none. An ephemeral resume never reaches here;
            // the build refuses it (F13).
            let run_state = Some(flow_handle.run_substrate().clone());

            let print_replay_hint = |locator: &CurrentRunLocator| {
                println!("FlowApplication complete!");
                println!(
                    "To replay, add: --replay-from {}",
                    shell_path(locator.path())
                );
                println!("(Source settings are ignored during replay)");
            };

            let flow_handle = Arc::new(flow_handle);
            let flow_name = flow_handle.flow_name().to_string();

            for hook in &flow_handle_hooks {
                match hook(&flow_handle) {
                    Ok(task) => application.tasks.push(ApplicationTask(task)),
                    Err(err) => {
                        let result = application.fail_before_run(flow_handle.clone(), err).await;
                        break 'run (result, Some(flow_name.clone()), run_state, None);
                    }
                }
            }

            if let Some(exporter) = metrics_exporter.clone() {
                let liveness = flow_handle.liveness_snapshots();
                let effective = flow_handle
                    .flow_effective_config()
                    .map(|effective| effective.as_ref());
                let journals = JournalHealthSampler::new(
                    flow_handle.run_journals(),
                    journal_health::journal_sync(flow_handle.run_substrate(), effective),
                )
                .with_readers(flow_handle.reader_positions());
                let run_clock = flow_handle.run_clock();
                Self::publish_infra_snapshot(&exporter, liveness.as_ref(), &journals, &run_clock);
                let collector = Self::spawn_infra_metrics_collector(
                    exporter,
                    liveness,
                    journals,
                    run_clock,
                    journal_health::export_interval(effective),
                );
                application.metrics_collector = Some(ApplicationTask(collector));
            }

            #[cfg(feature = "warp-server")]
            let surface_metrics_collector = {
                let system_journal = flow_handle.system_journal();
                let surface_metrics_collector = if config.server.enabled
                    && !web_surfaces.is_empty()
                    && system_journal.is_some()
                {
                    Some(Arc::new(HttpSurfaceMetricsCollector::new()))
                } else {
                    None
                };

                if let (Some(collector), Some(_system_journal)) =
                    (surface_metrics_collector.clone(), system_journal)
                {
                    let emitter =
                        HttpSurfaceMetricsEmitter::new(collector, flow_handle.host_observations());
                    application.tasks.push(ApplicationTask(
                        emitter.spawn_periodic(surface_metrics_interval),
                    ));
                    application.metrics_emitter = Some(emitter);
                }

                surface_metrics_collector
            };

            let mut all_extra_endpoints = extra_endpoints;
            for surface in web_surfaces {
                let (surface_name, endpoints, wiring, ingress_slot) = surface.into_parts();
                if let Some(slot) = ingress_slot {
                    if !slot.is_filled() {
                        let error = crate::web::endpoints::event_ingestion::unbound_ingress(&slot);
                        let result = application
                            .fail_before_run(flow_handle.clone(), error)
                            .await;
                        break 'run (result, Some(flow_name.clone()), run_state, None);
                    }
                }
                for endpoint in endpoints {
                    all_extra_endpoints.push(label_endpoint(&surface_name, endpoint));
                }
                if let Some(wiring) = wiring {
                    match wiring(WebSurfaceWiringContext {
                        pipeline_state: flow_handle.state_receiver(),
                        // FLOWIP-115d: hand hosted ingress surfaces the host system
                        // journal so they can append attempt evidence. A surface with
                        // evidence recording enabled fails startup here if it is None.
                        ingress_evidence: flow_handle.ingress_evidence(),
                        source_phases: flow_handle.source_phases(),
                    }) {
                        Ok(wired) => application
                            .tasks
                            .extend(wired.tasks.into_iter().map(ApplicationTask)),
                        Err(err) => {
                            let result =
                                application.fail_before_run(flow_handle.clone(), err).await;
                            break 'run (result, Some(flow_name.clone()), run_state, None);
                        }
                    }
                }
                tracing::debug!(surface = %surface_name, "Web surface attached");
            }

            #[cfg(feature = "warp-server")]
            if config.server.enabled {
                let runtime_instance_id = RuntimeInstanceId::new();
                let server_shutdown_tx = watch::Sender::new(false);
                #[cfg(feature = "studio-registration")]
                let server_shutdown_rx = server_shutdown_tx.subscribe();
                let cors_mode = match config.server.cors_mode {
                    CorsModeArg::AllowAnyOrigin => HostCorsMode::AllowAnyOrigin,
                    CorsModeArg::AllowList => {
                        HostCorsMode::AllowList(config.server.cors_allow_origin.clone())
                    }
                    CorsModeArg::SameOrigin => HostCorsMode::SameOrigin,
                };
                let mut server_config =
                    HostConfig::new(config.server.host.clone(), config.server.port);
                server_config.cors = Some(HostCorsConfig { mode: cors_mode });
                server_config.max_body_size = Some(config.server.max_body_size_bytes);
                server_config.request_timeout_secs = Some(config.server.request_timeout_secs);
                server_config.control_plane_auth = config.server.control_plane_auth.clone();
                let host = match Self::start_server(
                    &flow_handle,
                    server_config,
                    all_extra_endpoints,
                    surface_metrics_collector,
                    #[cfg(feature = "prometheus")]
                    metrics_model
                        .as_ref()
                        .filter(|_| config.metrics.enabled)
                        .map(|model| {
                            crate::web::endpoints::PrometheusMetricsEndpoint::new(model.clone())
                        }),
                    #[cfg(feature = "studio-registration")]
                    config.studio.as_ref().map(|_| {
                        crate::web::endpoints::journal_records::ServedJournals::new(
                            flow_handle.run_journals(),
                            flow_handle.pipeline_writer_id(),
                        )
                    }),
                    HostLifecycle {
                        throughput: metrics_model.as_ref().map(|model| {
                            model.clone() as Arc<dyn obzenflow_core::metrics::ThroughputSource>
                        }),
                        runtime_config: config.runtime_config.clone(),
                        instance_id: runtime_instance_id.clone(),
                        shutdown: server_shutdown_tx,
                    },
                )
                .await
                {
                    Ok(host) => host,
                    Err(error) => {
                        let result = application
                            .fail_before_run(flow_handle.clone(), error)
                            .await;
                        break 'run (result, Some(flow_name), run_state, None);
                    }
                };

                // Tests connect to the listener we actually own instead of
                // reserving and dropping an unrelated ephemeral port first.
                #[cfg(test)]
                if let Some(address) = test_bound_address {
                    address
                        .send(host.address())
                        .expect("the test awaits the bound address");
                }
                #[cfg(any(test, feature = "studio-registration"))]
                let mut host = host;
                #[cfg(test)]
                if let Some((future, complete_before_run)) = test_host_task {
                    host.replace_serving_for_test(future, complete_before_run)
                        .await;
                }

                #[cfg(not(feature = "studio-registration"))]
                let initial_failure = None;
                #[cfg(feature = "studio-registration")]
                let mut initial_failure = None;
                #[cfg(feature = "studio-registration")]
                if let Some(studio) = config.studio.clone() {
                    if let Some(system_journal) = flow_handle.system_journal() {
                        let presence = tokio::select! {
                            biased;
                            error = host.failure() => { initial_failure = Some(error); None },
                            presence = crate::web::studio_presence::RuntimePresenceProjection::open(
                                system_journal, flow_handle.pipeline_writer_id(),
                            ) => Some(presence),
                        };
                        if let Some(presence) = presence {
                            application.heartbeat = Some(ApplicationTask(
                                crate::web::studio_registration::spawn_heartbeat(
                                    crate::web::studio_registration::HeartbeatContext {
                                        studio,
                                        runtime_instance_id,
                                        flow_name: flow_name.clone(),
                                        startup_mode: config.server.startup_mode,
                                        probe_base_url: format!("http://{}", host.address()),
                                    },
                                    presence,
                                    server_shutdown_rx,
                                ),
                            ));
                        }
                    }
                }

                let footer_flow = flow_handle.clone();
                let result = application
                    .run_hosted(
                        host,
                        flow_handle,
                        config.server.startup_mode,
                        initial_failure,
                        #[cfg(test)]
                        test_shutdown_signal,
                    )
                    .await;
                break 'run (result, Some(flow_name), run_state, Some(footer_flow));
            }

            // Non-server mode: preserve existing behaviour (run to completion, no HTTP server)
            tracing::info!("▶️  Starting flow execution (no server)");
            let footer_flow = flow_handle.clone();
            let result = application.run_standalone(flow_handle).await;
            if result.is_ok() && !presentation_enabled {
                if let Some(locator) = run_state.as_ref().and_then(|s| s.locator()) {
                    if matches!(run_mode, super::run_mode::RunMode::Rebuild(_)) {
                        let mut footer_mode = run_mode.clone();
                        Self::read_rebuild_report(&mut footer_mode, locator, &footer_flow).await;
                        let footer = footer_outcome(
                            footer_flow.terminal_status(),
                            flow_name.clone(),
                            Some(locator.clone()),
                            footer_mode,
                            ArchiveOffers::default(),
                        )
                        .footer();
                        println!("{footer}");
                    } else if Self::written_run_footer(&footer_flow, locator)
                        .await
                        .1
                        .replay
                    {
                        print_replay_hint(locator);
                    }
                }
            }
            break 'run (result, Some(flow_name), run_state, Some(footer_flow));
        };

        let result = application.finish(result).await;

        match (result, flow_name, run_state, built_flow) {
            (Ok(()), flow_name, run_state, built_flow) => {
                let location = run_state.as_ref().and_then(|s| s.locator()).cloned();
                // FLOWIP-095j: keep the candidate run directory before the
                // outcome takes ownership of the location below.
                let verify_candidate_dir = location
                    .as_ref()
                    .map(|locator| locator.path().to_path_buf());
                if presentation.is_some() {
                    let flow_name = flow_name.unwrap_or_else(|| "Flow".to_string());
                    let (status, mut offers) = match (&built_flow, &location) {
                        (Some(flow), Some(locator)) => {
                            Self::written_run_footer(flow, locator).await
                        }
                        (Some(flow), None) => (flow.terminal_status(), ArchiveOffers::default()),
                        (None, _) => (None, ArchiveOffers::default()),
                    };
                    offers.verify = replay_verify_offered(&run_mode);
                    let mut footer_mode = run_mode.clone();
                    if let (Some(locator), Some(flow)) = (&location, &built_flow) {
                        Self::read_rebuild_report(&mut footer_mode, locator, flow).await;
                    }
                    let footer =
                        footer_outcome(status, flow_name, location, footer_mode, offers).footer();
                    println!();
                    println!("{footer}");
                }

                // FLOWIP-095j: verify the replay output against the source
                // archive after the run reaches its terminal outcome.
                if config.replay.as_ref().is_some_and(|replay| replay.verify) {
                    if let super::run_mode::RunMode::Replay(ctx) = &run_mode {
                        return Self::run_post_replay_verification(
                            ctx.archive_path.clone(),
                            verify_candidate_dir,
                        )
                        .await;
                    }
                }
                Ok(())
            }
            (Err(err), flow_name, run_state, built_flow) => {
                let err = match (&run_mode, run_state.as_ref().and_then(|s| s.locator())) {
                    (super::run_mode::RunMode::Replay(ctx), Some(locator)) => {
                        super::replay_stop::refine_replay_failure(
                            err,
                            &ctx.archive_path,
                            locator.path(),
                            built_flow.as_ref().map(|flow| flow.archive_flow_evidence()),
                        )
                        .await
                    }
                    _ => err,
                };
                let refusal_footer = match run_state.as_ref().and_then(|s| s.locator()) {
                    Some(locator) if !config_changes.is_empty() => {
                        super::config_report::refusal_footer(locator.path(), &config_changes).await
                    }
                    _ => Vec::new(),
                };
                let refused = matches!(
                    err,
                    ApplicationError::ResumeRefused(_)
                        | ApplicationError::ReplayRefused(_)
                        | ApplicationError::RebuildRefused(_)
                );
                if presentation.is_some() && !refused {
                    let footer = RunPresentationOutcome::Failed {
                        flow_name,
                        error: err.to_string(),
                        location: run_state.as_ref().and_then(|s| s.locator()).cloned(),
                        run_mode: run_mode.clone(),
                    }
                    .footer();
                    println!();
                    println!("{footer}");
                }
                if let (super::run_mode::RunMode::Rebuild(rebuild), Some(locator)) =
                    (&run_mode, run_state.as_ref().and_then(|s| s.locator()))
                {
                    let stops = crate::journal::read::read_stage_stops(locator.path())
                        .await
                        .unwrap_or_default();
                    let tally = crate::journal::read::read_rebuild_tally(
                        locator.path(),
                        &rebuild.stages,
                        &|stage| {
                            built_flow
                                .as_ref()
                                .map(|flow| flow.selected_event_types(stage))
                                .unwrap_or_default()
                        },
                    )
                    .await
                    .ok();
                    for line in super::config_report::rebuild_stop_lines(
                        &stops,
                        &rebuild.stages,
                        tally.as_ref(),
                    ) {
                        println!("{line}");
                    }
                }
                for line in refusal_footer {
                    println!("{line}");
                }
                if let (Some(flow), Some(locator)) =
                    (&built_flow, run_state.as_ref().and_then(|s| s.locator()))
                {
                    if let Some(remedy) = super::config_report::resume_remedy(flow, locator).await {
                        println!("{remedy}");
                    }
                }
                Err(err)
            }
        }
    }

    async fn read_rebuild_report(
        run_mode: &mut super::run_mode::RunMode,
        locator: &CurrentRunLocator,
        flow: &FlowHandle,
    ) {
        let super::run_mode::RunMode::Rebuild(rebuild) = run_mode else {
            return;
        };
        rebuild.tally =
            crate::journal::read::read_rebuild_tally(locator.path(), &rebuild.stages, &|stage| {
                flow.selected_event_types(stage)
            })
            .await
            .ok();
        let requested = rebuild.source.archive_path.clone();
        let advice = super::ResumeAdvice::for_replay_refusal(
            &requested,
            &requested,
            flow.archive_flow_evidence(),
        )
        .await;
        rebuild.advice = Some(super::error::resume_advice_text(&requested, &advice));
    }

    async fn written_run_footer(
        flow: &FlowHandle,
        locator: &CurrentRunLocator,
    ) -> (
        Option<obzenflow_core::journal::ArchiveStatus>,
        ArchiveOffers,
    ) {
        use crate::journal::disk::replay_archive::DiskReplayArchive;
        use obzenflow_core::journal::archive_actions::{decide, ArchiveOverrides, ReplayVerb};
        let run = locator.path().to_path_buf();
        let mut status = flow.terminal_status();
        let mut offers = ArchiveOffers::default();
        let evidence = DiskReplayArchive::footer_evidence(&run).await;
        for (verb, evidence) in [ReplayVerb::Replay, ReplayVerb::Resume]
            .into_iter()
            .zip(evidence)
        {
            let Some(evidence) = evidence else {
                continue;
            };
            if verb == ReplayVerb::Replay {
                status = Some(evidence.status);
            }
            let admitted = decide(
                verb,
                &run,
                &evidence,
                flow.archive_flow_evidence(),
                ArchiveOverrides::default(),
                &[],
            )
            .is_ok();
            match verb {
                ReplayVerb::Replay => offers.replay = admitted,
                ReplayVerb::Resume => offers.resume = admitted,
                ReplayVerb::Rebuild => {}
            }
        }
        (status, offers)
    }

    /// FLOWIP-095j: the `--verify` convenience form. Compares the just-written
    /// replay run against the source archive it replayed and maps the verdict
    /// onto the exit-code contract (`Ok(())` is exit 0, the fully certified
    /// match; codes 1/2/3 travel as `ApplicationError::Verification`).
    async fn run_post_replay_verification(
        baseline: PathBuf,
        candidate: Option<PathBuf>,
    ) -> Result<(), ApplicationError> {
        let skip = |summary: String| {
            println!("\n{summary}");
            Err(ApplicationError::Verification {
                exit_code: 3,
                summary,
            })
        };

        let Some(candidate) = candidate else {
            return skip(
                "verification skipped: this run wrote no durable run directory (verification needs disk journals)"
                    .to_string(),
            );
        };
        if std::fs::metadata(&baseline).is_err() {
            return skip(format!(
                "verification skipped: source archive unavailable ({})\nrestore the source archive, then run obzenflow verify --baseline {} --candidate {}",
                baseline.display(),
                shell_path(&baseline),
                shell_path(&candidate)
            ));
        }

        let options = crate::verify::VerifyOptions::default();
        let outcome = tokio::task::spawn_blocking(move || {
            crate::verify::verify_run_dirs(&baseline, &candidate, &options)
        })
        .await
        .map_err(|err| ApplicationError::Other(Box::new(err)))?
        .map_err(|err| ApplicationError::Other(Box::new(err)))?;

        let rendered = crate::verify::render_verdict(&outcome);
        println!("\n{rendered}");

        match outcome.exit_code() {
            0 => Ok(()),
            exit_code => Err(ApplicationError::Verification {
                exit_code,
                summary: rendered.lines().next().unwrap_or_default().to_string(),
            }),
        }
    }

    fn build_infra_snapshot(
        liveness_snapshots: Option<&LivenessSnapshots>,
        journals: &JournalHealthSampler,
        run_clock: &RunClock,
    ) -> InfraMetricsSnapshot {
        let mut snapshot = InfraMetricsSnapshot {
            journal_metrics: journals.sample(),
            flow_elapsed_seconds: run_clock.elapsed().map(|elapsed| elapsed.as_secs_f64()),
            ..InfraMetricsSnapshot::default()
        };
        if let Some(liveness_snapshots) = liveness_snapshots {
            liveness_snapshots.with_read(|guard| {
                for (stage_id, stage) in guard.iter() {
                    snapshot
                        .liveness_metrics
                        .stage_handler_blocked_seconds
                        .insert(
                            *stage_id,
                            stage
                                .handler_blocked_ms
                                .map(|ms| ms.0 as f64 / 1000.0)
                                .unwrap_or(0.0),
                        );

                    snapshot
                        .liveness_metrics
                        .stage_activity
                        .insert(*stage_id, stage.activity);
                    snapshot
                        .liveness_metrics
                        .stage_activity_seconds
                        .insert(*stage_id, stage.activity_seconds);
                    snapshot
                        .liveness_metrics
                        .stage_liveness_state
                        .insert(*stage_id, stage.liveness_state);
                    snapshot
                        .liveness_metrics
                        .stage_heartbeats
                        .insert(*stage_id, stage.heartbeat_seq.0);

                    for edge in &stage.edges {
                        snapshot
                            .liveness_metrics
                            .edge_idle_seconds
                            .insert((edge.upstream, edge.reader), edge.idle_ms.0 as f64 / 1000.0);
                        snapshot
                            .liveness_metrics
                            .edge_liveness_state
                            .insert((edge.upstream, edge.reader), edge.state);
                    }
                    for ((unit, activity), open) in &stage.unit_activity {
                        snapshot
                            .liveness_metrics
                            .unit_activity
                            .entry((unit.clone(), *activity))
                            .or_default()
                            .insert(*stage_id, *open);
                    }
                }
            });
            liveness_snapshots.with_finished(|finished| {
                for (stage_id, heartbeat) in finished {
                    snapshot
                        .liveness_metrics
                        .stage_activity_seconds
                        .entry(*stage_id)
                        .or_insert(heartbeat.activity_seconds);
                    if let Some(heartbeat_seq) = heartbeat.heartbeat_seq {
                        snapshot
                            .liveness_metrics
                            .stage_heartbeats
                            .entry(*stage_id)
                            .or_insert(heartbeat_seq.0);
                    }
                }
            });
        }

        snapshot
    }

    fn publish_infra_snapshot(
        exporter: &Arc<dyn MetricsSnapshotExporter>,
        liveness_snapshots: Option<&LivenessSnapshots>,
        journals: &JournalHealthSampler,
        run_clock: &RunClock,
    ) {
        let snapshot = Self::build_infra_snapshot(liveness_snapshots, journals, run_clock);
        exporter.publish_infra_snapshot(snapshot);
    }

    fn spawn_infra_metrics_collector(
        exporter: Arc<dyn MetricsSnapshotExporter>,
        liveness_snapshots: Option<LivenessSnapshots>,
        journals: JournalHealthSampler,
        run_clock: RunClock,
        interval: Duration,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                let snapshot =
                    Self::build_infra_snapshot(liveness_snapshots.as_ref(), &journals, &run_clock);
                exporter.publish_infra_snapshot(snapshot);
            }
        })
    }

    /// Internal: Start the web server with all endpoints
    #[cfg(feature = "warp-server")]
    async fn start_server(
        flow_handle: &Arc<FlowHandle>,
        server_config: HostConfig,
        extra_endpoints: Vec<Box<dyn HttpEndpoint>>,
        surface_metrics: Option<Arc<HttpSurfaceMetricsCollector>>,
        #[cfg(feature = "prometheus")] metrics_endpoint: Option<
            crate::web::endpoints::PrometheusMetricsEndpoint,
        >,
        #[cfg(feature = "studio-registration")] served_journals: Option<
            crate::web::endpoints::journal_records::ServedJournals,
        >,
        lifecycle: HostLifecycle,
    ) -> Result<crate::web::managed_host::ManagedWebHost, ApplicationError> {
        use crate::web::web_server::{bind_managed_host, ManagedHostInput};

        // Every flow has a topology - it's required to run
        let topology = flow_handle.topology().ok_or_else(|| {
            ApplicationError::ServerStartFailed(
                "Flow missing topology - this should never happen".to_string(),
            )
        })?;
        #[cfg(feature = "prometheus")]
        let has_metrics = metrics_endpoint.is_some();

        // FLOWIP-114b: stage typing, join metadata, middleware, and
        // subgraph annotations live on the canonical `Topology` directly,
        // so only the contract side map needs to be threaded through.
        let contract_attachments = flow_handle.contract_attachments();

        let handle = bind_managed_host(
            ManagedHostInput {
                throughput: lifecycle.throughput,
                topology,
                contract_attachments,
                #[cfg(feature = "prometheus")]
                metrics_endpoint,
                #[cfg(feature = "studio-registration")]
                served_journals,
                flow_handle: flow_handle.clone(),
                extra_endpoints,
                surface_metrics,
                runtime_config: lifecycle.runtime_config,
                runtime_instance_id: lifecycle.instance_id,
                shutdown: lifecycle.shutdown,
            },
            server_config,
        )
        .await
        .map_err(|e| ApplicationError::ServerStartFailed(e.to_string()))?;

        tracing::info!("📊 Web server started on http://{}", handle.address());
        tracing::info!("   /api/topology  - Flow structure");
        tracing::info!("   /api/config    - Resolved configuration (read-only)");
        #[cfg(feature = "prometheus")]
        if has_metrics {
            tracing::info!("   /metrics       - Prometheus metrics");
        }
        tracing::info!("   /health        - Health status");
        tracing::info!("   /ready         - Readiness status");

        Ok(handle)
    }
}
