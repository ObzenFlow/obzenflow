// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::env::{env_bool, env_var};
use clap::{ArgAction, Parser, ValueEnum};
use obzenflow_core::ingress::{IngressTiming, InvalidIngressTiming, OUTCOME_UNKNOWN_RETRY_AFTER};
use obzenflow_core::journal::RUN_MANIFEST_FILENAME;
use obzenflow_core::web::AuthPolicy;
use obzenflow_runtime::bootstrap::{BootstrapConfig, ReplayVerb};
use obzenflow_runtime::runtime_config::AppTable;
use serde::Deserialize;
use std::collections::BTreeMap;
#[cfg(feature = "tokio-console")]
use std::env::VarError;
use std::ffi::OsString;
use std::fmt::{Display, Formatter};
#[cfg(feature = "tokio-console")]
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// CORS mode for FlowApplication's HTTP server.
#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum CorsModeArg {
    /// Adds permissive CORS headers (`Access-Control-Allow-Origin: *`).
    AllowAnyOrigin,
    /// Adds CORS headers for a configured allow-list.
    AllowList,
    /// Do not add CORS headers (browser same-origin policy applies).
    SameOrigin,
}

/// Control-plane auth mode for FlowApplication's HTTP server.
#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum ControlPlaneAuthModeArg {
    /// The server compares a static API key with a request header.
    ApiKey,
    /// HMAC-SHA256 signature over the request body.
    HmacSha256,
}

/// Startup behavior for FlowApplication when running with --server
#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum StartupMode {
    /// Build pipeline and start immediately (backwards compatible default)
    Auto,
    /// Build pipeline, expose HTTP endpoints, but do not start until Play
    Manual,
}

/// Server-mode behaviour when the pipeline reaches a terminal state
/// (FLOWIP-114d): registered means the control plane is serving.
#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum OnTerminalArg {
    /// Run the close sequence and exit with a code mapped from the terminal state (default).
    Exit,
    /// Stay up serving the control plane; the heartbeat keeps renewing with the terminal phase.
    Park,
}

const ADMISSION_TABLE: &str = "\
Archive admission (the flag is --allow-incomplete-archive)
A replay reads the run in its flag. A resume or a rebuild of a replay reads the
run that the replay read. A resume or a rebuild of a rebuild run reads the run
that the rebuild run read. A resume or a rebuild also reads each ancestor that
is necessary to complete the reconstruction. Apply each column to the run that
the command reads.
Archive          | --replay-from | --resume-from            | --rebuild-from
completed, every source finite and ended naturally
                 | admitted      | refused, no work left    | admitted
completed with a source stopped, or cancelled
                 | admitted      | admitted                 | admitted
interrupted (no terminal record), or stopped before it started
                 | with the flag | admitted                 | admitted
failed resume whose only cause was archive departures
                 | with the flag | admitted                 | admitted
all other failures
                 | with the flag | admitted, with a warning | admitted
ObzenFlow refuses all three verbs for a run that still has a live writer.
ObzenFlow refuses all three verbs for a flow with a cycle.
ObzenFlow refuses a resume when the connector of a source cannot continue its recorded input.
ObzenFlow refuses a rebuild of a sink stage that the run did not record.
ObzenFlow refuses a rebuild of a sink stage if its port method declares at_most_once or declares no guarantee. ObzenFlow checks the method in this build and in the history of the run.
ObzenFlow refuses a rebuild of a sink stage unless the configuration of the flow sets rebuild = \"allowed\" under [runtime.stages.<stage>].";

#[derive(Parser, Debug, Clone)]
#[command(about = "ObzenFlow Application", after_long_help = ADMISSION_TABLE)]
pub struct FlowConfig {
    /// Path to a startup config file.
    #[arg(long)]
    pub config: Option<PathBuf>,

    /// Enable Tokio Console task diagnostics (requires a Console-capable build).
    #[arg(long, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    pub tokio_console: Option<bool>,

    /// Tokio Console listener address (default: 127.0.0.1:6669).
    #[arg(long)]
    pub tokio_console_bind: Option<String>,

    /// Start HTTP server for metrics and topology visualization
    #[arg(long, action = ArgAction::SetTrue)]
    pub server: bool,

    /// Host/interface for HTTP server bind (default: 127.0.0.1)
    #[arg(long)]
    pub server_host: Option<String>,

    /// Port for HTTP server
    #[arg(long)]
    pub server_port: Option<u16>,

    /// Maximum request body size in bytes for the managed HTTP server.
    ///
    /// This is the hard ceiling; managed surfaces may declare a smaller limit.
    #[arg(long)]
    pub max_body_size_bytes: Option<usize>,

    /// Request timeout in seconds for the managed HTTP server.
    ///
    /// This is the host default and ceiling. Set to `0` to disable timeouts.
    #[arg(long)]
    pub request_timeout_secs: Option<u64>,

    /// Startup mode for the flow when running with --server
    ///
    /// - auto   (default): build and immediately start the flow
    /// - manual: build and expose HTTP endpoints, but do not start until a Play command
    #[arg(long, value_enum)]
    pub startup_mode: Option<StartupMode>,

    /// CORS mode for HTTP server endpoints (default: `same-origin`).
    #[arg(long, value_enum)]
    pub cors_mode: Option<CorsModeArg>,

    /// Allowed origins for CORS when `--cors-mode=allow-list` (repeatable).
    #[arg(long = "cors-allow-origin")]
    pub cors_allow_origin: Vec<String>,

    /// Optional auth mode for built-in control-plane routes such as `/api/flow/*`,
    /// `/api/topology`, and `/metrics`.
    #[arg(long, value_enum)]
    pub control_plane_auth_mode: Option<ControlPlaneAuthModeArg>,

    /// Header to inspect when `--control-plane-auth-mode=api-key`.
    ///
    /// Defaults to `Authorization`.
    #[arg(long)]
    pub control_plane_auth_header: Option<String>,

    /// Environment variable containing the expected header value when
    /// `--control-plane-auth-mode=api-key`.
    #[arg(long)]
    pub control_plane_auth_value_env: Option<String>,

    /// The server reads the HMAC secret key from this environment variable when
    /// `--control-plane-auth-mode=hmac-sha256`.
    #[arg(long)]
    pub control_plane_hmac_secret_env: Option<String>,

    /// Header containing the HMAC signature when
    /// `--control-plane-auth-mode=hmac-sha256`.
    ///
    /// Defaults to `X-Signature`.
    #[arg(long)]
    pub control_plane_hmac_signature_header: Option<String>,

    /// Optional header containing the timestamp used for replay protection when
    /// `--control-plane-auth-mode=hmac-sha256`.
    #[arg(long)]
    pub control_plane_hmac_timestamp_header: Option<String>,

    /// Optional replay window in seconds when
    /// `--control-plane-auth-mode=hmac-sha256`.
    #[arg(long)]
    pub control_plane_hmac_replay_window_secs: Option<u64>,

    #[arg(
        long,
        help = "Replay a recorded run from its archive",
        long_help = "Replay a recorded run from its archive.\n\n\
            A completed or cancelled run replays as recorded. With --allow-incomplete-archive, \
            an interrupted or failed run replays its recorded prefix.\n\n\
            The path must be the run directory itself, which contains `run_manifest.json`.\n\n\
            See Archive admission below."
    )]
    pub replay_from: Option<PathBuf>,

    #[arg(
        long,
        conflicts_with_all = ["replay_from", "rebuild_from"],
        help = "Resume a recorded run from the last fact that it committed",
        long_help = "Resume a recorded run from the last fact that it committed. The new run \
            catches up on the archive and executes no effects. Then it continues with live \
            work.\n\n\
            Resume with a build and a configuration that act the same on the inputs that the \
            run settled. A stage that departs from its archive refuses the resume. Check a \
            changed build first with `--replay-from <run> --verify` against a recording that \
            ended completed or cancelled.\n\n\
            The path must be the run directory itself, which contains `run_manifest.json`. Do \
            not use it with `--replay-from`.\n\n\
            See Archive admission below."
    )]
    pub resume_from: Option<PathBuf>,

    #[arg(
        long,
        conflicts_with = "replay_from",
        requires = "stage",
        help = "Rebuild the destinations of the selected sink stages from a recorded run",
        long_help = "Rebuild the destinations of the selected sink stages from a recorded run.\n\n\
            A rebuild can read a completed, cancelled, interrupted or failed run, and a run that \
            did not start. Use --allow-incomplete-archive only to open a run whose system.log is \
            missing.\n\n\
            See Archive admission below."
    )]
    pub rebuild_from: Option<PathBuf>,

    #[arg(
        long,
        requires = "rebuild_from",
        help = "Select a sink stage whose destination the rebuild writes to. Repeat the flag for \
                each sink stage"
    )]
    pub stage: Vec<String>,

    #[arg(
        long,
        action = ArgAction::SetTrue,
        help = "Admit an interrupted or failed run to --replay-from",
        long_help = "Admit an interrupted or failed run to --replay-from.\n\n\
            Verify refuses such a run. Use its output only for inspection. With the flag, \
            ObzenFlow opens a run whose system.log is missing as an interrupted run. A torn \
            final append leaves the committed prefix readable. ObzenFlow refuses damage that a \
            valid frame follows.\n\n\
            See Archive admission below."
    )]
    pub allow_incomplete_archive: bool,

    #[arg(
        long,
        action = ArgAction::SetTrue,
        help = "Verify the replay output against the source archive after completion",
        long_help = "Verify the replay output against the source archive after completion.\n\n\
            This flag needs `--replay-from`. Keep the source archive until the replay \
            completes. When the output matches and every stage is certified, the run prints \
            \"output matched the original run, 0 differences\" and exits 0. The source archive \
            and the replay must both end completed or cancelled. Verification refuses a replay \
            that --allow-incomplete-archive admitted. The run exits non-zero for every other \
            result. To get an exit code for each verdict, run `obzenflow verify --baseline \
            <archive> --candidate <replay>`."
    )]
    pub verify: bool,

    /// Behaviour when the pipeline reaches a terminal state under --server:
    /// exit the process (default) or park until a signal.
    #[arg(long, value_enum)]
    pub server_on_terminal: Option<OnTerminalArg>,

    /// Enable Studio phonebook registration.
    #[arg(long, action = ArgAction::SetTrue)]
    pub studio_enabled: bool,

    /// Phonebook base URL for Studio registration.
    #[arg(long)]
    pub studio_phonebook_url: Option<String>,

    /// Operator-facing job identity carried in Studio registrations.
    #[arg(long)]
    pub studio_job_id: Option<String>,

    /// Reachable base URL this runtime advertises in its registration.
    #[arg(long)]
    pub studio_advertise_url: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedStartupConfig {
    pub tokio_console: ResolvedConsoleConfig,
    pub server: ResolvedServerConfig,
    pub runtime: ResolvedStartupRuntimeConfig,
    pub metrics: ResolvedMetricsConfig,
    pub replay: Option<ResolvedReplayConfig>,
    /// FLOWIP-114d: Some when studio.enabled resolves true; the enabled flag
    /// collapses into the Option.
    #[cfg(feature = "studio-registration")]
    pub studio: Option<ResolvedStudioConfig>,
    /// FLOWIP-010 §7: the immutable runtime config snapshot, host-owned for
    /// the run and handed to the flow build as `FlowBuildContext`.
    pub runtime_config: std::sync::Arc<obzenflow_runtime::runtime_config::ResolvedRuntimeConfig>,
}

/// Process-local diagnostics; never an archived execution setting.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedConsoleConfig {
    pub enabled: bool,
    #[cfg(feature = "tokio-console")]
    pub bind: SocketAddr,
}

#[derive(Default)]
pub(crate) struct ConsoleDefaults {
    pub enabled: bool,
    #[cfg(feature = "tokio-console")]
    pub bind: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedServerConfig {
    pub enabled: bool,
    #[cfg(feature = "warp-server")]
    pub host: String,
    #[cfg(feature = "warp-server")]
    pub port: u16,
    #[cfg(feature = "warp-server")]
    pub max_body_size_bytes: usize,
    #[cfg(feature = "warp-server")]
    pub request_timeout_secs: u64,
    pub startup_mode: StartupMode,
    pub on_terminal: OnTerminalArg,
    pub cors_mode: CorsModeArg,
    pub cors_allow_origin: Vec<String>,
    pub control_plane_auth: Option<AuthPolicy>,
    /// FLOWIP-084l: acknowledgement deadline and idempotency window, applied
    /// to hosted HTTP and in-process ingress alike.
    pub ingress: IngressTiming,
}

/// FLOWIP-114d Studio registration settings, resolved and validated.
/// Feature-gated with its only consumer (the heartbeat client); a build
/// without the feature fails loud in resolve() when studio.enabled is set.
#[cfg(feature = "studio-registration")]
#[derive(Debug, Clone)]
pub(crate) struct ResolvedStudioConfig {
    pub phonebook_url: String,
    pub job_id: String,
    pub advertise_url: String,
    pub lease_ttl_secs: u64,
    pub renew_interval_secs: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedStartupRuntimeConfig {
    pub shutdown_timeout: Duration,
    #[cfg(feature = "warp-server")]
    pub surface_metrics_interval: Duration,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedMetricsConfig {
    pub enabled: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedReplayConfig {
    pub from: PathBuf,
    pub allow_incomplete_archive: bool,
    /// FLOWIP-095j: verify the replay output against `from` after completion.
    pub verify: bool,
    /// FLOWIP-120n: which verb selected the archive (replay drains, resume
    /// continues live).
    pub verb: ReplayVerb,
    pub stages: Vec<String>,
}

impl ResolvedStartupConfig {
    pub fn bootstrap_config(&self) -> BootstrapConfig {
        BootstrapConfig {
            shutdown_timeout: self.runtime.shutdown_timeout,
            startup_mode: if self.server.enabled {
                self.server.startup_mode.into()
            } else {
                obzenflow_runtime::bootstrap::StartupMode::Auto
            },
            replay: self.replay.as_ref().map(|replay| {
                obzenflow_runtime::bootstrap::ReplayBootstrap {
                    archive_path: replay.from.clone(),
                    allow_incomplete_archive: replay.allow_incomplete_archive,
                    verb: replay.verb,
                    stages: replay.stages.clone(),
                }
            }),
            // The host opens the archive at launch and fills this in before the
            // install (FLOWIP-120u); config resolution carries settings only.
            replay_archive: None,
            archive_evidence: None,
        }
    }
}

impl From<StartupMode> for obzenflow_runtime::bootstrap::StartupMode {
    fn from(value: StartupMode) -> Self {
        match value {
            StartupMode::Auto => Self::Auto,
            StartupMode::Manual => Self::Manual,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ConfigError {
    path: Option<String>,
    message: String,
}

impl ConfigError {
    pub(crate) fn at(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: Some(path.into()),
            message: message.into(),
        }
    }

    pub(crate) fn global(message: impl Into<String>) -> Self {
        Self {
            path: None,
            message: message.into(),
        }
    }
}

impl Display for ConfigError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match &self.path {
            Some(path) => write!(f, "config error at {path}: {}", self.message),
            None => write!(f, "config error: {}", self.message),
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawFileStartupConfig {
    diagnostics: RawFileDiagnosticsConfig,
    server: RawFileServerConfig,
    pub(crate) runtime: RawFileRuntimeConfig,
    metrics: RawFileMetricsConfig,
    pub(crate) archive: RawFileArchiveConfig,
    /// FLOWIP-010: runtime-owned knob namespaces below. Scope legality is
    /// encoded in the struct shapes (§4c layout), so `deny_unknown_fields`
    /// rejects wrong-scope entries at parse.
    pub(crate) contracts: RawFileContractsConfig,
    pub(crate) journal: RawFileJournalConfig,
    pub(crate) middleware: RawFileMiddlewareConfig,
    pub(crate) ai: RawFileAiConfig,
    /// FLOWIP-114d: Studio phonebook registration (010h startup layer).
    studio: RawFileStudioConfig,
    app: Option<RawAppTable>,
}

#[derive(Clone, Deserialize)]
#[serde(transparent)]
struct RawAppTable(toml::Value);

impl std::fmt::Debug for RawAppTable {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let keys: Vec<&String> = self
            .0
            .as_table()
            .map(|table| table.keys().collect())
            .unwrap_or_default();
        f.debug_tuple("RawAppTable").field(&keys).finish()
    }
}

fn app_table(raw: Option<RawAppTable>, origin: &Path) -> Result<AppTable, ConfigError> {
    let Some(RawAppTable(raw)) = raw else {
        return Ok(AppTable::default());
    };
    let toml::Value::Table(table) = raw else {
        return Err(ConfigError::at("app", "expected a table"));
    };
    let mut entries = serde_json::Map::new();
    for (key, value) in table {
        let value = app_value(value, &format!("app.{key}"))?;
        entries.insert(key, value);
    }
    Ok(AppTable::new(origin, entries))
}

fn app_value(value: toml::Value, at: &str) -> Result<serde_json::Value, ConfigError> {
    use serde_json::Value;
    Ok(match value {
        toml::Value::String(text) => Value::String(text),
        toml::Value::Integer(integer) => Value::from(integer),
        toml::Value::Float(float) => serde_json::Number::from_f64(float)
            .map(Value::Number)
            .ok_or_else(|| ConfigError::at(at, "nan and infinite floats are not supported"))?,
        toml::Value::Boolean(boolean) => Value::Bool(boolean),
        toml::Value::Datetime(datetime) => Value::String(datetime.to_string()),
        toml::Value::Array(items) => Value::Array(
            items
                .into_iter()
                .enumerate()
                .map(|(index, item)| app_value(item, &format!("{at}[{index}]")))
                .collect::<Result<_, _>>()?,
        ),
        toml::Value::Table(table) => {
            let mut entries = serde_json::Map::new();
            for (key, value) in table {
                let value = app_value(value, &format!("{at}.{key}"))?;
                entries.insert(key, value);
            }
            Value::Object(entries)
        }
    })
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct RawFileDiagnosticsConfig {
    tokio_console: RawFileConsoleConfig,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct RawFileConsoleConfig {
    enabled: Option<bool>,
    bind: Option<String>,
}

struct ConsoleResolveInputs {
    cli_enabled: Option<bool>,
    #[cfg(feature = "tokio-console")]
    cli_bind: Option<String>,
    file: RawFileConsoleConfig,
    defaults: ConsoleDefaults,
}

fn resolve_console(inputs: ConsoleResolveInputs) -> Result<ResolvedConsoleConfig, ConfigError> {
    let enabled = inputs
        .cli_enabled
        .or(inputs.file.enabled)
        .unwrap_or(inputs.defaults.enabled);
    #[cfg(feature = "tokio-console")]
    let bind = resolve_console_bind(
        enabled,
        inputs.cli_bind,
        inputs.file.bind,
        inputs.defaults.bind,
    )?;
    Ok(ResolvedConsoleConfig {
        enabled,
        #[cfg(feature = "tokio-console")]
        bind,
    })
}

#[cfg(feature = "tokio-console")]
fn resolve_console_bind(
    enabled: bool,
    cli_bind: Option<String>,
    file_bind: Option<String>,
    default_bind: Option<String>,
) -> Result<SocketAddr, ConfigError> {
    let fallback = SocketAddr::from(([127, 0, 0, 1], 6669));
    // Disabled diagnostics neither consult nor validate inactive transport inputs.
    if !enabled {
        return Ok(fallback);
    }
    let bind = match cli_bind.or(file_bind) {
        Some(bind) => Some(bind),
        None => match std::env::var("TOKIO_CONSOLE_BIND") {
            Ok(bind) => Some(bind),
            Err(VarError::NotPresent) => default_bind,
            Err(VarError::NotUnicode(_)) => {
                return Err(ConfigError::at(
                    "diagnostics.tokio_console.bind",
                    "TOKIO_CONSOLE_BIND must be a Unicode socket address",
                ));
            }
        },
    };
    bind.map_or(Ok(fallback), |bind| {
        bind.parse().map_err(|error| {
            ConfigError::at(
                "diagnostics.tokio_console.bind",
                format!("invalid socket address {bind:?}: {error}"),
            )
        })
    })
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct RawFileServerConfig {
    enabled: Option<bool>,
    host: Option<String>,
    port: Option<i64>,
    startup_mode: Option<String>,
    on_terminal: Option<String>,
    max_body_size_bytes: Option<i64>,
    request_timeout_secs: Option<i64>,
    cors: RawFileCorsConfig,
    control_plane_auth: RawFileControlPlaneAuthConfig,
    ingress: RawFileServerIngressConfig,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct RawFileServerIngressConfig {
    ack_deadline_secs: Option<i64>,
    idempotency_window_secs: Option<i64>,
}

/// FLOWIP-084l: resolve `[server.ingress]`. The deadline must precede the
/// host's plain 504 when the server enforces a timeout, and the window must
/// cover the one retry `outcome_unknown` advises.
fn resolve_ingress_timing(
    file: &RawFileServerIngressConfig,
    server_enabled: bool,
    request_timeout_secs: u64,
) -> Result<IngressTiming, ConfigError> {
    let ack_deadline_secs =
        parse_non_negative_u64(file.ack_deadline_secs, "server.ingress.ack_deadline_secs")?
            .unwrap_or(IngressTiming::DEFAULT_ACK_DEADLINE.as_secs());
    let idempotency_window_secs = parse_non_negative_u64(
        file.idempotency_window_secs,
        "server.ingress.idempotency_window_secs",
    )?
    .unwrap_or(IngressTiming::DEFAULT_IDEMPOTENCY_WINDOW.as_secs());
    if server_enabled && request_timeout_secs != 0 && ack_deadline_secs >= request_timeout_secs {
        return Err(ConfigError::global(format!(
            "server.ingress.ack_deadline_secs ({ack_deadline_secs}) must be less than \
             server.request_timeout_secs ({request_timeout_secs})"
        )));
    }
    IngressTiming::new(
        Duration::from_secs(ack_deadline_secs),
        Duration::from_secs(idempotency_window_secs),
    )
    .map_err(|error| match error {
        InvalidIngressTiming::DeadlineTooShort => {
            ConfigError::global("server.ingress.ack_deadline_secs must be at least 1")
        }
        InvalidIngressTiming::WindowTooShort => ConfigError::global(format!(
            "server.ingress.idempotency_window_secs ({idempotency_window_secs}) must be greater \
             than server.ingress.ack_deadline_secs ({ack_deadline_secs}) plus the {}-second \
             Retry-After of outcome_unknown",
            OUTCOME_UNKNOWN_RETRY_AFTER.as_secs()
        )),
    })
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct RawFileStudioConfig {
    enabled: Option<bool>,
    phonebook_url: Option<String>,
    job_id: Option<String>,
    advertise_url: Option<String>,
    lease_ttl_secs: Option<i64>,
    renew_interval_secs: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct RawFileCorsConfig {
    mode: Option<String>,
    allow_origins: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct RawFileControlPlaneAuthConfig {
    mode: Option<String>,
    header: Option<String>,
    value_env: Option<String>,
    secret_env: Option<String>,
    signature_header: Option<String>,
    timestamp_header: Option<String>,
    replay_window_secs: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawFileRuntimeConfig {
    shutdown_timeout_secs: Option<i64>,
    surface_metrics_interval_secs: Option<i64>,
    // FLOWIP-010 runtime knobs (global scope at bare keys).
    pub(crate) max_lineage_depth: Option<i64>,
    pub(crate) cycle_max_iterations: Option<i64>,
    pub(crate) heartbeat_interval: Option<i64>,
    pub(crate) metrics_drain_timeout_ms: Option<i64>,
    pub(crate) flow: RawRuntimeFlowScope,
    pub(crate) stages: BTreeMap<String, RawRuntimeStageScope>,
    pub(crate) backpressure: RawBackpressureConfig,
    pub(crate) sink_batches: RawSinkBatches,
    pub(crate) observability: RawObservabilityConfig,
    pub(crate) ai: RawRuntimeAiConfig,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawRuntimeAiConfig {
    pub(crate) stages: BTreeMap<String, RawRuntimeAiStage>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawRuntimeAiStage {
    pub(crate) max_open_keys: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawObservabilityConfig {
    pub(crate) mode: Option<String>,
    pub(crate) interval_ms: Option<i64>,
    pub(crate) export_interval_ms: Option<i64>,
    pub(crate) flow: RawObservabilityFlow,
    pub(crate) stages: BTreeMap<String, RawObservabilityStage>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawObservabilityFlow {
    pub(crate) mode: Option<String>,
    pub(crate) interval_ms: Option<i64>,
    pub(crate) export_interval_ms: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawObservabilityStage {
    pub(crate) mode: Option<String>,
}

/// `[runtime.flow]`: flow-scoped entries for Flow-or-finer-target knobs.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawRuntimeFlowScope {
    pub(crate) max_lineage_depth: Option<i64>,
    pub(crate) cycle_max_iterations: Option<i64>,
    pub(crate) heartbeat_interval: Option<i64>,
}

/// `[runtime.stages.<key>]`: stage-scoped entries for Stage-target knobs
/// only (no `cycle_max_iterations` here: it is Flow-target).
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawRuntimeStageScope {
    pub(crate) max_lineage_depth: Option<i64>,
    pub(crate) heartbeat_interval: Option<i64>,
    pub(crate) rebuild: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawSinkBatches {
    pub(crate) flow: RawSinkBatchFields,
    pub(crate) stages: BTreeMap<String, RawSinkBatchFields>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawSinkBatchFields {
    pub(crate) size: Option<i64>,
    pub(crate) max_wait_ms: Option<i64>,
}

/// `[runtime.backpressure]` with the §4c nested edge layout.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawBackpressureConfig {
    pub(crate) mode: Option<String>,
    pub(crate) window: Option<i64>,
    pub(crate) stall_timeout_ms: Option<i64>,
    pub(crate) flow: RawBackpressureFields,
    pub(crate) stages: BTreeMap<String, RawBackpressureStageScope>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawBackpressureFields {
    pub(crate) mode: Option<String>,
    pub(crate) window: Option<i64>,
    pub(crate) stall_timeout_ms: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawBackpressureStageScope {
    pub(crate) mode: Option<String>,
    pub(crate) window: Option<i64>,
    pub(crate) stall_timeout_ms: Option<i64>,
    pub(crate) edges: BTreeMap<String, RawBackpressureFields>,
}

/// `[contracts]` (Global-target knobs only; no scope sub-tables).
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawFileContractsConfig {
    pub(crate) source_contract_strict_mode: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawFileJournalConfig {
    pub(crate) root: Option<PathBuf>,
    pub(crate) sync: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawFileMiddlewareConfig {
    pub(crate) circuit_breaker: RawCircuitBreakerFields,
    pub(crate) rate_limiter: RawRateLimiterFields,
    pub(crate) retry: RawRetryFields,
    pub(crate) flow: RawMiddlewareFields,
    pub(crate) stages: BTreeMap<String, RawMiddlewareStageScope>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawMiddlewareFields {
    pub(crate) circuit_breaker: RawCircuitBreakerFields,
    pub(crate) rate_limiter: RawRateLimiterFields,
    pub(crate) retry: RawRetryFields,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawMiddlewareStageScope {
    pub(crate) circuit_breaker: RawCircuitBreakerFields,
    pub(crate) rate_limiter: RawRateLimiterFields,
    pub(crate) retry: RawRetryFields,
    /// Exact effect subjects. Dotted effect types are quoted TOML map keys.
    pub(crate) by_type: BTreeMap<String, RawMiddlewareFields>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawCircuitBreakerFields {
    pub(crate) mode: Option<String>,
    pub(crate) consecutive_failures: Option<i64>,
    pub(crate) count_window: Option<i64>,
    pub(crate) minimum_calls: Option<i64>,
    pub(crate) failure_rate_threshold: Option<f64>,
    pub(crate) slow_call_duration_ms: Option<i64>,
    pub(crate) slow_call_rate_threshold: Option<f64>,
    pub(crate) open_for_ms: Option<i64>,
    pub(crate) open_for_mode: Option<String>,
    pub(crate) open_for_multiplier: Option<f64>,
    pub(crate) max_open_for_ms: Option<i64>,
    pub(crate) probes: Option<i64>,
    pub(crate) rate_limited_counts_as_failure: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawRetryFields {
    pub(crate) kind: Option<String>,
    pub(crate) fixed_delay_ms: Option<i64>,
    pub(crate) max_attempts: Option<i64>,
    pub(crate) max_backoff_ms: Option<i64>,
    pub(crate) attempt_start_window_ms: Option<i64>,
    pub(crate) on_refusal: Option<String>,
    pub(crate) max_outage_wait_ms: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawRateLimiterFields {
    pub(crate) events_per_second: Option<f64>,
    pub(crate) burst_capacity: Option<f64>,
    pub(crate) cost_per_attempt: Option<f64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawFileAiConfig {
    pub(crate) endpoints: BTreeMap<String, RawAiEndpointTable>,
    pub(crate) models: RawAiFamilySection,
    pub(crate) embeddings: RawAiFamilySection,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawAiEndpointTable {
    pub(crate) provider: Option<String>,
    pub(crate) base_url: Option<String>,
    pub(crate) api_key_env: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawAiFamilySection {
    pub(crate) endpoint: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) request_timeout_ms: Option<i64>,
    pub(crate) provider: Option<toml::Value>,
    pub(crate) base_url: Option<toml::Value>,
    pub(crate) api_key_env: Option<toml::Value>,
    pub(crate) flow: RawAiModelFields,
    pub(crate) stages: BTreeMap<String, RawAiStageScope>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawAiModelFields {
    pub(crate) endpoint: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) request_timeout_ms: Option<i64>,
    pub(crate) provider: Option<toml::Value>,
    pub(crate) base_url: Option<toml::Value>,
    pub(crate) api_key_env: Option<toml::Value>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawAiStageScope {
    pub(crate) endpoint: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) request_timeout_ms: Option<i64>,
    pub(crate) provider: Option<toml::Value>,
    pub(crate) base_url: Option<toml::Value>,
    pub(crate) api_key_env: Option<toml::Value>,
    pub(crate) by_type: BTreeMap<String, RawAiModelFields>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct RawFileMetricsConfig {
    enabled: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawFileArchiveConfig {
    pub(crate) replay_from: Option<PathBuf>,
    pub(crate) resume_from: Option<PathBuf>,
    pub(crate) allow_incomplete_archive: Option<bool>,
    pub(crate) verify: Option<bool>,
}

impl FlowConfig {
    pub(crate) fn parse_and_resolve(
        builder_config_file: Option<PathBuf>,
        env_config_file: Option<OsString>,
        enable_autodiscovery: bool,
        console: ConsoleDefaults,
    ) -> Result<ResolvedStartupConfig, ConfigError> {
        Self::parse().resolve_with_console(
            builder_config_file,
            env_config_file,
            enable_autodiscovery,
            console,
        )
    }

    pub(crate) fn parse_and_resolve_from<I, T>(
        args: I,
        builder_config_file: Option<PathBuf>,
        env_config_file: Option<OsString>,
        enable_autodiscovery: bool,
        console: ConsoleDefaults,
    ) -> Result<ResolvedStartupConfig, ConfigError>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        Self::try_parse_from(args)
            .map_err(|err| ConfigError::global(err.to_string()))?
            .resolve_with_console(
                builder_config_file,
                env_config_file,
                enable_autodiscovery,
                console,
            )
    }

    #[cfg(test)]
    fn resolve(
        self,
        builder_config_file: Option<PathBuf>,
        enable_autodiscovery: bool,
    ) -> Result<ResolvedStartupConfig, ConfigError> {
        self.resolve_with_console(
            builder_config_file,
            None,
            enable_autodiscovery,
            ConsoleDefaults::default(),
        )
    }

    fn resolve_with_console(
        self,
        builder_config_file: Option<PathBuf>,
        env_config_file: Option<OsString>,
        enable_autodiscovery: bool,
        console: ConsoleDefaults,
    ) -> Result<ResolvedStartupConfig, ConfigError> {
        if std::env::var_os("OBZENFLOW_METRICS_EXPORTER").is_some() {
            return Err(ConfigError::at(
                "OBZENFLOW_METRICS_EXPORTER",
                "removed; Prometheus is the supported format, use OBZENFLOW_METRICS_ENABLED to enable or disable reporting",
            ));
        }
        let (file_path, selection) = select_config_file(
            self.config.clone(),
            env_config_file,
            builder_config_file,
            enable_autodiscovery,
        )?;
        let (file, app) = load_file_config(file_path.as_deref(), selection)?;
        let runtime_config = std::sync::Arc::new(
            super::runtime_config_sources::build_runtime_config_snapshot(&self, &file)?
                .with_app(app),
        );
        let control_plane_auth = self.resolve_control_plane_auth(&file)?;
        let tokio_console = resolve_console(ConsoleResolveInputs {
            cli_enabled: self.tokio_console,
            #[cfg(feature = "tokio-console")]
            cli_bind: self.tokio_console_bind,
            file: file.diagnostics.tokio_console,
            defaults: console,
        })?;
        let studio_enabled = resolve_positive_flag(
            self.studio_enabled,
            file.studio.enabled,
            parse_env_bool("OBZENFLOW_STUDIO_ENABLED", "studio.enabled")?,
            false,
        );
        // FLOWIP-114d: captured before resolve() starts partially moving
        // `self` and `file` field-by-field below.
        #[cfg(feature = "studio-registration")]
        let studio_inputs = StudioResolveInputs {
            cli_enabled: self.studio_enabled,
            cli_phonebook_url: self.studio_phonebook_url.clone(),
            cli_job_id: self.studio_job_id.clone(),
            cli_advertise_url: self.studio_advertise_url.clone(),
            file: file.studio.clone(),
        };

        let server_enabled = if self.server {
            true
        } else {
            file.server.enabled.unwrap_or(studio_enabled)
        };
        let startup_mode = self
            .startup_mode
            .or(parse_startup_mode(
                file.server.startup_mode.as_deref(),
                "server.startup_mode",
            )?)
            .or(parse_env_startup_mode()?)
            .unwrap_or(StartupMode::Auto);
        let cors_mode = self
            .cors_mode
            .or(parse_cors_mode(
                file.server.cors.mode.as_deref(),
                "server.cors.mode",
            )?)
            .unwrap_or(CorsModeArg::SameOrigin);
        let on_terminal = self
            .server_on_terminal
            .or(parse_on_terminal(
                file.server.on_terminal.as_deref(),
                "server.on_terminal",
            )?)
            .or(parse_env_on_terminal()?)
            .unwrap_or(OnTerminalArg::Exit);

        let cors_allow_origin = if !self.cors_allow_origin.is_empty() {
            self.cors_allow_origin
        } else {
            file.server.cors.allow_origins.unwrap_or_default()
        };
        let request_timeout_secs = resolve_scalar(
            self.request_timeout_secs,
            parse_non_negative_u64(
                file.server.request_timeout_secs,
                "server.request_timeout_secs",
            )?,
            None,
            30,
        );
        let ingress =
            resolve_ingress_timing(&file.server.ingress, server_enabled, request_timeout_secs)?;

        let server = ResolvedServerConfig {
            enabled: server_enabled,
            #[cfg(feature = "warp-server")]
            host: resolve_scalar(
                self.server_host,
                file.server.host,
                None,
                "127.0.0.1".to_string(),
            ),
            #[cfg(feature = "warp-server")]
            port: resolve_scalar(
                self.server_port,
                parse_port(file.server.port, "server.port")?,
                None,
                9090,
            ),
            #[cfg(feature = "warp-server")]
            max_body_size_bytes: resolve_scalar(
                self.max_body_size_bytes,
                parse_non_negative_usize(
                    file.server.max_body_size_bytes,
                    "server.max_body_size_bytes",
                )?,
                None,
                10 * 1024 * 1024,
            ),
            #[cfg(feature = "warp-server")]
            request_timeout_secs,
            startup_mode,
            on_terminal,
            cors_mode,
            cors_allow_origin,
            control_plane_auth,
            ingress,
        };

        if !server.cors_allow_origin.is_empty() && server.cors_mode != CorsModeArg::AllowList {
            return Err(ConfigError::at(
                "server.cors.allow_origins",
                "requires server.cors.mode = \"allow-list\"",
            ));
        }

        if server.cors_mode == CorsModeArg::AllowList && server.cors_allow_origin.is_empty() {
            return Err(ConfigError::at(
                "server.cors.allow_origins",
                "required when server.cors.mode = \"allow-list\"",
            ));
        }

        let runtime = ResolvedStartupRuntimeConfig {
            shutdown_timeout: Duration::from_secs(resolve_scalar(
                None,
                parse_non_negative_u64(
                    file.runtime.shutdown_timeout_secs,
                    "runtime.shutdown_timeout_secs",
                )?,
                parse_env_u64(
                    "OBZENFLOW_SHUTDOWN_TIMEOUT_SECS",
                    "runtime.shutdown_timeout_secs",
                )?,
                30,
            )),
            #[cfg(feature = "warp-server")]
            surface_metrics_interval: Duration::from_secs(resolve_scalar(
                None,
                parse_non_negative_u64(
                    file.runtime.surface_metrics_interval_secs,
                    "runtime.surface_metrics_interval_secs",
                )?,
                parse_env_u64(
                    "OBZENFLOW_SURFACE_METRICS_INTERVAL_SECS",
                    "runtime.surface_metrics_interval_secs",
                )?,
                15,
            )),
        };

        let metrics_enabled = resolve_scalar(
            None,
            file.metrics.enabled,
            parse_env_bool("OBZENFLOW_METRICS_ENABLED", "metrics.enabled")?,
            studio_enabled,
        );
        let metrics = ResolvedMetricsConfig {
            enabled: metrics_enabled,
        };

        admit_metrics_reporting(studio_enabled, &server, &metrics)?;

        let replay_from = resolve_optional(
            self.replay_from,
            file.archive.replay_from,
            parse_env_path("OBZENFLOW_REPLAY_FROM", "archive.replay_from")?,
        );
        let allow_incomplete_archive = resolve_positive_flag(
            self.allow_incomplete_archive,
            file.archive.allow_incomplete_archive,
            parse_env_bool(
                "OBZENFLOW_ALLOW_INCOMPLETE_ARCHIVE",
                "archive.allow_incomplete_archive",
            )?,
            false,
        );
        let verify = resolve_positive_flag(
            self.verify,
            file.archive.verify,
            parse_env_bool("OBZENFLOW_REPLAY_VERIFY", "archive.verify")?,
            false,
        );
        let resume_from = resolve_optional(
            self.resume_from,
            file.archive.resume_from,
            parse_env_path("OBZENFLOW_RESUME_FROM", "archive.resume_from")?,
        );
        if replay_from.is_some() && resume_from.is_some() {
            return Err(ConfigError::at(
                "archive.resume_from",
                "Set only one of archive.resume_from and archive.replay_from.",
            ));
        }
        let rebuild_from = self.rebuild_from;
        if rebuild_from.is_some() {
            if let Some(key) = [
                ("archive.replay_from", replay_from.is_some()),
                ("archive.resume_from", resume_from.is_some()),
            ]
            .into_iter()
            .find_map(|(key, set)| set.then_some(key))
            {
                return Err(ConfigError::at(
                    key,
                    "Do not set it with --rebuild-from. A rebuild reads the run that --rebuild-from gives.",
                ));
            }
        }
        if verify && resume_from.is_some() {
            return Err(ConfigError::at(
                "archive.verify",
                "It needs archive.replay_from. A resume continues with live work, so verification cannot compare it as a bounded replay.",
            ));
        }
        if verify && rebuild_from.is_some() {
            return Err(ConfigError::at(
                "archive.verify",
                "Use it only with archive.replay_from. Verification compares only a replay with its source run.",
            ));
        }

        let replay = match (replay_from, resume_from, rebuild_from) {
            (Some(from), None, None) => Some(ResolvedReplayConfig {
                from,
                allow_incomplete_archive,
                verify,
                verb: ReplayVerb::Replay,
                stages: Vec::new(),
            }),
            (None, Some(from), None) => Some(ResolvedReplayConfig {
                from,
                allow_incomplete_archive,
                verify: false,
                verb: ReplayVerb::Resume,
                stages: Vec::new(),
            }),
            (None, None, Some(from)) => Some(ResolvedReplayConfig {
                from,
                allow_incomplete_archive,
                verify: false,
                verb: ReplayVerb::Rebuild,
                stages: self.stage,
            }),
            (None, None, None) => None,
            _ => unreachable!("rejected above"),
        };

        if let Some(replay) = &replay {
            validate_replay(replay)?;
        } else if allow_incomplete_archive {
            return Err(ConfigError::at(
                "archive.allow_incomplete_archive",
                "Use it only with archive.replay_from, archive.resume_from or --rebuild-from.",
            ));
        } else if verify {
            return Err(ConfigError::at(
                "archive.verify",
                "It needs archive.replay_from.",
            ));
        }

        if server.control_plane_auth.is_some() && !server.enabled {
            return Err(ConfigError::at(
                "server.control_plane_auth",
                "requires server.enabled = true",
            ));
        }

        #[cfg(feature = "studio-registration")]
        let studio = resolve_studio(studio_inputs, &server)?;

        Ok(ResolvedStartupConfig {
            tokio_console,
            server,
            runtime,
            metrics,
            replay,
            #[cfg(feature = "studio-registration")]
            studio,
            runtime_config,
        })
    }

    fn resolve_control_plane_auth(
        &self,
        file: &RawFileStartupConfig,
    ) -> Result<Option<AuthPolicy>, ConfigError> {
        let auth_mode = self
            .control_plane_auth_mode
            .or(parse_control_plane_auth_mode(
                file.server.control_plane_auth.mode.as_deref(),
                "server.control_plane_auth.mode",
            )?);
        let header = resolve_optional(
            self.control_plane_auth_header.clone(),
            file.server.control_plane_auth.header.clone(),
            None,
        );
        let value_env = resolve_optional(
            self.control_plane_auth_value_env.clone(),
            file.server.control_plane_auth.value_env.clone(),
            None,
        );
        let secret_env = resolve_optional(
            self.control_plane_hmac_secret_env.clone(),
            file.server.control_plane_auth.secret_env.clone(),
            None,
        );
        let signature_header = resolve_optional(
            self.control_plane_hmac_signature_header.clone(),
            file.server.control_plane_auth.signature_header.clone(),
            None,
        );
        let timestamp_header = resolve_optional(
            self.control_plane_hmac_timestamp_header.clone(),
            file.server.control_plane_auth.timestamp_header.clone(),
            None,
        );
        let replay_window_secs = resolve_optional(
            self.control_plane_hmac_replay_window_secs,
            parse_non_negative_u64(
                file.server.control_plane_auth.replay_window_secs,
                "server.control_plane_auth.replay_window_secs",
            )?,
            None,
        );

        let has_any_fields = header.is_some()
            || value_env.is_some()
            || secret_env.is_some()
            || signature_header.is_some()
            || timestamp_header.is_some()
            || replay_window_secs.is_some();

        let Some(mode) = auth_mode else {
            if has_any_fields {
                return Err(ConfigError::at(
                    "server.control_plane_auth.mode",
                    "required when control-plane auth fields are set",
                ));
            }
            return Ok(None);
        };

        match mode {
            ControlPlaneAuthModeArg::ApiKey => {
                if secret_env.is_some() || signature_header.is_some() || timestamp_header.is_some()
                {
                    return Err(ConfigError::at(
                        "server.control_plane_auth.mode",
                        "HMAC-specific fields require mode = \"hmac_sha256\"",
                    ));
                }
                if replay_window_secs.is_some() {
                    return Err(ConfigError::at(
                        "server.control_plane_auth.replay_window_secs",
                        "requires mode = \"hmac_sha256\"",
                    ));
                }

                let value_env = value_env.ok_or_else(|| {
                    ConfigError::at(
                        "server.control_plane_auth.value_env",
                        "required when mode = \"api_key\"",
                    )
                })?;

                Ok(Some(AuthPolicy::ApiKey {
                    header: header.unwrap_or_else(|| "Authorization".to_string()),
                    value_env,
                }))
            }
            ControlPlaneAuthModeArg::HmacSha256 => {
                if header.is_some() || value_env.is_some() {
                    return Err(ConfigError::at(
                        "server.control_plane_auth.mode",
                        "API-key-specific fields require mode = \"api_key\"",
                    ));
                }

                let secret_env = secret_env.ok_or_else(|| {
                    ConfigError::at(
                        "server.control_plane_auth.secret_env",
                        "required when mode = \"hmac_sha256\"",
                    )
                })?;

                if replay_window_secs.is_some() && timestamp_header.is_none() {
                    return Err(ConfigError::at(
                        "server.control_plane_auth.timestamp_header",
                        "required when replay_window_secs is set",
                    ));
                }

                Ok(Some(AuthPolicy::HmacSha256 {
                    secret_env,
                    signature_header: signature_header.unwrap_or_else(|| "X-Signature".to_string()),
                    body_hash: "raw_body".to_string(),
                    timestamp_header,
                    replay_window_secs,
                }))
            }
        }
    }
}

pub(crate) fn autodiscover_config(enabled: bool) -> Option<PathBuf> {
    if !enabled {
        return None;
    }

    let path = PathBuf::from("obzenflow.toml");
    path.is_file().then_some(path)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConfigFileSelection {
    Environment,
    Other,
}

fn load_file_config(
    path: Option<&Path>,
    selection: ConfigFileSelection,
) -> Result<(RawFileStartupConfig, AppTable), ConfigError> {
    let Some(path) = path else {
        return Ok((RawFileStartupConfig::default(), AppTable::default()));
    };

    let text = std::fs::read_to_string(path).map_err(|err| {
        let message = format!("failed to read {}: {err}", path.display());
        match selection {
            ConfigFileSelection::Environment => ConfigError::at(CONFIG_FILE_ENV, message),
            ConfigFileSelection::Other => ConfigError::global(message),
        }
    })?;
    let raw: toml::Value = toml::from_str(&text).map_err(|err| syntax_error(path, &text, &err))?;
    if raw
        .get("metrics")
        .and_then(|metrics| metrics.get("exporter"))
        .is_some()
    {
        return Err(ConfigError::at(
            "metrics.exporter",
            "removed; Prometheus is the supported format, use metrics.enabled to enable or disable reporting",
        ));
    }
    let mut file: RawFileStartupConfig = raw
        .try_into()
        .map_err(|err| ConfigError::global(format!("failed to parse {}: {err}", path.display())))?;
    let app = app_table(file.app.take(), path)?;
    Ok((file, app))
}

fn syntax_error(path: &Path, text: &str, error: &toml::de::Error) -> ConfigError {
    let message = error
        .message()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("; ");
    match error.span() {
        Some(span) => {
            let mut start = span.start.min(text.len());
            while !text.is_char_boundary(start) {
                start -= 1;
            }
            let before = &text[..start];
            let line = before.matches('\n').count() + 1;
            let column = before
                .rsplit_once('\n')
                .map_or(before, |(_, tail)| tail)
                .chars()
                .count()
                + 1;
            ConfigError::global(format!(
                "failed to parse {}:{line}:{column}: {message}",
                path.display()
            ))
        }
        None => ConfigError::global(format!("failed to parse {}: {message}", path.display())),
    }
}

pub(crate) const CONFIG_FILE_ENV: &str = "OBZENFLOW_CONFIG";

fn select_config_file(
    cli: Option<PathBuf>,
    env: Option<OsString>,
    builder: Option<PathBuf>,
    enable_autodiscovery: bool,
) -> Result<(Option<PathBuf>, ConfigFileSelection), ConfigError> {
    if let Some(path) = cli {
        return Ok((Some(path), ConfigFileSelection::Other));
    }
    if let Some(value) = env {
        if value.is_empty() {
            return Err(ConfigError::at(
                CONFIG_FILE_ENV,
                "is set but empty; name a config file or unset it",
            ));
        }
        return Ok((Some(PathBuf::from(value)), ConfigFileSelection::Environment));
    }
    Ok((
        builder.or_else(|| autodiscover_config(enable_autodiscovery)),
        ConfigFileSelection::Other,
    ))
}

fn validate_replay(replay: &ResolvedReplayConfig) -> Result<(), ConfigError> {
    let key = match replay.verb {
        ReplayVerb::Replay => "archive.replay_from",
        ReplayVerb::Resume => "archive.resume_from",
        ReplayVerb::Rebuild => "--rebuild-from",
    };
    if !replay.from.is_dir() {
        return Err(ConfigError::at(
            key,
            format!("must be a directory: {}", replay.from.display()),
        ));
    }

    let manifest_path = replay.from.join(RUN_MANIFEST_FILENAME);
    if !manifest_path.exists() {
        return Err(ConfigError::at(
            key,
            format!("path does not contain {RUN_MANIFEST_FILENAME}"),
        ));
    }

    Ok(())
}

/// FLOWIP-114d: studio-relevant CLI and file inputs, captured before
/// `resolve()` partially moves `self` and `file`.
#[cfg(feature = "studio-registration")]
struct StudioResolveInputs {
    cli_enabled: bool,
    cli_phonebook_url: Option<String>,
    cli_job_id: Option<String>,
    cli_advertise_url: Option<String>,
    file: RawFileStudioConfig,
}

/// FLOWIP-114d: resolve and cross-validate the `[studio]` block. Returns
/// None when registration is disabled; every error names its field.
#[cfg(feature = "studio-registration")]
fn resolve_studio(
    inputs: StudioResolveInputs,
    server: &ResolvedServerConfig,
) -> Result<Option<ResolvedStudioConfig>, ConfigError> {
    let enabled = resolve_positive_flag(
        inputs.cli_enabled,
        inputs.file.enabled,
        parse_env_bool("OBZENFLOW_STUDIO_ENABLED", "studio.enabled")?,
        false,
    );
    if !enabled {
        return Ok(None);
    }
    if !server.enabled {
        return Err(ConfigError::at(
            "studio.enabled",
            "requires server.enabled = true; registration is meaningless without the control plane",
        ));
    }
    // FLOWIP-114d Gap 25: the Studio browser attaches to each runtime directly.
    // It has no access to the server-side secret, and native EventSource cannot
    // carry an API key or HMAC signature at all, so a runtime enabling both
    // Studio and control-plane auth would 401 every topology, SSE, metrics, and
    // control request while still appearing selectable. Fail loud; the
    // authenticating proxy is FLOWIP-114u's boundary.
    if matches!(
        server.control_plane_auth,
        Some(AuthPolicy::ApiKey { .. } | AuthPolicy::HmacSha256 { .. })
    ) {
        return Err(ConfigError::at(
            "studio.enabled",
            "cannot be combined with server.control_plane_auth: the Studio browser \
             attaches to each runtime directly and native EventSource cannot carry an \
             API key or HMAC signature, so every request would return 401. Use a \
             loopback bind without control-plane auth (FLOWIP-093e permits this), or \
             wait for the authenticating proxy tracked in FLOWIP-114u",
        ));
    }
    let phonebook_url = resolve_optional(
        inputs.cli_phonebook_url,
        inputs.file.phonebook_url,
        parse_env_string("OBZENFLOW_STUDIO_PHONEBOOK_URL", "studio.phonebook_url")?,
    )
    .ok_or_else(|| {
        ConfigError::at(
            "studio.phonebook_url",
            "required when studio.enabled = true",
        )
    })?;
    let job_id = resolve_optional(
        inputs.cli_job_id,
        inputs.file.job_id,
        parse_env_string("OBZENFLOW_STUDIO_JOB_ID", "studio.job_id")?,
    )
    .ok_or_else(|| ConfigError::at("studio.job_id", "required when studio.enabled = true"))?;
    let advertise_url = resolve_optional(
        inputs.cli_advertise_url,
        inputs.file.advertise_url,
        parse_env_string("OBZENFLOW_STUDIO_ADVERTISE_URL", "studio.advertise_url")?,
    )
    .ok_or_else(|| {
        ConfigError::at(
            "studio.advertise_url",
            "required when studio.enabled = true",
        )
    })?;
    // FLOWIP-114d Gap 26: loopback-only v1. The advertised URL must resolve to
    // a host the browser reaches on this machine; a 0.0.0.0 bind, a LAN address,
    // or a public host is refused here (non-loopback Studio is FLOWIP-114u).
    if !is_loopback_url(&advertise_url) {
        return Err(ConfigError::at(
            "studio.advertise_url",
            format!(
                "must advertise a loopback host the browser reaches on this machine \
                 (127.0.0.0/8, ::1, or localhost); got {advertise_url:?}. A 0.0.0.0 bind or \
                 a non-loopback address is refused in the loopback-only v1; non-loopback \
                 Studio is deferred to FLOWIP-114u"
            ),
        ));
    }
    let lease_ttl_secs = resolve_scalar(
        None,
        parse_non_negative_u64(inputs.file.lease_ttl_secs, "studio.lease_ttl_secs")?,
        parse_env_u64("OBZENFLOW_STUDIO_LEASE_TTL_SECS", "studio.lease_ttl_secs")?,
        15,
    );
    let renew_interval_secs = resolve_scalar(
        None,
        parse_non_negative_u64(
            inputs.file.renew_interval_secs,
            "studio.renew_interval_secs",
        )?,
        parse_env_u64(
            "OBZENFLOW_STUDIO_RENEW_INTERVAL_SECS",
            "studio.renew_interval_secs",
        )?,
        5,
    );
    if renew_interval_secs >= lease_ttl_secs {
        return Err(ConfigError::at(
            "studio.renew_interval_secs",
            format!(
                "must be < studio.lease_ttl_secs ({lease_ttl_secs}), got {renew_interval_secs}"
            ),
        ));
    }

    // The Studio bundle is served from the phonebook origin while this
    // runtime listens on another port, so every browser request here is
    // cross-origin; the CORS posture must admit that origin exactly.
    let phonebook_origin = url_origin(&phonebook_url).ok_or_else(|| {
        ConfigError::at(
            "studio.phonebook_url",
            format!("cannot derive an origin from {phonebook_url:?}"),
        )
    })?;
    match server.cors_mode {
        CorsModeArg::AllowAnyOrigin => {
            return Err(ConfigError::at(
                "server.cors.mode",
                "allow-any-origin lets every web page read this run; use allow-list \
                 containing the phonebook origin",
            ));
        }
        CorsModeArg::AllowList => {
            if !server
                .cors_allow_origin
                .iter()
                .any(|origin| origin == &phonebook_origin)
            {
                return Err(ConfigError::at(
                    "server.cors.allow_origins",
                    format!(
                        "must contain the phonebook origin {phonebook_origin:?} when \
                         studio.enabled = true; 127.0.0.1 and localhost are different \
                         origins, so list both spellings"
                    ),
                ));
            }
        }
        CorsModeArg::SameOrigin => {
            return Err(ConfigError::at(
                "server.cors.mode",
                "same-origin blocks the Studio browser (served from the phonebook \
                 origin); use allow-list containing the phonebook origin",
            ));
        }
    }

    Ok(Some(ResolvedStudioConfig {
        phonebook_url,
        job_id,
        advertise_url,
        lease_ttl_secs,
        renew_interval_secs,
    }))
}

fn parse_startup_mode(value: Option<&str>, path: &str) -> Result<Option<StartupMode>, ConfigError> {
    match value.map(normalise_enum_token) {
        None => Ok(None),
        Some(value) if value == "auto" => Ok(Some(StartupMode::Auto)),
        Some(value) if value == "manual" => Ok(Some(StartupMode::Manual)),
        Some(value) => Err(ConfigError::at(
            path,
            format!("unknown value {value:?}; expected one of auto, manual"),
        )),
    }
}

fn parse_env_startup_mode() -> Result<Option<StartupMode>, ConfigError> {
    let value = env_var::<String>("OBZENFLOW_STARTUP_MODE")
        .map_err(|err| ConfigError::at("server.startup_mode", err.to_string()))?;
    parse_startup_mode(value.as_deref(), "server.startup_mode")
}

fn parse_cors_mode(value: Option<&str>, path: &str) -> Result<Option<CorsModeArg>, ConfigError> {
    match value.map(normalise_enum_token) {
        None => Ok(None),
        Some(value) if value == "allow-any-origin" => Ok(Some(CorsModeArg::AllowAnyOrigin)),
        Some(value) if value == "allow-list" => Ok(Some(CorsModeArg::AllowList)),
        Some(value) if value == "same-origin" => Ok(Some(CorsModeArg::SameOrigin)),
        Some(value) => Err(ConfigError::at(
            path,
            format!(
                "unknown value {value:?}; expected one of allow-any-origin, allow-list, same-origin"
            ),
        )),
    }
}

fn parse_control_plane_auth_mode(
    value: Option<&str>,
    path: &str,
) -> Result<Option<ControlPlaneAuthModeArg>, ConfigError> {
    match value.map(normalise_enum_token) {
        None => Ok(None),
        Some(value) if value == "api-key" => Ok(Some(ControlPlaneAuthModeArg::ApiKey)),
        Some(value) if value == "hmac-sha256" => Ok(Some(ControlPlaneAuthModeArg::HmacSha256)),
        Some(value) => Err(ConfigError::at(
            path,
            format!("unknown value {value:?}; expected one of api_key, hmac_sha256"),
        )),
    }
}

fn admit_metrics_reporting(
    studio: bool,
    server: &ResolvedServerConfig,
    metrics: &ResolvedMetricsConfig,
) -> Result<(), ConfigError> {
    if studio {
        if !cfg!(feature = "studio-registration") {
            return Err(ConfigError::at(
                "studio.enabled",
                "requires the compiled studio capability",
            ));
        }
        if !server.enabled {
            return Err(ConfigError::at(
                "server.enabled",
                "Studio requires true; remove the explicit disable or disable Studio",
            ));
        }
        if !metrics.enabled {
            return Err(ConfigError::at(
                "metrics.enabled",
                "Studio requires true; remove the explicit disable or disable Studio",
            ));
        }
    }
    if server.enabled && !cfg!(feature = "warp-server") {
        return Err(ConfigError::at(
            "server.enabled",
            "requires the compiled web-host capability",
        ));
    }
    if metrics.enabled && !cfg!(feature = "prometheus") {
        return Err(ConfigError::at(
            "metrics.enabled",
            "requires the compiled prometheus capability",
        ));
    }
    if metrics.enabled && !server.enabled {
        return Err(ConfigError::at(
            "server.enabled",
            "enabled Prometheus reporting requires true and the web-host capability",
        ));
    }
    tracing::debug!(
        studio,
        host_enabled = server.enabled,
        metrics_enabled = metrics.enabled,
        "Prometheus reporting configuration admitted"
    );
    Ok(())
}

fn parse_non_negative_u64(value: Option<i64>, path: &str) -> Result<Option<u64>, ConfigError> {
    match value {
        None => Ok(None),
        Some(value) if value >= 0 => Ok(Some(value as u64)),
        Some(value) => Err(ConfigError::at(path, format!("must be >= 0, got {value}"))),
    }
}

#[cfg(feature = "warp-server")]
fn parse_non_negative_usize(value: Option<i64>, path: &str) -> Result<Option<usize>, ConfigError> {
    match value {
        None => Ok(None),
        Some(value) if value >= 0 => Ok(Some(value as usize)),
        Some(value) => Err(ConfigError::at(path, format!("must be >= 0, got {value}"))),
    }
}

#[cfg(feature = "warp-server")]
fn parse_port(value: Option<i64>, path: &str) -> Result<Option<u16>, ConfigError> {
    match value {
        None => Ok(None),
        Some(value) if (1..=u16::MAX as i64).contains(&value) => Ok(Some(value as u16)),
        Some(value) => Err(ConfigError::at(
            path,
            format!("must be in the range 1..=65535, got {value}"),
        )),
    }
}

fn parse_env_u64(key: &str, path: &str) -> Result<Option<u64>, ConfigError> {
    env_var::<u64>(key).map_err(|err| ConfigError::at(path, err.to_string()))
}

fn parse_env_bool(key: &str, path: &str) -> Result<Option<bool>, ConfigError> {
    env_bool(key).map_err(|err| ConfigError::at(path, err.to_string()))
}

fn parse_env_path(key: &str, path: &str) -> Result<Option<PathBuf>, ConfigError> {
    env_var::<String>(key)
        .map(|value| value.map(PathBuf::from))
        .map_err(|err| ConfigError::at(path, err.to_string()))
}

#[cfg(feature = "studio-registration")]
fn parse_env_string(key: &str, path: &str) -> Result<Option<String>, ConfigError> {
    env_var::<String>(key).map_err(|err| ConfigError::at(path, err.to_string()))
}

fn parse_on_terminal(
    value: Option<&str>,
    path: &str,
) -> Result<Option<OnTerminalArg>, ConfigError> {
    match value.map(normalise_enum_token) {
        None => Ok(None),
        Some(value) if value == "exit" => Ok(Some(OnTerminalArg::Exit)),
        Some(value) if value == "park" => Ok(Some(OnTerminalArg::Park)),
        Some(value) => Err(ConfigError::at(
            path,
            format!("unknown value {value:?}; expected one of exit, park"),
        )),
    }
}

fn parse_env_on_terminal() -> Result<Option<OnTerminalArg>, ConfigError> {
    let value = env_var::<String>("OBZENFLOW_SERVER_ON_TERMINAL")
        .map_err(|err| ConfigError::at("server.on_terminal", err.to_string()))?;
    parse_on_terminal(value.as_deref(), "server.on_terminal")
}

/// Derive scheme://authority from a URL string; the phonebook-origin CORS
/// check compares origins exactly (spellings are distinct origins).
#[cfg(feature = "studio-registration")]
fn url_origin(url: &str) -> Option<String> {
    let scheme_end = url.find("://")?;
    let rest = &url[scheme_end + 3..];
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.is_empty() {
        return None;
    }
    Some(format!("{}://{authority}", &url[..scheme_end]))
}

/// True when the URL's host is a loopback address (127.0.0.0/8 or ::1) or
/// `localhost`. Keeps Studio's advertised runtime URL reachable only on this
/// machine in the loopback-only v1 (FLOWIP-093e posture). A URL that fails to
/// parse, or has no host, is treated as non-loopback (fail closed).
#[cfg(feature = "studio-registration")]
fn is_loopback_url(url: &str) -> bool {
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    match parsed.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn resolve_scalar<T: Clone>(cli: Option<T>, file: Option<T>, env: Option<T>, default: T) -> T {
    cli.or(file).or(env).unwrap_or(default)
}

fn resolve_optional<T>(cli: Option<T>, file: Option<T>, env: Option<T>) -> Option<T> {
    cli.or(file).or(env)
}

fn resolve_positive_flag(
    cli_present: bool,
    file: Option<bool>,
    env: Option<bool>,
    default: bool,
) -> bool {
    if cli_present {
        true
    } else {
        file.or(env).unwrap_or(default)
    }
}

fn normalise_enum_token(value: &str) -> String {
    value.trim().to_ascii_lowercase().replace('_', "-")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::test_support::{env_lock, EnvGuard};
    use std::fs;

    #[test]
    fn console_cli_file_and_builder_enablement_preserve_explicit_false() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&["TOKIO_CONSOLE_BIND"]);
        guard.remove("TOKIO_CONSOLE_BIND");
        for (file, args, expected) in [
            ("", vec![], false),
            ("", vec!["--tokio-console"], true),
            ("[diagnostics.tokio_console]\nenabled = true", vec![], true),
            (
                "[diagnostics.tokio_console]\nenabled = true",
                vec!["--tokio-console=false"],
                false,
            ),
            (
                "[diagnostics.tokio_console]\nenabled = false",
                vec!["--tokio-console"],
                true,
            ),
        ] {
            let resolved = resolve_studio_file(file, &args).unwrap();
            assert_eq!(resolved.tokio_console.enabled, expected, "{file} {args:?}");
        }
        for cli in [None, Some(false), Some(true)] {
            for file in [None, Some(false), Some(true)] {
                for builder in [false, true] {
                    let resolved = resolve_console(ConsoleResolveInputs {
                        cli_enabled: cli,
                        #[cfg(feature = "tokio-console")]
                        cli_bind: None,
                        file: RawFileConsoleConfig {
                            enabled: file,
                            bind: None,
                        },
                        defaults: ConsoleDefaults {
                            enabled: builder,
                            #[cfg(feature = "tokio-console")]
                            bind: None,
                        },
                    })
                    .unwrap();
                    assert_eq!(resolved.enabled, cli.or(file).unwrap_or(builder));
                }
            }
        }
        assert!(FlowConfig::try_parse_from(["test", "--tokio-console=maybe"]).is_err());
    }

    #[test]
    fn console_bind_flag_is_accepted_in_every_build() {
        let _lock = env_lock();
        let resolved =
            resolve_studio_file("", &["--tokio-console-bind", "127.0.0.1:6672"]).unwrap();
        assert!(!resolved.tokio_console.enabled);
    }

    #[cfg(feature = "tokio-console")]
    #[test]
    fn console_bind_has_one_resolution_authority() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&["TOKIO_CONSOLE_BIND"]);
        guard.set("TOKIO_CONSOLE_BIND", "invalid lower-precedence address");
        let file = "[diagnostics.tokio_console]\nenabled = true\nbind = '127.0.0.1:6671'";
        assert_eq!(
            resolve_studio_file(file, &[])
                .unwrap()
                .tokio_console
                .bind
                .port(),
            6671
        );
        assert_eq!(
            resolve_studio_file(file, &["--tokio-console-bind", "127.0.0.1:6672"])
                .unwrap()
                .tokio_console
                .bind
                .port(),
            6672
        );
        let error = resolve_studio_file("", &["--tokio-console"]).unwrap_err();
        assert!(error.to_string().contains("diagnostics.tokio_console.bind"));
        assert!(
            !resolve_studio_file(file, &["--tokio-console=false"])
                .unwrap()
                .tokio_console
                .enabled
        );
        guard.set("TOKIO_CONSOLE_BIND", "127.0.0.1:6673");
        let defaults = || ConsoleDefaults {
            enabled: true,
            bind: Some("127.0.0.1:6674".into()),
        };
        assert_eq!(
            resolve_console(ConsoleResolveInputs {
                cli_enabled: None,
                cli_bind: None,
                file: RawFileConsoleConfig::default(),
                defaults: defaults(),
            })
            .unwrap()
            .bind
            .port(),
            6673
        );
        guard.remove("TOKIO_CONSOLE_BIND");
        assert_eq!(
            resolve_console(ConsoleResolveInputs {
                cli_enabled: None,
                cli_bind: None,
                file: RawFileConsoleConfig::default(),
                defaults: defaults(),
            })
            .unwrap()
            .bind
            .port(),
            6674
        );
        assert_eq!(
            resolve_studio_file("", &["--tokio-console"])
                .unwrap()
                .tokio_console
                .bind
                .port(),
            6669
        );
        for bad in ["not a socket", "127.0.0.1:65536"] {
            let error = resolve_studio_file("", &["--tokio-console", "--tokio-console-bind", bad])
                .unwrap_err();
            assert!(error.to_string().contains("diagnostics.tokio_console.bind"));
        }
    }

    #[test]
    fn console_file_rejects_unknown_fields() {
        for file in [
            "[diagnostics.tokio_console]\nenable = true",
            "[diagnostics]\nconsole = true",
        ] {
            assert!(toml::from_str::<RawFileStartupConfig>(file).is_err());
        }
    }

    #[test]
    fn metrics_reporting_admission_matrix_in_both_startup_modes() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&[
            "OBZENFLOW_METRICS_ENABLED",
            "OBZENFLOW_METRICS_EXPORTER",
            "OBZENFLOW_STUDIO_ENABLED",
        ]);
        guard.remove("OBZENFLOW_METRICS_ENABLED");
        guard.remove("OBZENFLOW_METRICS_EXPORTER");
        guard.remove("OBZENFLOW_STUDIO_ENABLED");
        for startup in ["auto", "manual"] {
            for host in [false, true] {
                for enabled in [false, true] {
                    let contents = format!(
                        "[server]\nenabled = {host}\nstartup_mode = \"{startup}\"\n\
                         [metrics]\nenabled = {enabled}\n"
                    );
                    let result = resolve_studio_file(&contents, &[]);
                    let supported = (!host || cfg!(feature = "warp-server"))
                        && (!enabled || (host && cfg!(feature = "prometheus")));
                    assert_eq!(result.is_ok(), supported, "{contents}: {result:?}");
                    if let Ok(resolved) = result {
                        assert_eq!(resolved.server.enabled, host);
                        assert_eq!(resolved.metrics.enabled, enabled);
                        #[cfg(feature = "studio-registration")]
                        assert!(resolved.studio.is_none());
                    }
                }
            }
        }
    }

    #[test]
    fn retired_metrics_selectors_are_rejected_even_when_disabled() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&["OBZENFLOW_METRICS_ENABLED", "OBZENFLOW_METRICS_EXPORTER"]);
        for enabled in [false, true] {
            for selector in ["prometheus", "noop", "console", "otlp", ""] {
                guard.remove("OBZENFLOW_METRICS_EXPORTER");
                let contents = format!("[metrics]\nenabled = {enabled}\nexporter = \"{selector}\"");
                let error = resolve_studio_file(&contents, &[]).unwrap_err();
                assert_eq!(error.to_string(),
                    "config error at metrics.exporter: removed; Prometheus is the supported format, use metrics.enabled to enable or disable reporting");

                guard.set(
                    "OBZENFLOW_METRICS_ENABLED",
                    if enabled { "true" } else { "false" },
                );
                guard.set("OBZENFLOW_METRICS_EXPORTER", selector);
                // An explicit file disable must not hide a retired environment selector.
                let error = resolve_studio_file("[metrics]\nenabled = false", &[]).unwrap_err();
                assert_eq!(error.to_string(),
                    "config error at OBZENFLOW_METRICS_EXPORTER: removed; Prometheus is the supported format, use OBZENFLOW_METRICS_ENABLED to enable or disable reporting");
            }
        }
    }

    #[test]
    fn compiled_capabilities_activate_nothing() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&[
            "OBZENFLOW_METRICS_ENABLED",
            "OBZENFLOW_METRICS_EXPORTER",
            "OBZENFLOW_STUDIO_ENABLED",
        ]);
        guard.remove("OBZENFLOW_METRICS_ENABLED");
        guard.remove("OBZENFLOW_METRICS_EXPORTER");
        guard.remove("OBZENFLOW_STUDIO_ENABLED");
        for contents in ["", "[metrics]", "[metrics]\nenabled = false"] {
            let resolved = resolve_studio_file(contents, &[]).unwrap();
            assert!(!resolved.server.enabled);
            assert!(!resolved.metrics.enabled);
            #[cfg(feature = "studio-registration")]
            assert!(resolved.studio.is_none());
        }
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_rejects_explicit_reporting_conflicts_and_preserves_precedence() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&["OBZENFLOW_METRICS_ENABLED", "OBZENFLOW_METRICS_EXPORTER"]);
        guard.remove("OBZENFLOW_METRICS_EXPORTER");
        let contents = format!("{}\n[metrics]\nenabled = false\n", studio_config_toml());
        assert!(resolve_studio_file(&contents, &[])
            .unwrap_err()
            .to_string()
            .contains("metrics.enabled"));
        guard.set("OBZENFLOW_METRICS_ENABLED", "false");
        assert!(resolve_studio_file(studio_config_toml(), &[])
            .unwrap_err()
            .to_string()
            .contains("metrics.enabled"));
        let explicit = format!("{}\n[metrics]\nenabled = true", studio_config_toml());
        assert!(resolve_studio_file(&explicit, &[]).unwrap().metrics.enabled);
    }

    #[cfg(not(feature = "studio-registration"))]
    #[test]
    fn studio_without_compiled_capability_fails_at_admission() {
        let _lock = env_lock();
        let error = resolve_studio_file("[studio]\nenabled = true", &[]).unwrap_err();
        assert!(error.to_string().contains("compiled studio capability"));
    }

    #[test]
    fn cli_overrides_file_and_env() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&["OBZENFLOW_METRICS_ENABLED"]);
        guard.set("OBZENFLOW_METRICS_ENABLED", "false");

        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            r#"
[server]
enabled = false

[metrics]
enabled = false
"#,
        )
        .unwrap();

        let cli = FlowConfig::try_parse_from([
            "obzenflow",
            "--config",
            config_path.to_str().unwrap(),
            "--server",
        ])
        .unwrap();

        let result = cli.resolve(None, true);
        if cfg!(feature = "warp-server") {
            let resolved = result.unwrap();
            assert!(resolved.server.enabled);
            assert!(!resolved.metrics.enabled);
        } else {
            assert!(result.unwrap_err().to_string().contains("web-host"));
        }
    }

    /// FLOWIP-114d: a studio-enabled config file whose CORS allow-list carries
    /// the phonebook origin; the baseline every studio test perturbs.
    #[cfg(feature = "studio-registration")]
    fn studio_config_toml() -> &'static str {
        r#"
[server]
port = 9090

[server.cors]
mode = "allow-list"
allow_origins = ["http://127.0.0.1:7010"]

[studio]
enabled = true
phonebook_url = "http://127.0.0.1:7010"
job_id = "demo_job"
advertise_url = "http://127.0.0.1:9090"
"#
    }

    fn resolve_studio_file(
        contents: &str,
        extra_args: &[&str],
    ) -> Result<ResolvedStartupConfig, ConfigError> {
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(&config_path, contents).unwrap();
        let mut args = vec!["obzenflow", "--config", config_path.to_str().unwrap()];
        args.extend_from_slice(extra_args);
        FlowConfig::try_parse_from(args)
            .unwrap()
            .resolve(None, true)
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_resolves_with_defaults() {
        let _lock = env_lock();
        let resolved = resolve_studio_file(studio_config_toml(), &[]).unwrap();
        assert!(resolved.server.enabled);
        assert!(resolved.metrics.enabled);
        let studio = resolved.studio.expect("studio enabled");
        assert_eq!(studio.job_id, "demo_job");
        assert_eq!(studio.lease_ttl_secs, 15);
        assert_eq!(studio.renew_interval_secs, 5);
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_cli_overrides_file() {
        let _lock = env_lock();
        let resolved =
            resolve_studio_file(studio_config_toml(), &["--studio-job-id", "cli_job"]).unwrap();
        assert_eq!(resolved.studio.expect("studio enabled").job_id, "cli_job");
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_env_below_file() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&["OBZENFLOW_STUDIO_JOB_ID"]);
        guard.set("OBZENFLOW_STUDIO_JOB_ID", "env_job");
        let resolved = resolve_studio_file(studio_config_toml(), &[]).unwrap();
        // The file carries demo_job; env sits below the file tier.
        assert_eq!(resolved.studio.expect("studio enabled").job_id, "demo_job");
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_env_fills_when_file_omits() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&["OBZENFLOW_STUDIO_JOB_ID"]);
        guard.set("OBZENFLOW_STUDIO_JOB_ID", "env_job");
        let contents = studio_config_toml().replace("job_id = \"demo_job\"\n", "");
        let resolved = resolve_studio_file(&contents, &[]).unwrap();
        assert_eq!(resolved.studio.expect("studio enabled").job_id, "env_job");
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_requireds_fail_naming_the_field() {
        let _lock = env_lock();
        for (field, needle) in [
            ("phonebook_url", "studio.phonebook_url"),
            ("job_id", "studio.job_id"),
            ("advertise_url", "studio.advertise_url"),
        ] {
            let contents = studio_config_toml()
                .lines()
                .filter(|line| !line.starts_with(field))
                .collect::<Vec<_>>()
                .join("\n");
            let error = resolve_studio_file(&contents, &[]).unwrap_err();
            assert!(
                error.to_string().contains(needle),
                "missing {field} must name {needle}, got: {error}"
            );
        }
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_disabled_ignores_other_fields() {
        let _lock = env_lock();
        let contents = studio_config_toml().replace(
            "enabled = true\nphonebook_url",
            "enabled = false\nphonebook_url",
        );
        let resolved = resolve_studio_file(&contents, &[]).unwrap();
        #[cfg(feature = "studio-registration")]
        assert!(resolved.studio.is_none());
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_requires_server_enabled() {
        let _lock = env_lock();
        let contents = studio_config_toml().replace("[server]", "[server]\nenabled = false");
        let error = resolve_studio_file(&contents, &[]).unwrap_err();
        assert!(error.to_string().contains("server.enabled"));
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_rejects_zeros_advertise_bind() {
        let _lock = env_lock();
        let contents = studio_config_toml().replace("http://127.0.0.1:9090", "http://0.0.0.0:9090");
        let error = resolve_studio_file(&contents, &[]).unwrap_err();
        assert!(error.to_string().contains("studio.advertise_url"));
    }

    // FLOWIP-114d Gap 26: a non-loopback advertised host is refused in v1.
    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_rejects_non_loopback_advertise() {
        let _lock = env_lock();
        let contents =
            studio_config_toml().replace("http://127.0.0.1:9090", "http://192.168.1.20:9090");
        let error = resolve_studio_file(&contents, &[]).unwrap_err().to_string();
        assert!(error.contains("studio.advertise_url"), "got: {error}");
        assert!(error.contains("114u"), "got: {error}");
    }

    // FLOWIP-114d Gap 26: localhost is a loopback host and is accepted.
    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_accepts_localhost_advertise() {
        let _lock = env_lock();
        let contents = studio_config_toml().replace(
            "advertise_url = \"http://127.0.0.1:9090\"",
            "advertise_url = \"http://localhost:9090\"",
        );
        let resolved = resolve_studio_file(&contents, &[]).unwrap();
        assert_eq!(
            resolved.studio.expect("studio enabled").advertise_url,
            "http://localhost:9090"
        );
    }

    // FLOWIP-114d Gap 25: Studio and control-plane auth cannot compose in v1,
    // because the browser cannot authenticate directly. Fail loud, name 114u.
    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_rejects_control_plane_auth() {
        let _lock = env_lock();
        let contents = format!(
            "{}\n[server.control_plane_auth]\nmode = \"api-key\"\nvalue_env = \"OBZENFLOW_STUDIO_TEST_KEY\"\n",
            studio_config_toml()
        );
        let error = resolve_studio_file(&contents, &[]).unwrap_err().to_string();
        assert!(error.contains("studio.enabled"), "got: {error}");
        assert!(error.contains("control_plane_auth"), "got: {error}");
        assert!(error.contains("114u"), "got: {error}");
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_rejects_renew_not_below_ttl() {
        let _lock = env_lock();
        let contents = format!(
            "{}lease_ttl_secs = 5\nrenew_interval_secs = 5\n",
            studio_config_toml()
        );
        let error = resolve_studio_file(&contents, &[]).unwrap_err();
        assert!(error.to_string().contains("studio.renew_interval_secs"));
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_cors_must_admit_phonebook_origin() {
        let _lock = env_lock();
        // Allow-list missing the phonebook origin: error suggests both spellings.
        let contents = studio_config_toml().replace(
            "allow_origins = [\"http://127.0.0.1:7010\"]",
            "allow_origins = [\"http://localhost:7010\"]",
        );
        let error = resolve_studio_file(&contents, &[]).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("server.cors.allow_origins"), "{message}");
        assert!(message.contains("both spellings"), "{message}");

        // same-origin blocks the Studio browser outright.
        let contents = studio_config_toml()
            .replace("mode = \"allow-list\"", "mode = \"same-origin\"")
            .replace("allow_origins = [\"http://127.0.0.1:7010\"]\n", "");
        let error = resolve_studio_file(&contents, &[]).unwrap_err();
        assert!(error.to_string().contains("server.cors.mode"));
    }

    #[cfg(feature = "studio-registration")]
    #[test]
    fn studio_cors_any_origin_refused() {
        let _lock = env_lock();
        let contents = studio_config_toml()
            .replace("mode = \"allow-list\"", "mode = \"allow-any-origin\"")
            .replace("allow_origins = [\"http://127.0.0.1:7010\"]\n", "");
        let error = resolve_studio_file(&contents, &[]).unwrap_err();
        assert_eq!(
            error.to_string(),
            "config error at server.cors.mode: allow-any-origin lets every web page read this \
             run; use allow-list containing the phonebook origin"
        );
    }

    #[test]
    fn on_terminal_resolves_exit_default_and_park() {
        let _lock = env_lock();
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(&config_path, "[server]\nenabled = false\n").unwrap();
        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--config", config_path.to_str().unwrap()])
                .unwrap();
        assert_eq!(
            cli.resolve(None, true).unwrap().server.on_terminal,
            OnTerminalArg::Exit
        );

        fs::write(
            &config_path,
            "[server]\nenabled = false\non_terminal = \"park\"\n",
        )
        .unwrap();
        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--config", config_path.to_str().unwrap()])
                .unwrap();
        assert_eq!(
            cli.resolve(None, true).unwrap().server.on_terminal,
            OnTerminalArg::Park
        );

        // CLI outranks the file.
        let cli = FlowConfig::try_parse_from([
            "obzenflow",
            "--config",
            config_path.to_str().unwrap(),
            "--server-on-terminal",
            "exit",
        ])
        .unwrap();
        assert_eq!(
            cli.resolve(None, true).unwrap().server.on_terminal,
            OnTerminalArg::Exit
        );
    }

    #[test]
    fn url_origin_derivation() {
        #[cfg(feature = "studio-registration")]
        {
            assert_eq!(
                url_origin("http://127.0.0.1:7010").as_deref(),
                Some("http://127.0.0.1:7010")
            );
            assert_eq!(
                url_origin("http://localhost:7010/registry/").as_deref(),
                Some("http://localhost:7010")
            );
            assert_eq!(url_origin("not-a-url"), None);
        }
    }

    #[test]
    fn autodiscovery_obeys_enable_flag() {
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            r#"
[server]
enabled = false
port = 9876
"#,
        )
        .unwrap();

        let cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(tempdir.path()).unwrap();

        let cli = FlowConfig::try_parse_from(["obzenflow"]).unwrap();
        #[cfg(feature = "warp-server")]
        assert_eq!(cli.clone().resolve(None, true).unwrap().server.port, 9876);
        #[cfg(feature = "warp-server")]
        assert_eq!(cli.resolve(None, false).unwrap().server.port, 9090);
        #[cfg(not(feature = "warp-server"))]
        assert!(cli.resolve(None, true).is_ok());

        std::env::set_current_dir(cwd).unwrap();
    }

    #[test]
    fn replay_validation_reports_config_path() {
        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--replay-from", "/tmp/missing"]).unwrap();
        let err = cli.resolve(None, false).unwrap_err();
        assert_eq!(
            err.to_string(),
            "config error at archive.replay_from: must be a directory: /tmp/missing"
        );
    }

    /// A directory that passes `validate_replay`: exists and holds a manifest.
    fn fake_archive_dir(tempdir: &tempfile::TempDir, name: &str) -> PathBuf {
        let archive = tempdir.path().join(name);
        fs::create_dir(&archive).unwrap();
        fs::write(archive.join(RUN_MANIFEST_FILENAME), "{}").unwrap();
        archive
    }

    #[test]
    fn resume_from_resolves_to_the_resume_verb() {
        let tempdir = tempfile::tempdir().unwrap();
        let archive = fake_archive_dir(&tempdir, "archive");

        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--resume-from", archive.to_str().unwrap()])
                .unwrap();
        let resolved = cli.resolve(None, false).unwrap();
        let replay = resolved.replay.expect("resume resolves a replay config");
        assert_eq!(replay.verb, ReplayVerb::Resume);
        assert_eq!(replay.from, archive);
        assert!(!replay.verify);
    }

    #[test]
    fn replay_from_keeps_the_replay_verb() {
        let tempdir = tempfile::tempdir().unwrap();
        let archive = fake_archive_dir(&tempdir, "archive");

        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--replay-from", archive.to_str().unwrap()])
                .unwrap();
        let resolved = cli.resolve(None, false).unwrap();
        let replay = resolved.replay.expect("replay resolves a replay config");
        assert_eq!(replay.verb, ReplayVerb::Replay);
        assert_eq!(replay.from, archive);
    }

    #[test]
    fn stage_without_rebuild_from_fails() {
        let error = FlowConfig::try_parse_from(["obzenflow", "--stage", "case_register"])
            .unwrap_err()
            .to_string();
        assert!(error.contains("--rebuild-from <REBUILD_FROM>"), "{error}");
    }

    #[test]
    fn rebuild_from_without_stage_fails() {
        let error = FlowConfig::try_parse_from(["obzenflow", "--rebuild-from", "/tmp/recorded"])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("the following required arguments were not provided")
                && error.contains("--stage <STAGE>"),
            "{error}"
        );
        let cli = FlowConfig::try_parse_from([
            "obzenflow",
            "--rebuild-from",
            "/tmp/recorded",
            "--stage",
            "case_register",
            "--stage",
            "unopened_alerts",
        ])
        .unwrap();
        assert_eq!(cli.stage, ["case_register", "unopened_alerts"]);
    }

    #[test]
    fn rebuild_from_config_key_refused() {
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            r#"
[archive]
rebuild_from = "/tmp/recorded"
"#,
        )
        .unwrap();
        let cli = FlowConfig::try_parse_from(["obzenflow"]).unwrap();
        let error = cli
            .resolve(Some(config_path), false)
            .unwrap_err()
            .to_string();
        assert!(error.contains("rebuild_from"), "{error}");
    }

    #[test]
    fn replay_from_and_resume_from_conflict_at_the_cli() {
        let err = FlowConfig::try_parse_from([
            "obzenflow",
            "--replay-from",
            "/tmp/a",
            "--resume-from",
            "/tmp/b",
        ])
        .unwrap_err();
        assert!(
            err.to_string().contains("cannot be used with"),
            "clap must reject the verb pair: {err}"
        );
    }

    #[test]
    fn file_resume_from_conflicts_with_cli_replay_from_at_resolve() {
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            r#"
[archive]
resume_from = "/tmp/recorded"
"#,
        )
        .unwrap();

        let cli = FlowConfig::try_parse_from([
            "obzenflow",
            "--config",
            config_path.to_str().unwrap(),
            "--replay-from",
            "/tmp/other",
        ])
        .unwrap();
        let err = cli.resolve(None, false).unwrap_err();
        assert_eq!(
            err.to_string(),
            "config error at archive.resume_from: Set only one of archive.resume_from and \
             archive.replay_from."
        );
    }

    #[test]
    fn verify_with_resume_from_errors_at_resolve() {
        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--resume-from", "/tmp/recorded", "--verify"])
                .unwrap();
        let err = cli.resolve(None, false).unwrap_err();
        assert_eq!(
            err.to_string(),
            "config error at archive.verify: It needs archive.replay_from. A resume continues \
             with live work, so verification cannot compare it as a bounded replay."
        );
    }

    #[test]
    fn replay_table_in_file_refused() {
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(&config_path, "[replay]\nfrom = \"/tmp/recorded\"\n").unwrap();
        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--config", config_path.to_str().unwrap()])
                .unwrap();
        let rendered = cli.resolve(None, false).unwrap_err().to_string();
        assert!(
            rendered.contains(
                "unknown field `replay`, expected one of `diagnostics`, `server`, `runtime`, \
                 `metrics`, `archive`, `contracts`, `journal`, `middleware`, `ai`, `studio`, \
                 `app`"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn replay_from_in_archive_table_selects_replay() {
        let tempdir = tempfile::tempdir().unwrap();
        let archive = fake_archive_dir(&tempdir, "archive");
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            format!("[archive]\nreplay_from = \"{}\"\n", archive.display()),
        )
        .unwrap();
        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--config", config_path.to_str().unwrap()])
                .unwrap();
        let replay = cli
            .resolve(None, false)
            .unwrap()
            .replay
            .expect("the file selects a replay");
        assert_eq!(replay.verb, ReplayVerb::Replay);
        assert_eq!(replay.from, archive);
    }

    #[test]
    fn admission_table_in_long_help_renders_once() {
        use clap::CommandFactory;
        let long = FlowConfig::command().render_long_help().to_string();
        assert_eq!(
            long.matches("Archive admission (the flag is --allow-incomplete-archive)")
                .count(),
            1,
            "{long}"
        );
        assert!(long.trim_end().ends_with(ADMISSION_TABLE), "{long}");
        assert_eq!(
            long.matches("See Archive admission below.").count(),
            4,
            "{long}"
        );
        for text in [
            "Replay a recorded run from its archive.",
            "Resume a recorded run from the last fact that it committed. The new run catches up \
             on the archive and executes no effects. Then it continues with live work.",
            "against a recording that ended completed or cancelled.",
            "Verify refuses such a run. Use its output only for inspection. With the flag, \
             ObzenFlow opens a run whose system.log is missing as an interrupted run. A torn \
             final append leaves the committed prefix readable. ObzenFlow refuses damage that a \
             valid frame follows.",
            "The run exits non-zero for every other result. To get an exit code for each \
             verdict, run `obzenflow verify --baseline <archive> --candidate <replay>`.",
        ] {
            assert!(long.contains(text), "missing {text:?} in {long}");
        }

        let short = FlowConfig::command().render_help().to_string();
        assert!(!short.contains("Archive admission"), "{short}");
        for summary in [
            "Replay a recorded run from its archive\n",
            "Resume a recorded run from the last fact that it committed\n",
            "Verify the replay output against the source archive after completion\n",
        ] {
            assert!(short.contains(summary), "missing {summary:?} in {short}");
        }
    }

    #[test]
    fn help_archive_claims_match_decisions() {
        use clap::CommandFactory;
        use obzenflow_core::event::payloads::flow_control_payload::EofKind;
        use obzenflow_core::event::EffectGuarantee;
        use obzenflow_core::journal::archive_actions::{
            decide, ArchiveEvidence, ArchiveOverrides, FailureEvidence, FlowEvidence,
            RebuildPermission, SourceEvidence,
        };
        use obzenflow_core::journal::ArchiveStatus;

        let guarantees = vec![(
            "register".to_string(),
            vec![EffectGuarantee::ExactlyOnceIdempotent],
        )];
        let flow = FlowEvidence {
            guarantees: guarantees.clone(),
            rebuild_permissions: vec![("register".to_string(), RebuildPermission::Allowed)],
            ..FlowEvidence::default()
        };
        let admission_groups = |verb: ReplayVerb| {
            let mut plain = Vec::new();
            let mut flag_only = Vec::new();
            for (word, status) in [
                ("completed", ArchiveStatus::Completed),
                ("cancelled", ArchiveStatus::Cancelled),
                ("interrupted", ArchiveStatus::Unknown),
                ("failed", ArchiveStatus::Failed),
            ] {
                let archive = ArchiveEvidence {
                    status,
                    live_writer: false,
                    sources: vec![SourceEvidence {
                        stage_key: "orders".into(),
                        finite: true,
                        recorded_eof: Some(EofKind::Natural),
                    }],
                    failure: FailureEvidence::Other,
                    sinks: vec!["register".into()],
                    guarantees: guarantees.clone(),
                };
                let stages = match verb {
                    ReplayVerb::Rebuild => vec!["register".to_string()],
                    ReplayVerb::Replay | ReplayVerb::Resume => Vec::new(),
                };
                let admits = |allow_incomplete_archive| {
                    decide(
                        verb,
                        Path::new("R1"),
                        &archive,
                        &flow,
                        ArchiveOverrides {
                            allow_incomplete_archive,
                        },
                        &stages,
                    )
                    .is_ok()
                };
                match (admits(false), admits(true)) {
                    (true, true) => plain.push(word),
                    (false, true) => flag_only.push(word),
                    (false, false) => {}
                    (true, false) => panic!(
                        "{word}: --{}-from R1 --allow-incomplete-archive refused a plain admission",
                        verb.word()
                    ),
                }
            }
            (plain.join(" or "), flag_only.join(" or "))
        };
        let (as_recorded, prefix) = admission_groups(ReplayVerb::Replay);
        let (_, resume_with_flag) = admission_groups(ReplayVerb::Resume);
        assert_eq!(
            resume_with_flag, "",
            "decide admits every resume without the flag"
        );
        let (rebuilt, rebuild_with_flag) = admission_groups(ReplayVerb::Rebuild);
        assert_eq!(
            (rebuilt.as_str(), rebuild_with_flag.as_str()),
            ("completed or cancelled or interrupted or failed", ""),
            "decide admits every rebuild without the flag"
        );
        let replay_detail = format!(
            "A {as_recorded} run replays as recorded. With --allow-incomplete-archive, an \
            {prefix} run replays its recorded prefix."
        );
        let flag_summary = format!("Admit an {prefix} run to --replay-from");
        let mut command = FlowConfig::command();
        let long = command.render_long_help().to_string();
        let short = command.render_help().to_string();
        assert!(
            long.contains(&replay_detail),
            "expected {replay_detail:?} in {long}"
        );
        assert!(
            long.contains(&format!("{flag_summary}.")),
            "expected {flag_summary:?} in {long}"
        );
        assert!(
            short.contains(&format!("{flag_summary}\n")),
            "expected {flag_summary:?} in {short}"
        );
        let rebuild_detail = "A rebuild can read a completed, cancelled, interrupted or failed \
            run, and a run that did not start. Use --allow-incomplete-archive only to open a run \
            whose system.log is missing.";
        assert!(
            long.contains(rebuild_detail),
            "expected {rebuild_detail:?} in {long}"
        );
    }

    #[test]
    fn builder_config_file_is_used_when_cli_has_no_config() {
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            r#"
[server]
enabled = false
port = 9876
"#,
        )
        .unwrap();

        let cli = FlowConfig::try_parse_from(["obzenflow"]).unwrap();
        let resolved = cli.resolve(Some(config_path.clone()), false).unwrap();
        assert!(!resolved.server.enabled);
        #[cfg(feature = "warp-server")]
        assert_eq!(resolved.server.port, 9876);
    }

    #[test]
    fn cli_config_overrides_builder_config_file() {
        let tempdir = tempfile::tempdir().unwrap();
        let builder_path = tempdir.path().join("builder.toml");
        let cli_path = tempdir.path().join("cli.toml");

        fs::write(
            &builder_path,
            r#"
[server]
enabled = false
port = 1111
"#,
        )
        .unwrap();

        fs::write(
            &cli_path,
            r#"
[server]
enabled = false
port = 2222
"#,
        )
        .unwrap();

        let cli = FlowConfig::try_parse_from(["obzenflow", "--config", cli_path.to_str().unwrap()])
            .unwrap();

        let resolved = cli.resolve(Some(builder_path.clone()), true).unwrap();
        assert!(!resolved.server.enabled);
        #[cfg(feature = "warp-server")]
        assert_eq!(resolved.server.port, 2222);
    }

    #[test]
    fn env_layer_applies_when_no_cli_or_file() {
        let _lock = env_lock();
        let guard = EnvGuard::new(&["OBZENFLOW_METRICS_ENABLED", "OBZENFLOW_METRICS_EXPORTER"]);
        guard.set("OBZENFLOW_METRICS_ENABLED", "false");
        guard.remove("OBZENFLOW_METRICS_EXPORTER");

        let cli = FlowConfig::try_parse_from(["obzenflow"]).unwrap();
        let resolved = cli.resolve(None, false).unwrap();
        assert!(!resolved.metrics.enabled);
    }

    #[test]
    fn duplicate_delivery_flag_fails_parse() {
        assert!(
            FlowConfig::try_parse_from(["obzenflow", "--allow-duplicate-sink-delivery"]).is_err()
        );
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            "[archive]\nallow_duplicate_sink_delivery = true\n",
        )
        .unwrap();
        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--config", config_path.to_str().unwrap()])
                .unwrap();
        let rendered = cli.resolve(None, false).unwrap_err().to_string();
        assert!(
            rendered.contains("unknown field `allow_duplicate_sink_delivery`"),
            "{rendered}"
        );
    }

    #[test]
    fn deny_unknown_fields_rejects_unknown_keys_in_file() {
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            r#"
[server]
enabled = true
frobnicate = true
"#,
        )
        .unwrap();

        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--config", config_path.to_str().unwrap()])
                .unwrap();
        let err = cli.resolve(None, false).unwrap_err();
        let rendered = err.to_string();
        assert!(rendered.contains("failed to parse"));
        assert!(rendered.contains("unknown field"));
    }

    #[test]
    fn wrong_type_in_toml_reports_parse_error() {
        let tempdir = tempfile::tempdir().unwrap();
        let config_path = tempdir.path().join("obzenflow.toml");
        fs::write(
            &config_path,
            r#"
[server]
enabled = true
port = "abc"
"#,
        )
        .unwrap();

        let cli =
            FlowConfig::try_parse_from(["obzenflow", "--config", config_path.to_str().unwrap()])
                .unwrap();
        let err = cli.resolve(None, false).unwrap_err();
        let rendered = err.to_string();
        assert!(rendered.contains("failed to parse"));
    }

    fn ingress_error(contents: &str) -> String {
        resolve_studio_file(contents, &[])
            .expect_err("ingress timing refused")
            .to_string()
    }

    #[test]
    fn ingress_timing_defaults_satisfy_the_contract() {
        let _lock = env_lock();
        let resolved = resolve_studio_file("", &[]).unwrap();
        assert_eq!(resolved.server.ingress, IngressTiming::default());
        let resolved = resolve_studio_file(
            "[server.ingress]\nack_deadline_secs = 3\nidempotency_window_secs = 600\n",
            &[],
        )
        .unwrap();
        assert_eq!(
            resolved.server.ingress.ack_deadline(),
            Duration::from_secs(3)
        );
        assert_eq!(
            resolved.server.ingress.idempotency_window(),
            Duration::from_secs(600)
        );
    }

    #[test]
    fn ingress_window_must_cover_one_advised_retry() {
        let _lock = env_lock();
        assert_eq!(
            ingress_error("[server.ingress]\nack_deadline_secs = 10\nidempotency_window_secs = 11\n"),
            "config error: server.ingress.idempotency_window_secs (11) must be greater than \
             server.ingress.ack_deadline_secs (10) plus the 1-second Retry-After of outcome_unknown"
        );
        assert!(resolve_studio_file(
            "[server.ingress]\nack_deadline_secs = 10\nidempotency_window_secs = 12\n",
            &[],
        )
        .is_ok());
        // The in-process handle uses both values, so the check stands without a server.
        assert!(ingress_error(
            "[server]\nenabled = false\n[server.ingress]\nidempotency_window_secs = 5\n"
        )
        .contains("idempotency_window_secs (5)"));
    }

    #[test]
    fn ingress_deadline_precedes_an_enforced_host_timeout() {
        let _lock = env_lock();
        assert_eq!(
            ingress_error(
                "[server]\nenabled = true\nrequest_timeout_secs = 30\n[server.ingress]\nack_deadline_secs = 40\n"
            ),
            "config error: server.ingress.ack_deadline_secs (40) must be less than \
             server.request_timeout_secs (30)"
        );
        assert_eq!(
            ingress_error("[server.ingress]\nack_deadline_secs = 0\n"),
            "config error: server.ingress.ack_deadline_secs must be at least 1"
        );
        // A disabled host timeout leaves the deadline as the only bound; a
        // build without a host refuses the server itself, never the deadline.
        let result = resolve_studio_file(
            "[server]\nenabled = true\nrequest_timeout_secs = 0\n[server.ingress]\nack_deadline_secs = 60\nidempotency_window_secs = 62\n",
            &[],
        );
        assert_eq!(result.is_ok(), cfg!(feature = "warp-server"), "{result:?}");
        if let Err(error) = result {
            assert!(!error.to_string().contains("server.ingress"), "{error}");
        }
    }

    const SENTINEL: &str = "sk_live_51HSENTINEL";

    fn write_config(contents: &str) -> (tempfile::TempDir, PathBuf) {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path().join("obzenflow.toml");
        fs::write(&path, contents).unwrap();
        (tempdir, path)
    }

    fn resolve_file(path: &Path) -> Result<ResolvedStartupConfig, ConfigError> {
        FlowConfig::try_parse_from(["obzenflow", "--config", path.to_str().unwrap()])
            .unwrap()
            .resolve(None, false)
    }

    fn resolve_selected(
        args: &[&str],
        builder: Option<PathBuf>,
        env: Option<&str>,
    ) -> Result<ResolvedStartupConfig, ConfigError> {
        let mut argv = vec!["obzenflow"];
        argv.extend_from_slice(args);
        FlowConfig::try_parse_from(argv)
            .unwrap()
            .resolve_with_console(
                builder,
                env.map(OsString::from),
                false,
                ConsoleDefaults::default(),
            )
    }

    #[test]
    fn the_app_table_loads_untyped_and_every_other_unknown_key_still_fails() {
        let _lock = env_lock();
        let (_dir, path) = write_config(
            "[server]\nenabled = false\n\n[app]\naccounts_file = \"accounts.yaml\"\n\n\
             [app.window]\nopens = 1979-05-27T07:32:00Z\nratio = 0.5\nlimits = [1, 2]\n",
        );
        let resolved = resolve_file(&path).unwrap();
        let app = resolved.runtime_config.app();
        assert_eq!(app.origin(), Some(path.as_path()));
        let context =
            obzenflow_runtime::run_context::FlowBuildContext::new(resolved.runtime_config.clone());
        let table: serde_json::Value = context.extract_app_settings().unwrap();
        assert_eq!(
            table,
            serde_json::json!({
                "accounts_file": "accounts.yaml",
                "window": {"opens": "1979-05-27T07:32:00Z", "ratio": 0.5, "limits": [1, 2]},
            })
        );

        let (_dir, path) = write_config("[apps]\naccounts_file = \"accounts.yaml\"\n");
        let rendered = resolve_file(&path).unwrap_err().to_string();
        assert!(rendered.contains("unknown field `apps`"), "{rendered}");

        let (_dir, path) = write_config(&format!("app = \"{SENTINEL}\"\n"));
        assert_eq!(
            resolve_file(&path).unwrap_err().to_string(),
            "config error at app: expected a table"
        );

        let (_dir, path) = write_config("[app.limits]\nratio = nan\n");
        assert_eq!(
            resolve_file(&path).unwrap_err().to_string(),
            "config error at app.limits.ratio: nan and infinite floats are not supported"
        );
    }

    #[test]
    fn syntax_errors_name_the_position_and_never_the_source_text() {
        let _lock = env_lock();
        for (contents, position) in [
            (format!("[app]\npartner_api_key_env = {SENTINEL}\n"), "2:23"),
            (
                format!("[app]\npartner_api_key_env = \"{SENTINEL}\\q\"\n"),
                "2:45",
            ),
            (format!("[app]\npartner = {{ key = {SENTINEL} }}\n"), "2:19"),
            (format!("[app]\nkeys = [\"ok\", {SENTINEL}]\n"), "2:15"),
            (
                format!("[ai.endpoints.partner]\napi_key_env = {SENTINEL}\n"),
                "2:15",
            ),
        ] {
            let (_dir, path) = write_config(&contents);
            let error = resolve_file(&path).unwrap_err();
            let rendered = format!("{error} {error:?}");
            assert!(!rendered.contains(SENTINEL), "{rendered}");
            assert!(
                error.to_string().starts_with(&format!(
                    "config error: failed to parse {}:{position}: ",
                    path.display()
                )),
                "{error}"
            );
        }

        let (_dir, path) = write_config("[app]\naccounts_file = \"a\"\naccounts_file = \"b\"\n");
        assert_eq!(
            resolve_file(&path).unwrap_err().to_string(),
            format!(
                "config error: failed to parse {}:3:1: duplicate key `accounts_file` in table `app`",
                path.display()
            )
        );
    }

    #[test]
    fn secret_references_admit_only_environment_variable_names() {
        let lock = env_lock();
        let endpoint = "[ai.endpoints.partner]\nprovider = \"openai_compatible\"\n\
                        base_url = \"http://127.0.0.1:1/v1\"\n";

        let refused = write_config(&format!("{endpoint}api_key_env = \"{SENTINEL}\"\n"));
        let error = resolve_file(&refused.1).unwrap_err();
        assert_eq!(
            error.to_string(),
            "config error: [ai.endpoints.partner] api_key_env must name an environment variable"
        );
        assert!(!format!("{error:?}").contains(SENTINEL));

        let admitted = write_config(&format!("{endpoint}api_key_env = \"PARTNER_API_KEY\"\n"));
        let resolved = resolve_file(&admitted.1).unwrap();
        let partner = resolved
            .runtime_config
            .ai_endpoints()
            .resolve("digest", "partner")
            .unwrap();
        assert_eq!(
            partner.api_key_env.as_ref().map(|env| env.env_name()),
            Some("PARTNER_API_KEY")
        );

        let guard = EnvGuard::new(&["OBZENFLOW_AI_MODELS_API_KEY_ENV"]);
        guard.set("OBZENFLOW_AI_MODELS_API_KEY_ENV", SENTINEL);
        let error = FlowConfig::try_parse_from(["obzenflow"])
            .unwrap()
            .resolve(None, false)
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "config error at OBZENFLOW_AI_MODELS_API_KEY_ENV: provider, base_url and api_key_env \
             belong to an endpoint, so define [ai.endpoints.<name>] and set \
             OBZENFLOW_AI_MODELS_ENDPOINT to its name"
        );
        assert!(!format!("{error:?}").contains(SENTINEL));

        let error = toml::from_str::<BTreeMap<String, obzenflow_core::config::SecretRef>>(
            &format!("partner_api_key_env = \"{SENTINEL}\""),
        )
        .unwrap_err();
        assert!(!error.message().contains(SENTINEL), "{}", error.message());
        drop(guard);
        drop(lock);
    }

    #[test]
    fn obzenflow_config_ranks_below_the_cli_and_above_the_builder_default() {
        let _lock = env_lock();
        let (_builder_dir, builder) = write_config("[server]\nenabled = false\nport = 1111\n");
        let (_env_dir, env) = write_config("[server]\nenabled = false\nport = 2222\n");
        let (_cli_dir, cli) = write_config("[server]\nenabled = false\nport = 3333\n");
        let env = env.to_str().unwrap();

        let selected = resolve_selected(&[], Some(builder.clone()), Some(env)).unwrap();
        #[cfg(feature = "warp-server")]
        assert_eq!(selected.server.port, 2222);
        assert!(!selected.server.enabled);
        let selected = resolve_selected(
            &["--config", cli.to_str().unwrap()],
            Some(builder.clone()),
            Some(env),
        )
        .unwrap();
        #[cfg(feature = "warp-server")]
        assert_eq!(selected.server.port, 3333);
        assert!(!selected.server.enabled);
        let selected = resolve_selected(&[], Some(builder), None).unwrap();
        #[cfg(feature = "warp-server")]
        assert_eq!(selected.server.port, 1111);
        assert!(!selected.server.enabled);
    }

    #[test]
    fn an_obzenflow_config_path_that_cannot_be_used_fails_naming_the_variable() {
        let _lock = env_lock();
        let tempdir = tempfile::tempdir().unwrap();
        let missing = tempdir.path().join("missing.toml");
        let error = resolve_selected(&[], None, Some(missing.to_str().unwrap())).unwrap_err();
        assert!(
            error.to_string().starts_with(&format!(
                "config error at OBZENFLOW_CONFIG: failed to read {}: ",
                missing.display()
            )),
            "{error}"
        );

        let unreadable = tempdir.path().to_str().unwrap();
        let error = resolve_selected(&[], None, Some(unreadable)).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("config error at OBZENFLOW_CONFIG: failed to read "),
            "{error}"
        );

        assert_eq!(
            resolve_selected(&[], None, Some(""))
                .unwrap_err()
                .to_string(),
            "config error at OBZENFLOW_CONFIG: is set but empty; name a config file or unset it"
        );
    }

    mod admission_table {
        use crate::application::config::ADMISSION_TABLE;
        use obzenflow_core::event::payloads::flow_control_payload::EofKind;
        use obzenflow_core::event::EffectGuarantee;
        use obzenflow_core::journal::archive_actions::{
            decide, ArchiveEvidence, ArchiveOverrides, ArchiveRefusal, ArchiveWarning,
            DestinationRefusal, FailureEvidence, FlowEvidence, RebuildPermission, ReplayVerb,
            SourceEvidence,
        };
        use obzenflow_core::journal::ArchiveStatus;
        use obzenflow_core::source::SourceContinuation;
        use std::path::Path;

        const RUN: &str = "/runs/r1";

        const ROWS: [&str; 5] = [
            "completed, every source finite and ended naturally",
            "completed with a source stopped, or cancelled",
            "interrupted (no terminal record), or stopped before it started",
            "failed resume whose only cause was archive departures",
            "all other failures",
        ];

        fn source(stage_key: &str, finite: bool, recorded_eof: Option<EofKind>) -> SourceEvidence {
            SourceEvidence {
                stage_key: stage_key.to_string(),
                finite,
                recorded_eof,
            }
        }

        fn archive(status: ArchiveStatus, sources: Vec<SourceEvidence>) -> ArchiveEvidence {
            ArchiveEvidence {
                status,
                live_writer: false,
                sources,
                failure: FailureEvidence::Other,
                sinks: vec!["case_register".to_string(), "totals_report".to_string()],
                guarantees: vec![
                    (
                        "case_register".to_string(),
                        vec![EffectGuarantee::ExactlyOnceIdempotent],
                    ),
                    (
                        "totals_report".to_string(),
                        vec![EffectGuarantee::ExactlyOnceIdempotent],
                    ),
                ],
            }
        }

        fn finished() -> Vec<SourceEvidence> {
            vec![
                source("store_orders", true, Some(EofKind::Natural)),
                source("web_orders", true, Some(EofKind::Natural)),
            ]
        }

        fn unfinished() -> Vec<SourceEvidence> {
            vec![
                source("store_orders", true, Some(EofKind::Truncated)),
                source("web_orders", true, None),
            ]
        }

        fn flow(continuation: SourceContinuation) -> FlowEvidence {
            FlowEvidence {
                cycle_members: Vec::new(),
                sources: vec![
                    ("store_orders".to_string(), continuation),
                    ("web_orders".to_string(), continuation),
                ],
                guarantees: vec![
                    (
                        "case_register".to_string(),
                        vec![EffectGuarantee::ExactlyOnceIdempotent],
                    ),
                    (
                        "totals_report".to_string(),
                        vec![EffectGuarantee::AtLeastOnce],
                    ),
                ],
                rebuild_permissions: vec![
                    ("case_register".to_string(), RebuildPermission::Allowed),
                    ("totals_report".to_string(), RebuildPermission::Allowed),
                ],
            }
        }

        fn decided(
            verb: ReplayVerb,
            evidence: &ArchiveEvidence,
            flow: &FlowEvidence,
            allow_incomplete_archive: bool,
            stage: &str,
        ) -> Result<Option<ArchiveWarning>, ArchiveRefusal> {
            let stages = match verb {
                ReplayVerb::Rebuild => vec![stage.to_string()],
                ReplayVerb::Replay | ReplayVerb::Resume => Vec::new(),
            };
            decide(
                verb,
                Path::new(RUN),
                evidence,
                flow,
                ArchiveOverrides {
                    allow_incomplete_archive,
                },
                &stages,
            )
        }

        fn row_of(evidence: &ArchiveEvidence) -> &'static str {
            match evidence.status {
                ArchiveStatus::Completed
                    if evidence.sources.iter().all(|source| {
                        source.finite && source.recorded_eof == Some(EofKind::Natural)
                    }) =>
                {
                    ROWS[0]
                }
                ArchiveStatus::Completed | ArchiveStatus::Cancelled => ROWS[1],
                ArchiveStatus::Unknown | ArchiveStatus::NotStarted => ROWS[2],
                ArchiveStatus::Failed
                    if evidence.failure == FailureEvidence::DepartedFromArchive =>
                {
                    ROWS[3]
                }
                ArchiveStatus::Failed => ROWS[4],
            }
        }

        fn cell(verb: ReplayVerb, evidence: &ArchiveEvidence, flow: &FlowEvidence) -> String {
            match (
                decided(verb, evidence, flow, false, "case_register"),
                decided(verb, evidence, flow, true, "case_register"),
            ) {
                (Ok(None), Ok(None)) => "admitted".to_string(),
                (
                    Ok(Some(ArchiveWarning::Failed { .. })),
                    Ok(Some(ArchiveWarning::Failed { .. })),
                ) => "admitted, with a warning".to_string(),
                (
                    Err(
                        ArchiveRefusal::Failed { .. }
                        | ArchiveRefusal::Interrupted { .. }
                        | ArchiveRefusal::NotStarted { .. },
                    ),
                    Ok(None),
                ) => "with the flag".to_string(),
                (
                    Err(ArchiveRefusal::NoWorkLeft { .. }),
                    Err(ArchiveRefusal::NoWorkLeft { .. }),
                ) => "refused, no work left".to_string(),
                (plain, flagged) => panic!(
                    "{}: --{verb}-from {RUN}: {plain:?}; --{verb}-from {RUN} \
                     --allow-incomplete-archive: {flagged:?}",
                    row_of(evidence),
                    verb = verb.word()
                ),
            }
        }

        fn source_shapes() -> Vec<Vec<SourceEvidence>> {
            vec![
                vec![source("web_orders", true, Some(EofKind::Natural))],
                finished(),
                vec![source("web_orders", true, Some(EofKind::Truncated))],
                vec![source("web_orders", true, Some(EofKind::Poison))],
                vec![source("web_orders", true, None)],
                vec![source("web_orders", false, Some(EofKind::Natural))],
                vec![source("web_orders", false, None)],
                vec![
                    source("store_orders", true, Some(EofKind::Natural)),
                    source("web_orders", true, Some(EofKind::Truncated)),
                ],
            ]
        }

        fn check_line(
            subject: &str,
            evidence: &ArchiveEvidence,
            flow: &FlowEvidence,
            stage: &str,
            triggered: fn(&ArchiveRefusal) -> bool,
        ) -> String {
            let refused = |verb: ReplayVerb| {
                let decision = |allow_incomplete_archive: bool| match decided(
                    verb,
                    evidence,
                    flow,
                    allow_incomplete_archive,
                    stage,
                ) {
                    Ok(_) => false,
                    Err(refusal) if triggered(&refusal) => true,
                    Err(other) => panic!(
                        "unexpected refusal for {subject}, {verb:?}, flag \
                             {allow_incomplete_archive}: {other:?}"
                    ),
                };
                let plain = decision(false);
                let flagged = decision(true);
                assert_eq!(
                    plain,
                    flagged,
                    "{subject}: --{verb}-from {RUN} and --{verb}-from {RUN} \
                     --allow-incomplete-archive disagree",
                    verb = verb.word()
                );
                plain
            };
            match (
                refused(ReplayVerb::Replay),
                refused(ReplayVerb::Resume),
                refused(ReplayVerb::Rebuild),
            ) {
                (true, true, true) => format!("ObzenFlow refuses all three verbs for {subject}."),
                (false, true, false) => format!("ObzenFlow refuses a resume when {subject}."),
                (true, false, false) => format!("ObzenFlow refuses a replay when {subject}."),
                (false, false, true) => format!("ObzenFlow refuses a rebuild of {subject}."),
                (replay, resume, rebuild) => panic!(
                    "{subject}: the table has no line for replay {replay}, resume {resume} and \
                     rebuild {rebuild}"
                ),
            }
        }

        #[test]
        fn admission_table_all_rows_match() {
            let continuing = flow(SourceContinuation::RecordedRead);
            let mut cells: Vec<Option<(String, String, String)>> = vec![None; ROWS.len()];
            for status in [
                ArchiveStatus::Completed,
                ArchiveStatus::Cancelled,
                ArchiveStatus::NotStarted,
                ArchiveStatus::Unknown,
                ArchiveStatus::Failed,
            ] {
                for failure in [FailureEvidence::Other, FailureEvidence::DepartedFromArchive] {
                    for sources in source_shapes() {
                        let evidence = ArchiveEvidence {
                            failure,
                            ..archive(status, sources)
                        };
                        let row = row_of(&evidence);
                        let index = ROWS.iter().position(|label| *label == row).unwrap();
                        let rendered = (
                            cell(ReplayVerb::Replay, &evidence, &continuing),
                            cell(ReplayVerb::Resume, &evidence, &continuing),
                            cell(ReplayVerb::Rebuild, &evidence, &continuing),
                        );
                        match &cells[index] {
                            Some(first) => assert_eq!(first, &rendered, "{row}: {evidence:?}"),
                            None => cells[index] = Some(rendered),
                        }
                    }
                }
            }

            let mut lines = vec![
                "Archive admission (the flag is --allow-incomplete-archive)".to_string(),
                "A replay reads the run in its flag. A resume or a rebuild of a replay reads the"
                    .to_string(),
                "run that the replay read. A resume or a rebuild of a rebuild run reads the run"
                    .to_string(),
                "that the rebuild run read. A resume or a rebuild also reads each ancestor that"
                    .to_string(),
                "is necessary to complete the reconstruction. Apply each column to the run that"
                    .to_string(),
                "the command reads.".to_string(),
                "Archive          | --replay-from | --resume-from            | --rebuild-from"
                    .to_string(),
            ];
            for (label, rendered) in ROWS.iter().zip(cells) {
                let (replay, resume, rebuild) = rendered.expect("every row has evidence");
                lines.push((*label).to_string());
                lines.push(format!(
                    "{:17}| {replay:<13} | {resume:<24} | {rebuild}",
                    ""
                ));
            }
            let mut live = archive(ArchiveStatus::Cancelled, finished());
            live.live_writer = true;
            lines.push(check_line(
                "a run that still has a live writer",
                &live,
                &continuing,
                "case_register",
                |refusal| matches!(refusal, ArchiveRefusal::StillRunning { .. }),
            ));
            let cyclic = FlowEvidence {
                cycle_members: vec!["review".to_string(), "triage".to_string()],
                ..continuing.clone()
            };
            lines.push(check_line(
                "a flow with a cycle",
                &archive(ArchiveStatus::Cancelled, finished()),
                &cyclic,
                "case_register",
                |refusal| matches!(refusal, ArchiveRefusal::Cycle { .. }),
            ));
            lines.push(check_line(
                "the connector of a source cannot continue its recorded input",
                &archive(ArchiveStatus::Cancelled, unfinished()),
                &flow(SourceContinuation::Refuse),
                "case_register",
                |refusal| matches!(refusal, ArchiveRefusal::Sources { .. }),
            ));
            lines.push(check_line(
                "a sink stage that the run did not record",
                &archive(ArchiveStatus::Cancelled, finished()),
                &continuing,
                "alert_log",
                |refusal| {
                    matches!(
                        refusal,
                        ArchiveRefusal::Destinations { refusals, .. }
                            if refusals.iter().all(|(_, refusal)| {
                                *refusal == DestinationRefusal::Unrecorded
                            })
                    )
                },
            ));
            let cancelled = archive(ArchiveStatus::Cancelled, finished());
            let without = |guarantees: &[(String, Vec<EffectGuarantee>)]| {
                guarantees
                    .iter()
                    .filter(|(stage, _)| stage != "case_register")
                    .cloned()
                    .collect::<Vec<_>>()
            };
            let unrecorded = ArchiveEvidence {
                guarantees: without(&cancelled.guarantees),
                ..cancelled.clone()
            };
            let undeclared = FlowEvidence {
                guarantees: without(&continuing.guarantees),
                ..continuing.clone()
            };
            let at_most_once = vec![(
                "case_register".to_string(),
                vec![EffectGuarantee::AtMostOnce],
            )];
            let recorded_at_most_once = ArchiveEvidence {
                guarantees: at_most_once.clone(),
                ..cancelled.clone()
            };
            let declared_at_most_once = FlowEvidence {
                guarantees: at_most_once,
                ..continuing.clone()
            };
            let mut guarantee_lines: Vec<String> = [
                (&cancelled, &declared_at_most_once, "case_register"),
                (&recorded_at_most_once, &continuing, "case_register"),
                (&cancelled, &undeclared, "case_register"),
                (&unrecorded, &continuing, "case_register"),
            ]
            .into_iter()
            .map(|(evidence, flow, stage)| {
                check_line(
                    "a sink stage if its port method declares at_most_once or declares no \
                     guarantee. ObzenFlow checks the method in this build and in the history of \
                     the run",
                    evidence,
                    flow,
                    stage,
                    |refusal| {
                        matches!(
                            refusal,
                            ArchiveRefusal::Destinations { refusals, .. }
                                if refusals.iter().all(|(_, refusal)| {
                                    !matches!(
                                        refusal,
                                        DestinationRefusal::Unrecorded
                                            | DestinationRefusal::NotAllowed
                                    )
                                })
                        )
                    },
                )
            })
            .collect();
            guarantee_lines.dedup();
            assert_eq!(guarantee_lines.len(), 1, "{guarantee_lines:?}");
            lines.append(&mut guarantee_lines);
            let unallowed = FlowEvidence {
                rebuild_permissions: Vec::new(),
                ..continuing.clone()
            };
            lines.push(check_line(
                "a sink stage unless the configuration of the flow sets rebuild = \"allowed\" \
                 under [runtime.stages.<stage>]",
                &cancelled,
                &unallowed,
                "totals_report",
                |refusal| {
                    matches!(
                        refusal,
                        ArchiveRefusal::Destinations { refusals, .. }
                            if refusals.iter().all(|(_, refusal)| {
                                *refusal == DestinationRefusal::NotAllowed
                            })
                    )
                },
            ));

            assert_eq!(lines.join("\n"), ADMISSION_TABLE);
        }
    }
}
