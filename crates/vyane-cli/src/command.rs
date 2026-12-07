use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ffi::OsString;
use std::io::{Read as _, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use vyane_config::ResolvedConfig;
use vyane_core::{
    AdapterTransport, BoundTarget, CancellationToken, ErrorKind, Harness, HarnessKind,
    HarnessLifecycleEvent, HarnessLifecycleReporter, ProviderId, RunQuery, RunRecord, RunStatus,
    Sandbox, SessionRef, TaskSpec, VyaneError,
};
use vyane_harness::{ClaudeCodeHarness, CodexCliHarness};
use vyane_service::{SessionView, VyaneService, resolve_target_chain, split_targets};
use vyane_task::{
    ControllerRef, FailureCode, NewTask, SqliteTaskStore, TaskKind, TaskOrigin, TaskQuery,
    TaskRecord, TaskSettlement, TaskState as DurableTaskState, TaskStore, TaskStoreError,
};
use vyane_workflow::{
    StepEvent, TargetResolver, Workflow, WorkflowEngine, WorkflowError, WorkflowRunId,
    WorkflowSourceBundle,
};

use crate::app::{LoadedConfig, Runtime, StoragePaths, load_config};
use crate::cli::{
    BroadcastArgs, CheckArgs, Cli, Command, DaemonCommand, DispatchArgs, FeedbackCommand,
    FeedbackListArgs, FeedbackRateArgs, HistoryArgs, McpArgs, ReviewArgs, RouteArgs, ServeArgs,
    SessionCommand, SessionInspectArgs, SessionResetNativeArgs, SessionsArgs, TaskCancelArgs,
    TaskCommand, TaskListArgs, TaskStatusArgs, WorkerArgs, WorkflowCancelArgs, WorkflowCommand,
    WorkflowPlanArgs, WorkflowReplayArgs, WorkflowResumeArgs, WorkflowRunArgs, WorkflowStatusArgs,
    WorkflowSubmitArgs,
};
use crate::daemon_client::DaemonWorkflowClient;
use crate::output::{BroadcastJson, BroadcastRow, DurableTaskStatusJson, RunJson, TaskRow};
use crate::task::proc::{
    IdentityCheck, SIGKILL, SIGTERM, pgid_of, process_birth_fingerprint, process_group_alive,
    signal_group, verify_controller_identity, verify_identity,
};
use crate::task::store::{
    HARNESS_CONTROLLER_SCHEMA, HarnessControllerFile, JobSpec, StatusFile, TargetSnapshot,
    TaskPaths, TaskState, WORKER_ENVELOPE_SCHEMA, WorkerEnvelope, interpret_state, list_tasks,
};
use crate::task::{LOCAL_TASK_OWNER, is_local_dispatch};

/// The production identity probe used by read-side orphan detection: a
/// still-`running` status is only trusted if the recorded process still
/// validates as its own worker (see [`verify_identity`]).
fn identity_probe(pid: i32, pgid: i32, started_at: chrono::DateTime<chrono::Utc>) -> IdentityCheck {
    verify_identity(pid, pgid, started_at)
}

/// The nested harness owns a different process group from its detached worker.
/// Give the worker enough time to drive the harness's own TERM -> KILL -> pipe
/// drain sequence before a separate controller intervenes.
const NESTED_HARNESS_CANCEL_GRACE: Duration = Duration::from_secs(7);
/// Once the nested controller is gone, leave a distinct window for ledger and
/// SQLite settlement before force-killing the outer worker.
const WORKER_SETTLEMENT_GRACE: Duration = Duration::from_secs(6);
/// Bound waits after an exact, verified SIGKILL.
const FORCED_PROCESS_CLEANUP_GRACE: Duration = Duration::from_secs(2);

fn is_local_detached_dispatch(record: &TaskRecord) -> bool {
    is_local_dispatch(record, TaskOrigin::CliDetached)
}

pub async fn run(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Command::Check(args) => run_check(cli.config, args).await,
        Command::Init(args) => crate::init_cmd::run(args),
        Command::Profile(command) => crate::profile_cmd::run(cli.config, command),
        Command::Dispatch(args) => run_dispatch(cli.config, args).await,
        Command::Broadcast(args) => run_broadcast(cli.config, args).await,
        Command::Roundtable(args) => crate::roundtable_cmd::run(cli.config, args).await,
        Command::History(args) => run_history(args).await,
        Command::Export(args) => crate::export::run(args).await,
        Command::Feedback(command) => run_feedback(command).await,
        Command::Clean(args) => crate::clean::run(args),
        Command::Archive(args) => crate::archive::run(args),
        Command::Sessions(args) => run_sessions(args).await,
        Command::Session(command) => run_session(command).await,
        Command::Workflow(command) => match command {
            WorkflowCommand::Plan(args) => plan_workflow(args),
            WorkflowCommand::Run(args) => run_workflow(cli.config, args).await,
            WorkflowCommand::Submit(args) => submit_daemon_workflow(args).await,
            WorkflowCommand::Status(args) => status_daemon_workflow(args).await,
            WorkflowCommand::Cancel(args) => cancel_daemon_workflow(args).await,
            WorkflowCommand::Resume(args) => resume_workflow(cli.config, args).await,
            WorkflowCommand::Replay(args) => replay_workflow(cli.config, args).await,
            WorkflowCommand::List(args) => list_workflows(args).await,
        },
        Command::Review(args) => run_review_command(cli.config, args).await,
        Command::Route(args) => run_route_command(cli.config, args).await,
        Command::QuotaSnapshot(args) => crate::quota_snapshot::run(args),
        Command::Quota(command) => crate::quota_view::run(command),
        Command::Task(task) => run_task(task).await,
        Command::Serve(args) => run_serve(cli.config, args).await,
        Command::Daemon(command) => match command {
            DaemonCommand::Run(args) => crate::daemon::run_daemon(cli.config, args).await,
            DaemonCommand::Start(args) => crate::daemon::start_daemon(cli.config, args).await,
            DaemonCommand::Status(args) => crate::daemon::status_daemon(args).await,
            DaemonCommand::Stop => crate::daemon::stop_daemon().await,
        },
        Command::A2a(command) => crate::a2a::run(command).await,
        Command::Presence(command) => crate::presence::run(command),
        Command::Goal(command) => crate::goal::run(cli.config, command).await,
        Command::Acp(args) => crate::acp::run(args.stub).await,
        Command::Waiting(args) => crate::waiting::run(args),
        Command::Liveness { json, command } => crate::liveness::run(json, command),
        Command::Mcp(args) => run_mcp(cli.config, args).await,
        Command::McpSmoke(args) => crate::mcp_smoke::run(args).await,
        Command::Worker(args) => run_worker(cli.config, args).await,
    }
}

async fn run_task(command: TaskCommand) -> Result<ExitCode> {
    match command {
        TaskCommand::List(args) => run_task_list(args).await,
        TaskCommand::Status(args) => run_task_status(args).await,
        TaskCommand::Cancel(args) => run_task_cancel(args).await,
        TaskCommand::Lease(command) => crate::task::dispatch_cmd::run_lease(command),
        TaskCommand::Schedule(command) => crate::task::dispatch_cmd::run_schedule(command),
    }
}

const RULES_MANIFEST_ENV: &str = "VYANE_RULES_MANIFEST";
const DEFAULT_RULES_TARGET: &str = "default";

fn resolve_rules_manifest_request(
    cli_manifest: Option<&Path>,
    env_manifest: Option<OsString>,
    cli_target: Option<&str>,
) -> Result<Option<(PathBuf, Option<String>)>> {
    let manifest_path = match cli_manifest {
        Some(path) => {
            if path.as_os_str().is_empty() {
                bail!("--rules-manifest must not be empty");
            }
            Some(path.to_path_buf())
        }
        None => env_manifest
            .filter(|raw| !raw.is_empty())
            .map(PathBuf::from),
    };
    let explicit_target = match cli_target {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                bail!("--rules-target must not be empty");
            }
            if manifest_path.is_none() {
                bail!("--rules-target requires --rules-manifest or {RULES_MANIFEST_ENV}");
            }
            Some(trimmed.to_owned())
        }
        None => None,
    };
    Ok(manifest_path.map(|path| (path, explicit_target)))
}

fn precheck_rules_manifest(request: Option<&(PathBuf, Option<String>)>) -> Result<()> {
    if let Some((manifest_path, _)) = request {
        let _ = vyane_config::load(manifest_path).context("load rules manifest")?;
    }
    Ok(())
}

fn validate_env_var_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 256
        || name
            .bytes()
            .any(|byte| !matches!(byte, 0x21..=0x7e) || byte == b'=')
    {
        bail!("invalid --bearer-env variable name");
    }
    Ok(())
}

fn build_mcp_http_config_with<F>(
    raw_addr: &str,
    bearer_env: Option<&str>,
    http_path: Option<&str>,
    env_lookup: F,
) -> Result<vyane_mcp::McpHttpServerConfig>
where
    F: Fn(&str) -> std::result::Result<String, std::env::VarError>,
{
    let addr: SocketAddr = raw_addr.parse().context(
        "invalid --http address; expected loopback socket address like 127.0.0.1:8765 or [::1]:8765",
    )?;
    let mut config =
        vyane_mcp::McpHttpServerConfig::new(addr).map_err(|error| anyhow!("{error}"))?;
    if let Some(path) = http_path {
        config = config.with_path(path).map_err(|error| anyhow!("{error}"))?;
    }
    if let Some(env_name) = bearer_env {
        validate_env_var_name(env_name)?;
        let token = match env_lookup(env_name) {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => {
                bail!("MCP HTTP bearer token environment variable `{env_name}` is not set");
            }
            Err(std::env::VarError::NotUnicode(_)) => {
                bail!("MCP HTTP bearer token environment variable `{env_name}` is not valid UTF-8");
            }
        };
        let result = config.with_bearer_token(&token);
        drop(token);
        config = result.map_err(|error| anyhow!("{error}"))?;
    }
    Ok(config)
}

async fn run_serve(config_path: Option<PathBuf>, args: ServeArgs) -> Result<ExitCode> {
    let addr: SocketAddr = args.addr.parse().context("invalid --addr")?;
    if !addr.ip().is_loopback() {
        eprintln!("{}", crate::output::format_serve_loopback_only_line());
        return Ok(ExitCode::from(2));
    }
    let rules_request = match resolve_rules_manifest_request(
        args.rules_manifest.as_deref(),
        std::env::var_os(RULES_MANIFEST_ENV),
        args.rules_target.as_deref(),
    ) {
        Ok(request) => request,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };
    if let Err(error) = precheck_rules_manifest(rules_request.as_ref()) {
        eprintln!(
            "{}",
            crate::output::format_config_error_line(&format!("{error:#}"))
        );
        return Ok(ExitCode::from(2));
    }
    let webhooks = match args.webhook_secret_env.as_deref() {
        Some(name) => match crate::webhook::WebhookConfig::from_env(name) {
            Ok(config) => Some(config),
            Err(error) => {
                eprintln!(
                    "{}",
                    crate::output::format_config_error_line(&format!("{error:#}"))
                );
                return Ok(ExitCode::from(2));
            }
        },
        None => None,
    };
    let mut service = VyaneService::load(config_path.as_deref())?;
    if let Some((manifest_path, explicit_target)) = rules_request {
        let rules_target = explicit_target.as_deref().unwrap_or(DEFAULT_RULES_TARGET);
        let rules_config = vyane_service::ServiceRulesConfig::new(&manifest_path, rules_target);
        service = match service.with_rules_manifest(&rules_config) {
            Ok(service) => service,
            Err(error) => {
                eprintln!(
                    "{}",
                    crate::output::format_config_error_line(&format!("{error:#}"))
                );
                return Ok(ExitCode::from(2));
            }
        };
    }
    eprintln!("{}", crate::output::format_serve_starting_line(addr));
    crate::api::run_server_with_webhooks(service, addr, webhooks).await?;
    Ok(ExitCode::SUCCESS)
}

/// Run the MCP server over stdio (default) or an opt-in loopback HTTP listener.
/// In stdio mode the server speaks JSON-RPC on stdin/stdout, so any status or
/// error output belongs on stderr.
async fn run_mcp(config_path: Option<PathBuf>, args: McpArgs) -> Result<ExitCode> {
    if let Some(raw_addr) = args.http.as_deref() {
        let http_config = match build_mcp_http_config_with(
            raw_addr,
            args.bearer_env.as_deref(),
            args.http_path.as_deref(),
            |name| std::env::var(name),
        ) {
            Ok(config) => config,
            Err(error) => {
                eprintln!(
                    "{}",
                    crate::output::format_config_error_line(&format!("{error:#}"))
                );
                return Ok(ExitCode::from(2));
            }
        };
        let service = VyaneService::load(config_path.as_deref())?;
        let execution_cwd = canonical_workflow_submission_cwd()?;
        let workflow_control = Arc::new(crate::mcp_workflow::AuthenticatedWorkflowControl::new(
            execution_cwd,
        ));
        let server = vyane_mcp::McpHttpServer::bind(
            vyane_mcp::VyaneMcpServer::with_workflow_control(service, workflow_control),
            http_config,
        )
        .await?;
        let shutdown = CancellationToken::new();
        let shutdown_signal = crate::supervisor::PreparedShutdownSignal::install();
        let shutdown_trigger = shutdown.clone();
        tokio::spawn(async move {
            match shutdown_signal {
                Ok(signal) => {
                    signal.wait().await;
                    shutdown_trigger.cancel();
                }
                Err(_) => {
                    tracing::error!(
                        error = "install_failed",
                        "failed to install MCP HTTP shutdown handlers"
                    );
                }
            }
        });
        eprintln!(
            "{}",
            crate::output::format_mcp_http_listening_line(&server.endpoint_url())
        );
        server.serve(shutdown).await?;
        return Ok(ExitCode::SUCCESS);
    }

    let service = VyaneService::load(config_path.as_deref())?;
    let execution_cwd = canonical_workflow_submission_cwd()?;
    let workflow_control = Arc::new(crate::mcp_workflow::AuthenticatedWorkflowControl::new(
        execution_cwd,
    ));
    vyane_mcp::run_stdio_with_workflow_control(service, workflow_control).await?;
    Ok(ExitCode::SUCCESS)
}

async fn run_check(config_path: Option<PathBuf>, args: CheckArgs) -> Result<ExitCode> {
    let loaded = match load_config(config_path.as_deref()) {
        Ok(loaded) => loaded,
        Err(error) => {
            if args.json {
                return Ok(print_check_json_error(
                    vyane_service::DiagnosticErrorKind::ConfigInvalid,
                ));
            }
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };

    if args.json {
        return Ok(print_check_json(&loaded));
    }

    let file_entries = loaded
        .files
        .iter()
        .map(|path| (path.display().to_string(), path.exists()))
        .collect::<Vec<_>>();
    print!(
        "{}",
        crate::output::format_check_config_files(&file_entries)
    );

    println!("{}", crate::output::format_check_providers_header());
    for (id, provider) in &loaded.config.providers.providers {
        let default_model = provider.default_model.as_ref().map(ToString::to_string);
        // Kind-only pure protocol token per configured provider (WP-413).
        tracing::info!(
            protocol = provider.protocol.as_str(),
            "{}",
            crate::output::format_protocol_line(provider.protocol)
        );
        print!(
            "{}",
            crate::output::format_check_provider_line(
                id,
                provider.protocol,
                default_model.as_deref(),
            )
        );
    }

    println!("{}", crate::output::format_check_profiles_header());
    for name in loaded.config.profiles.keys() {
        let body = match loaded
            .config
            .resolve_failover_with(name, &|key| loaded.env_lookup(key))
        {
            Ok(chain) => chain
                .iter()
                .map(|bound| bound.target.to_string())
                .collect::<Vec<_>>()
                .join(" -> "),
            Err(error) => crate::output::format_check_profile_warning_body(&error.message),
        };
        print!("{}", crate::output::format_check_profile_line(name, &body));
    }

    println!("{}", crate::output::format_check_harnesses_header());
    for kind in [HarnessKind::ClaudeCode, HarnessKind::CodexCli] {
        let available = harness_available(kind.clone()).await;
        // Kind-only pure harness token per check row (WP-414).
        tracing::info!(
            harness = kind.as_str(),
            "{}",
            crate::output::format_harness_kind_line(&kind)
        );
        print!(
            "{}",
            crate::output::format_check_harness_line(&kind, available)
        );
    }

    println!(
        "{}",
        crate::output::format_check_profile_environment_header()
    );
    for name in loaded.config.profiles.keys() {
        let vars = env_vars_for_profile(&loaded.config, name);
        if vars.is_empty() {
            print!("{}", crate::output::format_check_profile_line(name, "none"));
            continue;
        }
        for var in vars {
            let present = loaded.env_lookup(&var).is_some();
            print!(
                "{}",
                crate::output::format_check_profile_env_line(name, &var, present)
            );
        }
    }

    // Kind-only pure static diagnostics when the bounded report succeeds (WP-402).
    // Failure of check_config does not change the human check exit path.
    if let Ok(report) = vyane_service::check_config(&loaded) {
        tracing::info!(
            status = report.status.as_str(),
            "{}",
            crate::output::format_config_check_status_line(report.status)
        );
        for provider in &report.providers {
            tracing::info!(
                credential = provider.credential.as_str(),
                "{}",
                crate::output::format_credential_status_line(provider.credential)
            );
        }
        for profile in &report.profiles {
            tracing::info!(
                status = profile.status.as_str(),
                "{}",
                crate::output::format_profile_check_status_line(profile.status)
            );
            if let Some(issue) = profile.issue.as_ref() {
                tracing::info!(
                    code = issue.code.as_str(),
                    "{}",
                    crate::output::format_config_issue_code_line(issue.code)
                );
            }
        }
        for issue in &report.issues {
            tracing::info!(
                code = issue.code.as_str(),
                "{}",
                crate::output::format_config_issue_code_line(issue.code)
            );
        }
    }

    let permissions = vyane_service::check_permissions(&loaded.config);
    crate::output::print_permission_check(&permissions);

    Ok(ExitCode::SUCCESS)
}

// Keep JSON on the existing bounded, allowlisted static path. In particular,
// never serialize LoadedConfig or forward a config loader's source error.
fn print_check_json(loaded: &LoadedConfig) -> ExitCode {
    use vyane_service::{DIAGNOSTIC_MAX_OUTPUT_BYTES, DiagnosticError, DiagnosticErrorKind};
    let report = match vyane_service::check_config(loaded) {
        Ok(report) => report,
        Err(error) => {
            let kind = error
                .downcast_ref::<DiagnosticError>()
                .map_or(DiagnosticErrorKind::ConfigInvalid, |error| error.kind);
            return print_check_json_error(kind);
        }
    };
    match serde_json::to_string(&report) {
        Ok(json) if json.len() <= DIAGNOSTIC_MAX_OUTPUT_BYTES => {
            println!("{json}");
            ExitCode::SUCCESS
        }
        _ => print_check_json_error(DiagnosticErrorKind::BudgetExceeded),
    }
}

fn print_check_json_error(kind: vyane_service::DiagnosticErrorKind) -> ExitCode {
    use vyane_service::DiagnosticErrorKind;
    let message = match kind {
        DiagnosticErrorKind::InvalidInput => "request contains an invalid argument",
        DiagnosticErrorKind::ConfigInvalid => "vyane configuration is invalid",
        DiagnosticErrorKind::BudgetExceeded => "diagnostic safety limit exceeded",
    };
    println!(
        "{}",
        serde_json::json!({"error": {"code": kind.as_str(), "message": message}})
    );
    ExitCode::from(2)
}

struct ExplicitAssemblerFactory(vyane_service::AssemblerFactory);

impl vyane_kernel::ExecutorFactory for ExplicitAssemblerFactory {
    fn make(&self, bound: &BoundTarget) -> vyane_core::Result<vyane_kernel::Executor> {
        self.0.make_explicit(bound)
    }

    fn capability_manifest(&self, bound: &BoundTarget) -> vyane_kernel::CapabilityManifest {
        self.0.explicit_capability_manifest(bound)
    }
}

fn explicit_harness_flag_rejection(args: &DispatchArgs) -> Option<ExitCode> {
    if args.resume.is_some() && args.target.trim().eq_ignore_ascii_case("auto") {
        // A native handle belongs to one harness; routing could pick another.
        report_input_error(
            args.events.is_some(),
            "--resume cannot be combined with --target auto",
        );
        return Some(ExitCode::from(2));
    }
    if !args.allow_explicit_harness {
        return None;
    }
    let message = if args.target.trim().eq_ignore_ascii_case("auto") {
        "--allow-explicit-harness cannot be combined with --target auto"
    } else if args.detach {
        "--allow-explicit-harness cannot be combined with --detach"
    } else {
        return None;
    };
    report_input_error(args.events.is_some(), message);
    Some(ExitCode::from(2))
}

/// Report an input-phase failure on stderr and, in events mode, as the
/// terminal `error` event on stdout. Callers exit 2.
fn report_input_error(events: bool, message: &str) {
    eprintln!("{}", crate::output::format_config_error_line(message));
    if events {
        crate::dispatch_events::emit_error(message, 2);
    }
}

fn explicit_harness_failover_rejected(args: &DispatchArgs, chain: &[BoundTarget]) -> bool {
    args.allow_explicit_harness
        && chain.len() > 1
        && chain.iter().any(|bound| {
            bound
                .target
                .harness
                .as_ref()
                .is_some_and(HarnessKind::is_explicit_only)
        })
}

/// A dispatcher that can also assemble explicit-only harnesses, sharing the
/// runtime's ledger and session store.
fn explicit_harness_dispatcher(
    config: ResolvedConfig,
    runtime: &Runtime,
) -> vyane_kernel::Dispatcher {
    let harness_sandbox_ceiling = config
        .harness_permission_ceilings
        .iter()
        .fold(Sandbox::Full, |current, ceiling| {
            current.restrict_with(ceiling.max_sandbox)
        });
    let model_rates = config.model_rates.clone();
    vyane_kernel::Dispatcher::new(
        Arc::new(ExplicitAssemblerFactory(
            vyane_service::AssemblerFactory::new(config),
        )),
        Arc::clone(&runtime.ledger),
        Arc::clone(&runtime.sessions),
    )
    .with_harness_sandbox_ceiling(harness_sandbox_ceiling)
    .with_model_rates(model_rates)
}

/// How a foreground dispatch reports its progress and result on stdout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DispatchOutputMode {
    /// Answer text (and streamed deltas) as plain text.
    Text,
    /// One pretty JSON document at the end (`--json`).
    Json,
    /// One JSON event per line (`--events ndjson`).
    Events,
}

impl DispatchOutputMode {
    fn from_args(args: &DispatchArgs) -> Self {
        if args.events.is_some() {
            Self::Events
        } else if args.json {
            Self::Json
        } else {
            Self::Text
        }
    }
}

/// Emit the `start` event for a prepared run. The first chain target is the
/// one that runs first; later failover targets appear only in `result`.
fn emit_dispatch_start(
    task: &TaskSpec,
    prepared: &vyane_kernel::PreparedDispatch,
    chain: &[BoundTarget],
) {
    if let Some(first) = chain.first() {
        crate::dispatch_events::emit_start(crate::dispatch_events::StartEvent {
            run_id: prepared.execution_id(),
            first,
            sandbox: task.sandbox,
            chain_length: chain.len(),
            resume: task.native_resume.as_deref(),
        });
    }
}

fn finish_foreground_dispatch(
    mode: DispatchOutputMode,
    outcome: vyane_kernel::DispatchOutcome,
) -> Result<ExitCode> {
    if mode == DispatchOutputMode::Events {
        crate::dispatch_events::emit_outcome(&outcome);
        return Ok(exit_for_completed_dispatch(
            outcome.record.status,
            &outcome.persistence,
        ));
    }
    let status = outcome.record.status;
    let persistence = outcome.persistence;
    let output = outcome.output;
    let native_session_id = outcome.native_session_id;

    if mode == DispatchOutputMode::Json {
        print_run_json(outcome.record, output, persistence, native_session_id)?;
    } else if let Some(text) = output.as_deref() {
        println!("{text}");
    } else if let Some(error) = &outcome.record.error {
        eprintln!("{}", crate::output::format_run_failure_line(error));
    }

    Ok(exit_for_completed_dispatch(status, &persistence))
}

async fn run_dispatch(config_path: Option<PathBuf>, args: DispatchArgs) -> Result<ExitCode> {
    if let Some(code) = explicit_harness_flag_rejection(&args) {
        return Ok(code);
    }
    let rules_request = match resolve_rules_manifest_request(
        args.rules_manifest.as_deref(),
        std::env::var_os(RULES_MANIFEST_ENV),
        args.rules_target.as_deref(),
    ) {
        Ok(request) => request,
        Err(error) => {
            report_input_error(args.events.is_some(), &format!("{error:#}"));
            return Ok(ExitCode::from(2));
        }
    };
    // Input-phase failures exit 2 (mirroring `check`), so wrappers can tell
    // "fix your invocation/config" apart from "the run failed" (exit 1). This
    // validation runs FIRST — before `--detach` spawns anything — so bad input
    // never leaves a stray task directory behind. It validates BOTH config +
    // target resolution AND the full TaskSpec (crucially, `--label` parsing:
    // `--label bad` with no `=` is rejected here, in the parent, not deferred
    // into a worker that would otherwise briefly exist as a task dir).
    let phase = precheck_rules_manifest(rules_request.as_ref())
        .and_then(|()| load_config(config_path.as_deref()))
        .and_then(|loaded| {
            // Build once so auto-routing sees the exact labels/task that the kernel
            // will record. Explicit selectors pass through the same plan boundary.
            let mut task = vyane_service::build_task_spec(
                args.task.clone(),
                args.workdir.clone(),
                args.sandbox.into(),
                args.system.clone(),
                args.timeout,
                args.label.clone(),
            )?;
            vyane_service::validate_user_routing_labels(&task.labels)?;
            if args.no_frontier {
                // Command-line policy wins over both accepted label spellings. In
                // particular, `--label allow_frontier=true --no-frontier` must not
                // let the generic alias shadow the canonical false value.
                task.labels.remove("allow_frontier");
                task.labels
                    .insert("routing.allow_frontier".into(), "false".into());
            }
            if let Some(session) = args.session.as_ref() {
                task.session = Some(SessionRef::try_new(session.clone())?);
            }
            task.native_resume = args.resume.clone();
            let plan = vyane_service::plan_dispatch_with(
                &loaded,
                &args.target,
                &mut task,
                args.quota_snapshot.as_deref(),
            )?;
            vyane_kernel::validate_explicit_native_resume(&task, &plan.chain)?;
            if explicit_harness_failover_rejected(&args, &plan.chain) {
                bail!(
                    "--allow-explicit-harness requires a single target and cannot be used with failover chains containing explicit-only harnesses"
                );
            }
            Ok((loaded, plan, task))
        });
    let (loaded, plan, mut task) = match phase {
        Ok(value) => value,
        Err(error) => {
            report_input_error(args.events.is_some(), &format!("{error:#}"));
            return Ok(ExitCode::from(2));
        }
    };

    let existing_runtime = if let Some((manifest_path, explicit_target)) = rules_request {
        let rules_target = explicit_target.as_deref().unwrap_or(plan.selector.as_str());
        let rules_config = vyane_service::ServiceRulesConfig::new(&manifest_path, rules_target);
        let applied = VyaneService::from_loaded(loaded.clone())
            .and_then(|service| service.with_rules_manifest(&rules_config))
            .and_then(|service| {
                let ruled = service.task_from_dispatch(vyane_service::DispatchParams {
                    task: task.prompt.clone(),
                    target: plan.selector.clone(),
                    workdir: task.workdir.clone(),
                    sandbox: task.sandbox,
                    session: None,
                    system: task.system.clone(),
                    timeout_secs: task.timeout.map(|duration| duration.as_secs()),
                    labels: Vec::new(),
                })?;
                Ok((service.runtime().clone(), ruled.system))
            });
        match applied {
            Ok((runtime, ruled_system)) => {
                task.system = ruled_system;
                Some(runtime)
            }
            Err(error) => {
                report_input_error(args.events.is_some(), &format!("{error:#}"));
                return Ok(ExitCode::from(2));
            }
        }
    } else {
        None
    };

    // Detached path: freeze the request and hand it to a re-exec'd worker, then
    // return immediately. Config + full TaskSpec are already validated above, so
    // reaching here means the target resolves and every field (labels included)
    // is well-formed.
    if args.detach {
        // Finish capability and session admission before the first durable
        // task row or worker process exists. The worker independently repeats
        // admission and compares this serializable snapshot.
        let prepared: Result<vyane_kernel::PreparedDispatch> = async {
            let runtime = match existing_runtime {
                Some(runtime) => runtime,
                None => Runtime::new(loaded.config.clone(), StoragePaths::resolve()?)?,
            };
            let prepared = runtime.dispatcher.prepare(&task, plan.chain.clone())?;
            runtime
                .dispatcher
                .validate_session_admission(&task, &prepared)
                .await?;
            Ok(prepared)
        }
        .await;
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                eprintln!(
                    "{}",
                    crate::output::format_config_error_line(&format!("{error:#}"))
                );
                return Ok(ExitCode::from(2));
            }
        };
        let target_snapshot = plan
            .chain
            .iter()
            .map(|bound| TargetSnapshot::from_bound(bound, &loaded.config))
            .collect::<Result<Vec<_>>>()?;
        let mut frozen = args;
        frozen.target = plan.selector;
        frozen.system = task.system.clone();
        frozen.label = task
            .labels
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        return spawn_detached_dispatch(config_path, frozen, target_snapshot, prepared);
    }

    let mode = DispatchOutputMode::from_args(&args);
    let result =
        run_foreground_dispatch(loaded, existing_runtime, plan.chain, task, &args, mode).await;
    if mode == DispatchOutputMode::Events
        && let Err(error) = &result
    {
        // No run record exists for this failure, so the terminal event is
        // `error`. `main` still prints the error on stderr and exits 1.
        crate::dispatch_events::emit_error(&format!("{error:#}"), 1);
    }
    result
}

async fn run_foreground_dispatch(
    loaded: LoadedConfig,
    existing_runtime: Option<Runtime>,
    chain: Vec<BoundTarget>,
    task: TaskSpec,
    args: &DispatchArgs,
    mode: DispatchOutputMode,
) -> Result<ExitCode> {
    // Events mode streams whenever the target can, without needing --stream.
    let want_stream = args.stream || mode == DispatchOutputMode::Events;
    let runtime = match existing_runtime {
        Some(runtime) => runtime,
        None => Runtime::new(loaded.config.clone(), StoragePaths::resolve()?)?,
    };
    let explicit = args
        .allow_explicit_harness
        .then(|| explicit_harness_dispatcher(loaded.config, &runtime));
    let dispatcher = explicit.as_ref().unwrap_or(&runtime.dispatcher);
    // Built once and shared by both the streaming attempt and the
    // non-streaming fallback below, so a ctrl-c during the streaming path is
    // still honored if control falls through to `Dispatcher::dispatch`.
    let cancel = cancellation_token();
    let mut stream_fallback = None;

    if want_stream {
        match streamable_target(&chain, &task) {
            Some(bound) => {
                let bound = bound.clone();
                let prepared = dispatcher.prepare(&task, chain.clone())?;
                if mode == DispatchOutputMode::Events {
                    emit_dispatch_start(&task, &prepared, &chain);
                }
                match run_dispatch_streaming(dispatcher, &task, &prepared, mode, cancel.clone())
                    .await?
                {
                    Some(code) => return Ok(code),
                    // `Unsupported` from the client itself: fall through to
                    // the non-streaming path with the same prepared identity.
                    None => {
                        if args.stream {
                            eprintln!(
                                "{}",
                                crate::output::format_stream_unsupported_fallback_line(
                                    &bound.target
                                )
                            );
                        }
                        stream_fallback = Some(prepared);
                    }
                }
            }
            None if args.stream => {
                eprintln!("{}", crate::output::format_stream_not_applicable_line());
            }
            None => {}
        }
    }

    let prepared = match stream_fallback {
        Some(prepared) => prepared,
        None => {
            let prepared = dispatcher.prepare(&task, chain.clone())?;
            if mode == DispatchOutputMode::Events {
                emit_dispatch_start(&task, &prepared, &chain);
            }
            prepared
        }
    };
    let outcome = dispatcher
        .dispatch_prepared(&task, prepared, cancel)
        .await?;
    finish_foreground_dispatch(mode, outcome)
}

/// The chain qualifies for `--stream` when it is one direct-HTTP or CLI-harness
/// target (no failover) and the task names no session. The streaming path has no
/// session continuity, so `--session --stream` falls back rather than
/// half-applying session semantics (tagging a `RunRecord.session_id` while never
/// touching the session store's transcript/run_count).
fn streamable_target<'a>(chain: &'a [BoundTarget], task: &TaskSpec) -> Option<&'a BoundTarget> {
    if task.session.is_some() {
        return None;
    }
    match chain {
        [bound]
            if matches!(
                bound.transport,
                AdapterTransport::DirectHttp | AdapterTransport::CliWrap
            ) =>
        {
            Some(bound)
        }
        _ => None,
    }
}

/// Drive the single-target streaming path via the kernel's `dispatch_stream`
/// method. Deltas are printed to stdout as they arrive; the assembled
/// `RunRecord` is ledger-appended by the kernel (no CLI-side duplication).
///
/// Returns `Ok(Some(exit_code))` when the run was handled (success or failure,
/// a `RunRecord` was recorded). Returns `Ok(None)` when the client itself
/// declined streaming (`ErrorKind::Unsupported`) so the caller can fall back
/// to non-streaming `Dispatcher::dispatch`.
async fn run_dispatch_streaming(
    dispatcher: &vyane_kernel::Dispatcher,
    task: &TaskSpec,
    prepared: &vyane_kernel::PreparedDispatch,
    mode: DispatchOutputMode,
    cancel: CancellationToken,
) -> Result<Option<ExitCode>> {
    let json = mode != DispatchOutputMode::Text;
    let outcome = dispatcher
        .dispatch_stream_prepared(task, prepared, cancel, move |event| {
            if mode == DispatchOutputMode::Events {
                crate::dispatch_events::emit_stream_event(&event);
                return;
            }
            match event {
                vyane_kernel::StreamDispatchEvent::Delta(delta) => {
                    if !json {
                        print!("{delta}");
                        let _ = std::io::stdout().flush();
                    }
                }
                vyane_kernel::StreamDispatchEvent::ReasoningDelta(_)
                | vyane_kernel::StreamDispatchEvent::ToolResult { .. } => {
                    // Reasoning and tool results are not printed in text mode.
                }
                vyane_kernel::StreamDispatchEvent::ToolUse { name, summary } => {
                    if !json {
                        eprintln!(
                            "{}",
                            crate::output::format_stream_tool_use_line(&name, &summary)
                        );
                        // Progress: tool has been admitted to the stream path.
                        // Terminal ask/deny/error statuses use the same pure line
                        // with other ToolInvocationStatus tokens (WP-266/WP-267).
                        eprintln!(
                            "{}",
                            crate::output::format_tool_invocation_status_line(
                                vyane_harness::native::ToolInvocationStatus::Executed
                            )
                        );
                    }
                }
            }
        })
        .await?;

    match outcome {
        None => {
            // Client declined streaming — caller falls back to non-streaming.
            Ok(None)
        }
        Some(outcome) if mode == DispatchOutputMode::Events => {
            crate::dispatch_events::emit_outcome(&outcome);
            Ok(Some(exit_for_completed_dispatch(
                outcome.record.status,
                &outcome.persistence,
            )))
        }
        Some(outcome) => {
            if !json {
                // Trailing newline if any deltas were printed (i.e. the run
                // produced output text).
                if outcome.output.is_some() {
                    println!();
                }
            }
            let status = outcome.record.status;
            let persistence = outcome.persistence;
            let output = outcome.output;
            let native_session_id = outcome.native_session_id;

            if json {
                print_run_json(outcome.record, output, persistence, native_session_id)?;
            } else if status != RunStatus::Success
                && let Some(error) = &outcome.record.error
            {
                eprintln!("{}", crate::output::format_run_failure_line(error));
            }

            Ok(Some(exit_for_completed_dispatch(status, &persistence)))
        }
    }
}

/// Freeze the dispatch request into a one-shot in-memory envelope and spawn a
/// detached worker to run it. Prints the run id and returns without waiting.
///
/// The target chain was already resolved by the caller (so config errors have
/// exited 2 before we get here). The request crosses only the worker's piped
/// stdin; new submissions never persist `job.json` or put request fields in
/// argv/environment.
fn spawn_detached_dispatch(
    config_path: Option<PathBuf>,
    args: DispatchArgs,
    target_snapshot: Vec<TargetSnapshot>,
    prepared: vyane_kernel::PreparedDispatch,
) -> Result<ExitCode> {
    let storage = StoragePaths::resolve()?;
    let tasks_dir = crate::task::tasks_root(&storage.data_dir);
    let store = SqliteTaskStore::open(storage.task_metadata_db_path())
        .context("open durable task metadata store")?;
    let run_id = uuid::Uuid::now_v7().to_string();
    let task_digest = vyane_kernel::task_digest(&args.task);
    let target_key = args.target.clone();
    let created = store.create(
        LOCAL_TASK_OWNER,
        NewTask {
            id: run_id.clone(),
            kind: TaskKind::Dispatch,
            origin: TaskOrigin::CliDetached,
            task_digest,
            target_key,
            created_at: chrono::Utc::now(),
        },
    )?;
    let job = JobSpec {
        run_id: run_id.clone(),
        task: args.task,
        target: args.target,
        workdir: args.workdir,
        sandbox: vyane_core::Sandbox::from(args.sandbox).into(),
        system: args.system,
        timeout_secs: args.timeout,
        labels: args.label,
        session: args.session,
        config: config_path,
        target_snapshot,
        capability_plan: Some(prepared.capability_snapshot().clone()),
    };
    let envelope = WorkerEnvelope::new(job);
    let paths = TaskPaths::new(&tasks_dir, &run_id);
    if let Err(spawn_error) =
        crate::task::spawn::spawn_detached(&paths, &envelope, prepared.pinned_workdir())
    {
        let settlement = settle_spawn_failure(&store, &created, spawn_error.spawned());
        if let Err(settlement_error) = settlement {
            return Err(anyhow!(
                "spawn detached worker: {spawn_error:#}; additionally failed to settle task metadata: {settlement_error:#}"
            ));
        }
        return Err(anyhow!(spawn_error).context("spawn detached worker"));
    }

    if args.json {
        println!("{}", serde_json::json!({ "id": run_id }));
    } else {
        println!("{}", crate::output::format_run_id_line(&run_id));
    }
    Ok(ExitCode::SUCCESS)
}

/// Settle a failed spawn without ever borrowing a newer controller's epoch.
/// Before exec, only the exact create snapshot is owned. If the child attached
/// before an EPIPE, the spawn transport supplies the PID plus birth fingerprint
/// of the child it killed and reaped; only that exact controller may be settled.
fn settle_spawn_failure(
    store: &SqliteTaskStore,
    created: &TaskRecord,
    spawned: Option<&crate::task::spawn::SpawnedWorker>,
) -> Result<TaskRecord> {
    loop {
        let record = store.get(LOCAL_TASK_OWNER, &created.id)?.ok_or_else(|| {
            anyhow!(
                "durable task `{}` disappeared after spawn failure",
                created.id
            )
        })?;
        if record.state.is_terminal() {
            return Ok(record);
        }
        let owns_created = record.state == DurableTaskState::Queued
            && record.revision == created.revision
            && record.executor_epoch == created.executor_epoch
            && record.controller.is_none();
        let owns_attached = spawned.is_some_and(|spawned| {
            matches!(
                &record.controller,
                Some(ControllerRef::ProcessGroup {
                    pid,
                    pgid,
                    birth_fingerprint: Some(fingerprint),
                    ..
                }) if *pid == spawned.pid
                    && *pgid == spawned.pgid
                    && spawned.birth_fingerprint.as_deref() == Some(fingerprint.as_str())
            )
        });
        if !owns_created && !owns_attached {
            bail!(
                "task `{}` is now {} under an unrecognized executor; refusing spawn-failure settlement",
                record.id,
                record.state
            );
        }
        match store.settle(
            LOCAL_TASK_OWNER,
            &record.id,
            record.revision,
            record.executor_epoch,
            TaskSettlement::Failed {
                code: FailureCode::SpawnFailed,
                ledger_run_id: None,
                persistence: None,
            },
            chrono::Utc::now(),
        ) {
            Ok(settled) => return Ok(settled),
            Err(TaskStoreError::Conflict { .. }) => continue,
            Err(TaskStoreError::InvalidState { .. }) => {
                let latest = store.get(LOCAL_TASK_OWNER, &record.id)?.ok_or_else(|| {
                    anyhow!(
                        "durable task `{}` disappeared after spawn failure",
                        record.id
                    )
                })?;
                if latest.state.is_terminal() {
                    return Ok(latest);
                }
                return Err(anyhow!(
                    "task `{}` remained {} while spawn-failure settlement was rejected",
                    latest.id,
                    latest.state
                ));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// The detached worker: attach its exact process controller in SQLite,
/// re-resolve the frozen job, dispatch it through the normal kernel path, then
/// settle durable metadata and optionally write `output.txt`. A `SIGTERM` (from
/// `task cancel`) cancels the kernel so the run finalizes as `cancelled` with
/// its `RunRecord` still on the ledger. Old `job.json` tasks retain their
/// historical `status.json` behavior through an isolated compatibility path.
///
/// The worker owns its own process group (installed by the parent via
/// `setsid`); it never re-exec's further.
///
/// ## Two ordering invariants this shell enforces
///
/// 1. **Cancellation handler is armed before any `running` state is
///    observable.** The `SIGTERM` → [`CancellationToken`] handler is installed
///    before controller attachment changes `queued` to `running`. Any
///    canceller allowed to signal the recorded controller therefore reaches an
///    armed token handler, never a raw process teardown mid-run.
///
/// 2. **Returned failures settle durably.** [`worker_body`] errors are converted
///    to a bounded failure code in SQLite; the full diagnostic stays in the
///    private log. Abrupt process death is detected by controller identity and
///    reconciled to `interrupted` by task readers.
async fn run_worker(config_path: Option<PathBuf>, args: WorkerArgs) -> Result<ExitCode> {
    let (storage, tasks_dir) = crate::app::resolve_paths_with_tasks()?;
    let paths = TaskPaths::new(&tasks_dir, &args.id);
    let store = SqliteTaskStore::open(storage.task_metadata_db_path())
        .context("open durable task metadata store")?;
    let durable = store.get(LOCAL_TASK_OWNER, &args.id)?.is_some();

    // Invariant (1): arm the cancellation handler BEFORE running any body that
    // could publish `running`. See the doc comment above.
    let cancel = worker_cancellation_token()?;
    let worker_epoch = if durable {
        let pid = std::process::id() as i32;
        let pgid = pgid_of(pid).unwrap_or(pid);
        match attach_detached_controller(&store, &args.id, pid, pgid) {
            Ok(record) => Some(record.executor_epoch),
            Err(error) => {
                // Never borrow the current epoch after a failed attach. This
                // invocation does not own an already-running controller.
                eprintln!(
                    "{}",
                    crate::output::format_worker_error_line(&format!("{error:#}"))
                );
                return Ok(ExitCode::from(1));
            }
        }
    } else {
        None
    };

    match worker_body(
        config_path,
        &args,
        &paths,
        &store,
        worker_epoch,
        storage,
        cancel,
    )
    .await
    {
        Ok(code) => Ok(code),
        Err(error) => {
            if durable {
                // Persist only a bounded classification. The full diagnostic
                // belongs in task.log, never in task metadata.
                let settlement = worker_epoch
                    .ok_or_else(|| anyhow!("durable worker lost its executor epoch"))
                    .and_then(|epoch| {
                        settle_current_task(
                            &store,
                            &args.id,
                            epoch,
                            TaskSettlement::Failed {
                                code: FailureCode::Configuration,
                                ledger_run_id: None,
                                persistence: None,
                            },
                        )
                    });
                if let Err(settlement_error) = settlement {
                    eprintln!(
                        "{}",
                        crate::output::format_worker_metadata_settlement_failed_line(
                            &args.id,
                            &format!("{settlement_error:#}")
                        )
                    );
                }
            } else {
                // Read-only compatibility for pre-SQLite jobs. New tasks never
                // write status.json.
                let pid = std::process::id() as i32;
                let pgid = pgid_of(pid).unwrap_or(pid);
                let mut status = StatusFile::running(&args.id, pid, pgid, "-", None);
                status.state = TaskState::Error;
                status.finished_at = Some(chrono::Utc::now());
                status.error = Some(format!("{error:#}"));
                let _ = paths.write_status(&status);
            }
            eprintln!(
                "{}",
                crate::output::format_worker_error_line(&format!("{error:#}"))
            );
            Ok(ExitCode::from(1))
        }
    }
}

/// The worker's real work, factored out so [`run_worker`] can guarantee a
/// terminal status on any failure. Returns the process exit code on the happy
/// path (0 on success, 1 on a non-success terminal run); returns `Err` for any
/// setup or dispatch failure, which the caller records as a terminal `error`.
///
/// The cancellation token is passed in already-armed so the ordering invariant
/// (handler before `running`) is owned by the caller.
async fn worker_body(
    config_path: Option<PathBuf>,
    args: &WorkerArgs,
    paths: &TaskPaths,
    store: &SqliteTaskStore,
    worker_epoch: Option<u64>,
    storage: StoragePaths,
    cancel: CancellationToken,
) -> Result<ExitCode> {
    let durable = worker_epoch.is_some();
    let job = read_worker_job(args, paths)
        .with_context(|| format!("read worker request for {}", args.id))?;
    if job.run_id != args.id {
        bail!(
            "worker request run id mismatch: argv names `{}`, request names `{}`",
            args.id,
            job.run_id
        );
    }

    // The job's own recorded config override wins over any inherited flag; the
    // parent always sends it (possibly `None`).
    let config_path = job.config.clone().or(config_path);

    let loaded = load_config(config_path.as_deref())
        .with_context(|| format!("load config for {}", args.id))?;
    let mut task = task_from_job(&job)?;
    task.harness_lifecycle_reporter = Some(detached_harness_reporter(paths.clone()));
    // Reconstruct the exact parent-approved chain. Auto routes replay the same
    // frontier filtering and effort override; explicit routes resolve normally.
    let chain = if task.labels.get("routing.mode").map(String::as_str) == Some("auto") {
        vyane_service::replay_recorded_auto_chain(&loaded, &job.target, &task.labels)
    } else {
        resolve_target_chain(&loaded, &job.target)
    }
    .with_context(|| format!("resolve config/target for {}", args.id))?;
    verify_target_snapshot(&job.target_snapshot, &chain, &loaded.config)?;
    let runtime = Runtime::new(loaded.config, storage)?;
    let inherited_pin = match job.capability_plan.as_ref() {
        Some(plan) if plan.requires_inherited_workdir => {
            let canonical_path = plan.canonical_workdir.as_deref().ok_or_else(|| {
                anyhow!("frozen capability plan requires a workdir without an audit path")
            })?;
            let identity = plan.workdir_identity.as_ref().ok_or_else(|| {
                anyhow!("frozen capability plan requires a workdir without an identity")
            })?;
            Some(
                crate::task::spawn::take_inherited_pinned_workdir(canonical_path, identity)
                    .with_context(|| format!("take inherited workdir for {}", args.id))?,
            )
        }
        _ => None,
    };
    let prepared = match inherited_pin {
        Some(pinned) => {
            runtime
                .dispatcher
                .prepare_with_pinned_workdir(&task, chain.clone(), pinned)
        }
        None => runtime.dispatcher.prepare(&task, chain.clone()),
    }
    .with_context(|| format!("re-admit capability plan for {}", args.id))?;
    if let Some(expected) = job.capability_plan.as_ref() {
        prepared
            .verify_capability_snapshot(expected)
            .with_context(|| format!("verify frozen capability plan for {}", args.id))?;
    }
    runtime
        .dispatcher
        .validate_session_admission(&task, &prepared)
        .await
        .with_context(|| format!("validate session admission for {}", args.id))?;

    let workdir = job
        .workdir
        .as_ref()
        .map(|p| p.to_string_lossy().into_owned());

    // The status target is a best-effort label: the first resolved target's
    // identity reads better than the raw selector, but falls back to it.
    let target_label = chain
        .first()
        .map(|bound| bound.target.to_string())
        .unwrap_or_else(|| job.target.clone());
    let pid = std::process::id() as i32;
    let pgid = pgid_of(pid).unwrap_or(pid);

    // Announce `running` up front (atomic write) so `task list/status` observe
    // the run the instant the worker is live. The cancellation handler is
    // already armed by `run_worker`, so any observable `running` implies a
    // canceller's SIGTERM will be caught (ordering invariant 1).
    let running = (!durable)
        .then(|| StatusFile::running(&job.run_id, pid, pgid, &target_label, workdir.clone()));
    if let Some(status) = &running {
        paths.write_status(status)?;
    }

    // From here, a failure still lands as a terminal `error` (invariant 2): the
    // `?` bubbles up to `run_worker`, which overwrites this `running` file.
    let outcome = runtime
        .dispatcher
        .dispatch_prepared(&task, prepared, cancel)
        .await?;
    let record = outcome.record;
    let output = outcome.output;
    let persistence = outcome.persistence;

    // Persist the answer (if any) beside the status, then finalize status.
    if let Some(text) = output.as_deref()
        && let Err(error) = paths.write_output(text)
    {
        // The ledger/run outcome remains authoritative even if its optional
        // convenience artifact cannot be written.
        eprintln!(
            "{}",
            crate::output::format_output_write_failed_line(
                paths.output().display(),
                &format!("{error:#}")
            )
        );
    }

    if durable {
        let worker_epoch =
            worker_epoch.ok_or_else(|| anyhow!("durable worker has no attached executor epoch"))?;
        settle_current_task(
            store,
            &args.id,
            worker_epoch,
            settlement_from_run(record.status, record.run_id.clone(), &persistence),
        )?;
    } else if let Some(mut final_status) = running {
        final_status.state = run_status_to_task_state(record.status);
        final_status.finished_at = Some(record.finished_at);
        final_status.ledger_run_id = Some(record.run_id.clone());
        final_status.error = record.error.clone();
        paths.write_status(&final_status)?;
    }

    // Settlement follows the model outcome and stores the persistence result in
    // the same transaction. The parent does not wait on this process, so this
    // exit code is not what `task status` observes. `task status` reads the
    // stored result and returns 3 when the run succeeded and persistence is
    // incomplete, without classifying the model call as failed.
    Ok(exit_for_completed_dispatch(record.status, &persistence))
}

fn detached_harness_reporter(paths: TaskPaths) -> HarnessLifecycleReporter {
    let active = Arc::new(std::sync::Mutex::new(BTreeMap::<
        (i32, i32),
        HarnessControllerFile,
    >::new()));
    HarnessLifecycleReporter::new(move |event| match event {
        HarnessLifecycleEvent::Started { pid, pgid } => {
            let pid = i32::try_from(pid).map_err(|_| {
                VyaneError::new(
                    ErrorKind::Io,
                    "nested harness pid exceeded the supported range",
                )
            })?;
            let Some(birth_fingerprint) = process_birth_fingerprint(pid) else {
                return Err(VyaneError::new(
                    ErrorKind::Io,
                    "nested harness process identity was unavailable",
                ));
            };
            let controller = HarnessControllerFile {
                schema: HARNESS_CONTROLLER_SCHEMA,
                pid,
                pgid,
                started_at: chrono::Utc::now(),
                birth_fingerprint: Some(birth_fingerprint),
            };
            paths
                .write_harness_controller(&controller)
                .map_err(|error| {
                    eprintln!(
                        "{}",
                        crate::output::format_nested_harness_controller_write_failed_line(
                            paths.harness_controller().display(),
                            &format!("{error:#}")
                        )
                    );
                    VyaneError::new(ErrorKind::Io, "nested harness controller write failed")
                })?;
            active
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert((pid, pgid), controller);
            Ok(())
        }
        HarnessLifecycleEvent::Stopped {
            pid,
            pgid,
            group_empty,
        } => {
            let Ok(pid) = i32::try_from(pid) else {
                return Ok(());
            };
            let expected = active
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&(pid, pgid));
            let Some(expected) = expected else {
                return Ok(());
            };
            if !group_empty {
                // Drop/unwind has issued SIGKILL but cannot synchronously reap
                // the full group. Retain the exact sentinel sidecar so a later
                // task controller can diagnose or finish cleanup.
                return Ok(());
            }
            if let Err(error) = paths.remove_harness_controller(&expected) {
                // The group is already dead. Leave a stale exact-identity
                // sidecar for the next canceller/read to clear safely.
                eprintln!(
                    "{}",
                    crate::output::format_nested_harness_controller_cleanup_failed_line(
                        paths.harness_controller().display(),
                        &format!("{error:#}")
                    )
                );
            }
            Ok(())
        }
    })
}

/// Upper bound for the one-shot stdin request. The public CLI is constrained by
/// OS argv limits already, but the hidden worker must not accept unbounded input
/// when invoked directly.
const MAX_WORKER_ENVELOPE_BYTES: u64 = 32 * 1024 * 1024;

fn read_worker_job(args: &WorkerArgs, paths: &TaskPaths) -> Result<JobSpec> {
    let mut bytes = Vec::new();
    std::io::stdin()
        .lock()
        .take(MAX_WORKER_ENVELOPE_BYTES + 1)
        .read_to_end(&mut bytes)
        .context("read worker envelope from stdin")?;

    if bytes.is_empty() {
        // Compatibility with pre-envelope tasks and older parents, whose worker
        // stdin was `/dev/null` and whose request lives in job.json.
        return paths
            .read_job()
            .context("stdin was empty and no readable legacy job.json was available");
    }
    if bytes.len() as u64 > MAX_WORKER_ENVELOPE_BYTES {
        bail!(
            "worker stdin envelope exceeds {} bytes",
            MAX_WORKER_ENVELOPE_BYTES
        );
    }

    let envelope: WorkerEnvelope =
        serde_json::from_slice(&bytes).context("parse worker stdin envelope")?;
    if envelope.schema != WORKER_ENVELOPE_SCHEMA {
        bail!(
            "unsupported worker envelope schema {} (expected {})",
            envelope.schema,
            WORKER_ENVELOPE_SCHEMA
        );
    }
    if envelope.job.run_id != args.id {
        bail!(
            "worker envelope run id mismatch: argv names `{}`, envelope names `{}`",
            args.id,
            envelope.job.run_id
        );
    }
    Ok(envelope.job)
}

fn attach_detached_controller(
    store: &SqliteTaskStore,
    id: &str,
    pid: i32,
    pgid: i32,
) -> Result<TaskRecord> {
    loop {
        let record = store
            .get(LOCAL_TASK_OWNER, id)?
            .ok_or_else(|| anyhow!("durable task `{id}` was not found"))?;
        if !is_local_detached_dispatch(&record) {
            bail!("task `{id}` is not a local detached dispatch");
        }
        if record.state != DurableTaskState::Queued {
            bail!(
                "cannot attach detached worker to task `{id}` while it is {}",
                record.state
            );
        }
        let controller = ControllerRef::ProcessGroup {
            pid,
            pgid,
            started_at: chrono::Utc::now(),
            birth_fingerprint: process_birth_fingerprint(pid),
        };
        match store.attach_controller(
            LOCAL_TASK_OWNER,
            id,
            record.revision,
            record.executor_epoch,
            controller,
            None,
            chrono::Utc::now(),
        ) {
            Ok(attached) => return Ok(attached),
            Err(TaskStoreError::Conflict { .. }) => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

fn settlement_from_run(
    status: RunStatus,
    ledger_run_id: String,
    persistence: &vyane_kernel::DispatchPersistence,
) -> TaskSettlement {
    let ledger_run_id = Some(ledger_run_id);
    let persistence = Some(crate::output::task_persistence_from_dispatch(persistence));
    match status {
        RunStatus::Success => TaskSettlement::Succeeded {
            ledger_run_id,
            persistence,
        },
        RunStatus::Error => TaskSettlement::Failed {
            code: FailureCode::DispatchFailed,
            ledger_run_id,
            persistence,
        },
        RunStatus::Timeout => TaskSettlement::TimedOut {
            ledger_run_id,
            persistence,
        },
        RunStatus::Cancelled => TaskSettlement::Cancelled {
            ledger_run_id,
            persistence,
        },
    }
}

/// Settle against the latest revision while preserving executor-epoch
/// ownership. A concurrent cancellation may advance the revision, but a newer
/// executor epoch must never be overwritten by this worker.
fn settle_current_task(
    store: &SqliteTaskStore,
    id: &str,
    expected_executor_epoch: u64,
    settlement: TaskSettlement,
) -> Result<TaskRecord> {
    loop {
        let record = store
            .get(LOCAL_TASK_OWNER, id)?
            .ok_or_else(|| anyhow!("durable task `{id}` was not found"))?;
        if expected_executor_epoch != record.executor_epoch {
            bail!(
                "task `{id}` executor epoch advanced from {expected_executor_epoch} to {}; refusing stale settlement",
                record.executor_epoch
            );
        }
        if record.state.is_terminal() {
            return Ok(record);
        }
        match store.settle(
            LOCAL_TASK_OWNER,
            id,
            record.revision,
            record.executor_epoch,
            settlement.clone(),
            chrono::Utc::now(),
        ) {
            Ok(settled) => return Ok(settled),
            Err(TaskStoreError::Conflict { .. }) => continue,
            Err(TaskStoreError::InvalidState { .. }) => {
                let latest = store
                    .get(LOCAL_TASK_OWNER, id)?
                    .ok_or_else(|| anyhow!("durable task `{id}` was not found"))?;
                if latest.state.is_terminal() {
                    return Ok(latest);
                }
                return Err(anyhow!(
                    "task `{id}` remained {} while settlement was rejected",
                    latest.state
                ));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn interrupt_current_task(
    store: &SqliteTaskStore,
    id: &str,
    expected_executor_epoch: Option<u64>,
    code: FailureCode,
) -> Result<TaskRecord> {
    loop {
        let record = store
            .get(LOCAL_TASK_OWNER, id)?
            .ok_or_else(|| anyhow!("durable task `{id}` was not found"))?;
        if record.state.is_terminal() {
            return Ok(record);
        }
        if expected_executor_epoch.is_some_and(|epoch| epoch != record.executor_epoch) {
            return Ok(record);
        }
        match store.interrupt(
            LOCAL_TASK_OWNER,
            id,
            record.revision,
            record.executor_epoch,
            code,
            chrono::Utc::now(),
        ) {
            Ok(interrupted) => return Ok(interrupted),
            Err(TaskStoreError::Conflict { .. }) => continue,
            Err(TaskStoreError::InvalidState { .. }) => {
                let latest = store
                    .get(LOCAL_TASK_OWNER, id)?
                    .ok_or_else(|| anyhow!("durable task `{id}` was not found"))?;
                if latest.state.is_terminal()
                    || expected_executor_epoch.is_some_and(|epoch| epoch != latest.executor_epoch)
                {
                    return Ok(latest);
                }
                return Err(anyhow!(
                    "task `{id}` remained {} while interruption was rejected",
                    latest.state
                ));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

async fn run_task_list(args: TaskListArgs) -> Result<ExitCode> {
    let (storage, tasks_dir) = crate::app::resolve_paths_with_tasks()?;
    let store = SqliteTaskStore::open(storage.task_metadata_db_path())?;
    let all_records = list_all_local_tasks(&store)?;
    let durable_ids: HashSet<String> = all_records.iter().map(|record| record.id.clone()).collect();
    let mut records: Vec<TaskRecord> = all_records
        .into_iter()
        .filter(is_local_detached_dispatch)
        .collect();
    for record in &mut records {
        let paths = TaskPaths::new(&tasks_dir, &record.id);
        *record = reconcile_detached_process(&store, &paths, record.clone())?;
    }
    let mut rows: Vec<TaskRow> = records.iter().map(TaskRow::from_record).collect();
    rows.extend(
        list_tasks(&tasks_dir, &identity_probe)
            .into_iter()
            .filter(|legacy| !durable_ids.contains(legacy.id.as_str()))
            .map(|legacy| TaskRow::from_legacy(&legacy)),
    );
    rows.sort_by(|left, right| {
        right
            .created_at
            .cmp(&left.created_at)
            .then_with(|| right.id.cmp(&left.id))
    });

    if args.json {
        println!("{}", serde_json::to_string_pretty(&rows)?);
    } else if rows.is_empty() {
        println!("{}", crate::output::format_empty_task_list_line());
    } else {
        crate::output::print_task_table(&rows);
    }
    Ok(ExitCode::SUCCESS)
}

fn list_all_local_tasks(store: &SqliteTaskStore) -> Result<Vec<TaskRecord>> {
    let mut query = TaskQuery {
        kinds: vec![TaskKind::Dispatch],
        origins: vec![TaskOrigin::CliDetached],
        limit: 1_000,
        ..TaskQuery::default()
    };
    let mut records = Vec::new();
    loop {
        let page = store.list(LOCAL_TASK_OWNER, &query)?;
        records.extend(page.items);
        let Some(cursor) = page.next_cursor else {
            break;
        };
        query.cursor = Some(cursor);
    }
    Ok(records)
}

fn reconcile_detached_process(
    store: &SqliteTaskStore,
    paths: &TaskPaths,
    record: TaskRecord,
) -> Result<TaskRecord> {
    if !is_local_detached_dispatch(&record) {
        return Ok(record);
    }
    if record.state == DurableTaskState::Queued {
        // A queued row has no controller evidence. Its age alone cannot prove
        // the submitter died: a slow pipe handoff or a contended SQLite attach
        // may still be legitimate. Keep reads non-destructive; queued tasks are
        // observable and can be cancelled explicitly by exact CAS.
        return Ok(record);
    }
    if !matches!(
        record.state,
        DurableTaskState::Running | DurableTaskState::Cancelling
    ) {
        return Ok(record);
    }
    let Some(ControllerRef::ProcessGroup {
        pid,
        pgid,
        started_at,
        birth_fingerprint,
    }) = record.controller.clone()
    else {
        // Missing controller evidence is degraded control, not proof of death.
        // A status/list read must never swallow a real worker's later success.
        return Ok(record);
    };
    let failure_code =
        match verify_controller_identity(pid, pgid, started_at, birth_fingerprint.as_deref()) {
            IdentityCheck::Match => None,
            IdentityCheck::Dead
            | IdentityCheck::Mismatch(
                "process group mismatch"
                | "process start time mismatch"
                | "process birth fingerprint mismatch",
            ) => Some(FailureCode::WorkerLost),
            // An unavailable `ps`/`procfs` observation or an old record without a
            // fingerprint is not affirmative evidence that the worker changed.
            // Cancellation still fails closed, but reads remain non-destructive.
            IdentityCheck::Mismatch(_) => None,
        };
    let Some(failure_code) = failure_code else {
        return Ok(record);
    };
    // The outer worker and a CLI harness deliberately live in different
    // process groups. A dead worker is not proof that its nested harness is
    // gone: SIGKILL and crashes bypass the reporter's Drop cleanup. Keep the
    // row controllable while a sidecar may still name a live group; status/list
    // remain non-signalling reads and explicit `task cancel` performs cleanup.
    if nested_harness_group_pending(paths) {
        return Ok(record);
    }
    interrupt_current_task(store, &record.id, Some(record.executor_epoch), failure_code)
}

async fn run_task_status(args: TaskStatusArgs) -> Result<ExitCode> {
    let (storage, tasks_dir) = crate::app::resolve_paths_with_tasks()?;
    let paths = TaskPaths::new(&tasks_dir, &args.id);
    let store = SqliteTaskStore::open(storage.task_metadata_db_path())?;

    if let Some(record) = store.get(LOCAL_TASK_OWNER, &args.id)? {
        if !is_local_detached_dispatch(&record) {
            eprintln!(
                "{}",
                crate::output::format_not_local_detached_line(&args.id)
            );
            return Ok(ExitCode::from(1));
        }
        let record = reconcile_detached_process(&store, &paths, record)?;
        if args.output {
            return match paths.read_output() {
                Some(text) => {
                    print!("{text}");
                    if !text.ends_with('\n') {
                        println!();
                    }
                    Ok(ExitCode::SUCCESS)
                }
                None => {
                    eprintln!(
                        "{}",
                        crate::output::format_no_output_recorded_line(&args.id)
                    );
                    Ok(ExitCode::from(1))
                }
            };
        }
        let log_tail = paths.tail_log(10);
        if args.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&DurableTaskStatusJson {
                    task: &record,
                    log_tail: &log_tail,
                })?
            );
        } else {
            crate::output::print_durable_task_status(&record, &log_tail);
        }
        return Ok(exit_for_observed_task(&record));
    }

    let status = match paths.read_status() {
        Ok(status) => status,
        Err(_) => {
            // No readable status. Distinguish a stale submission directory (the
            // worker never published state) from a genuinely unknown id. New
            // tasks intentionally have no job.json, so use scaffold metadata.
            if paths.scaffold_mtime().is_some() {
                eprintln!(
                    "{}",
                    crate::output::format_stale_detached_status_line(
                        &args.id,
                        paths.log().display()
                    )
                );
                return Ok(ExitCode::from(1));
            }
            eprintln!(
                "{}",
                crate::output::format_no_such_detached_run_line(&args.id)
            );
            return Ok(ExitCode::from(1));
        }
    };
    let displayed = interpret_state(&status, &identity_probe);

    // `--output` prints the captured answer and nothing else.
    if args.output {
        match paths.read_output() {
            Some(text) => {
                print!("{text}");
                if !text.ends_with('\n') {
                    println!();
                }
                return Ok(ExitCode::SUCCESS);
            }
            None => {
                eprintln!(
                    "{}",
                    crate::output::format_no_output_recorded_line(&args.id)
                );
                return Ok(ExitCode::from(1));
            }
        }
    }

    let log_tail = paths.tail_log(10);

    if args.json {
        let view = crate::output::TaskStatusJson {
            status: &status,
            displayed_state: displayed.as_str(),
            log_tail: &log_tail,
        };
        println!("{}", serde_json::to_string_pretty(&view)?);
    } else {
        crate::output::print_task_status(&status, displayed, &log_tail);
    }

    // A run that finished unhappily, or an orphan, exits nonzero so scripts can
    // branch on it; `running` and `success` exit 0.
    let ok = matches!(displayed, TaskState::Running | TaskState::Success);
    Ok(if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}

async fn run_task_cancel(args: TaskCancelArgs) -> Result<ExitCode> {
    let (storage, tasks_dir) = crate::app::resolve_paths_with_tasks()?;
    let paths = TaskPaths::new(&tasks_dir, &args.id);
    let store = SqliteTaskStore::open(storage.task_metadata_db_path())?;
    if let Some(record) = store.get(LOCAL_TASK_OWNER, &args.id)? {
        return run_durable_task_cancel(&args.id, &paths, &store, record).await;
    }

    let status = match paths.read_status() {
        Ok(status) => status,
        Err(_) => {
            eprintln!(
                "{}",
                crate::output::format_no_such_detached_run_line(&args.id)
            );
            return Ok(ExitCode::from(1));
        }
    };

    // Metadata may already be terminal even though a worker crash bypassed the
    // nested harness reporter's cleanup. Explicit cancel remains the recovery
    // entrypoint for any exact sidecar left behind.
    if status.state.is_terminal() {
        if let Err(error) = cleanup_terminal_legacy_processes(&status, &paths).await {
            eprintln!(
                "{}",
                crate::output::format_task_already_cleanup_failed_line(
                    &args.id,
                    status.state.as_str(),
                    &format!("{error:#}")
                )
            );
            return Ok(ExitCode::from(1));
        }
        println!(
            "{}",
            crate::output::format_task_already_state_line(&args.id, status.state.as_str())
        );
        return Ok(ExitCode::SUCCESS);
    }

    // Process-identity gate — the guard against pid reuse. Between the worker
    // recording its pid and this cancel, the OS may have recycled that pid onto
    // an unrelated process; blindly signalling it (worse, its whole group by
    // negative pid) could kill something we never launched. Only signal if the
    // process now holding the pid still validates as *this* worker: its process
    // group matches the recorded `pgid` AND its start time matches the recorded
    // `started_at` (see `verify_identity`).
    match verify_identity(status.pid, status.pgid, status.started_at) {
        IdentityCheck::Match => {}
        IdentityCheck::Dead => {
            if let Err(error) = force_cleanup_orphaned_nested_harness(&paths).await {
                eprintln!(
                    "{}",
                    crate::output::format_worker_gone_nested_cleanup_failed_line(
                        &args.id,
                        &format!("{error:#}")
                    )
                );
                return Ok(ExitCode::from(1));
            }
            eprintln!(
                "{}",
                crate::output::format_worker_gone_nested_cleanup_complete_line(&args.id)
            );
            return Ok(ExitCode::from(1));
        }
        IdentityCheck::Mismatch(reason) => {
            if let Err(error) = force_cleanup_orphaned_nested_harness(&paths).await {
                eprintln!(
                    "{}",
                    crate::output::format_identity_mismatch_nested_cleanup_failed_line(
                        &args.id,
                        reason,
                        &format!("{error:#}")
                    )
                );
                return Ok(ExitCode::from(1));
            }
            eprintln!(
                "{}",
                crate::output::format_identity_mismatch_refuse_signal_line(&args.id, reason)
            );
            return Ok(ExitCode::from(1));
        }
    }

    // Identity confirmed: `status.pgid` is the live worker's group. SIGTERM the
    // whole group — the worker catches it and finalizes; any harness
    // grandchildren it spawned die with the group.
    let pgid = status.pgid;
    signal_group(pgid, SIGTERM);

    // First let the worker drive the nested harness's own cancellation path.
    // Only once that distinct budget is exhausted do we use the sidecar for an
    // independently verified SIGKILL.
    if wait_until(
        NESTED_HARNESS_CANCEL_GRACE,
        Duration::from_millis(100),
        || !nested_harness_group_pending(&paths),
    )
    .await
    .is_none()
    {
        // Do not require the group to look empty yet: if the outer worker is
        // SIGSTOP'ed, a killed nested leader remains its unreaped zombie until
        // the outer worker resumes or is force-killed below.
        if let Err(error) = signal_nested_harness(&paths, SIGKILL) {
            eprintln!(
                "{}",
                crate::output::format_nested_harness_identity_unavailable_line(
                    &args.id,
                    &format!("{error:#}")
                )
            );
            return Ok(ExitCode::from(1));
        }
    }

    // The nested reporter finished or an exact SIGKILL was delivered. Give the
    // worker a separate window to reap it and append ledger/terminal metadata.
    if wait_until(WORKER_SETTLEMENT_GRACE, Duration::from_millis(100), || {
        !process_group_alive(pgid)
    })
    .await
    .is_none()
    {
        // A numeric process-group id may be reused after its leader exits.
        // Revalidate the original worker at the exact escalation boundary so
        // a delayed SIGKILL can never target an unrelated replacement group.
        match verify_identity(status.pid, status.pgid, status.started_at) {
            IdentityCheck::Match => signal_group(pgid, SIGKILL),
            IdentityCheck::Dead => eprintln!(
                "{}",
                crate::output::format_worker_leader_exited_group_remains_line(&args.id)
            ),
            IdentityCheck::Mismatch(reason) => eprintln!(
                "{}",
                crate::output::format_identity_changed_before_sigkill_line(&args.id, reason)
            ),
        }
    }

    if wait_until(
        FORCED_PROCESS_CLEANUP_GRACE,
        Duration::from_millis(50),
        || !process_group_alive(pgid) && !nested_harness_group_pending(&paths),
    )
    .await
    .is_none()
    {
        eprintln!(
            "{}",
            crate::output::format_cancel_incomplete_process_groups_line(&args.id)
        );
        return Ok(ExitCode::from(1));
    }

    // Separately, wait up to 2s for the worker to write its *final* status.
    // (A clean SIGTERM finalize writes `cancelled`; a SIGKILL leaves it
    // `running`, which read-side interpretation later shows as `died`.)
    let finalized = wait_until(Duration::from_secs(2), Duration::from_millis(50), || {
        paths
            .read_status()
            .map(|s| s.state.is_terminal())
            .unwrap_or(false)
    })
    .await
    .is_some();

    if finalized {
        let final_state = paths
            .read_status()
            .map(|s| s.state.as_str().to_string())
            .unwrap_or_else(|_| "cancelled".to_string());
        println!(
            "{}",
            crate::output::format_task_final_state_line(&args.id, &final_state)
        );
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!(
            "{}",
            crate::output::format_kill_delivered_unfinalized_line(&args.id)
        );
        Ok(ExitCode::from(1))
    }
}

async fn run_durable_task_cancel(
    id: &str,
    paths: &TaskPaths,
    store: &SqliteTaskStore,
    mut record: TaskRecord,
) -> Result<ExitCode> {
    if !is_local_detached_dispatch(&record) {
        eprintln!(
            "{}",
            crate::output::format_not_local_detached_cancel_line(id)
        );
        return Ok(ExitCode::from(1));
    }
    if record.state.is_terminal() {
        return Ok(finish_observed_terminal_cancel(id, paths, &record).await);
    }

    if record.state == DurableTaskState::Queued {
        record = request_cancel_current(store, id, record.executor_epoch)?;
        if record.state.is_terminal() {
            return Ok(finish_observed_terminal_cancel(id, paths, &record).await);
        }
        // An attach may win the queued cancellation CAS. In that case continue
        // through controller verification instead of reporting false success.
    }

    let Some(ControllerRef::ProcessGroup {
        pid,
        pgid,
        started_at,
        birth_fingerprint,
    }) = record.controller.clone()
    else {
        return refuse_unverifiable_cancel(
            store,
            id,
            paths,
            "detached process controller was not recorded",
            "before signal delivery",
        )
        .await;
    };
    let controller_epoch = record.executor_epoch;

    match verify_controller_identity(pid, pgid, started_at, birth_fingerprint.as_deref()) {
        IdentityCheck::Match => {}
        IdentityCheck::Dead => {
            if let Err(error) = force_cleanup_orphaned_nested_harness(paths).await {
                return refuse_unverifiable_cancel(
                    store,
                    id,
                    paths,
                    &format!("worker is gone and nested harness cleanup failed: {error:#}"),
                    "after worker loss",
                )
                .await;
            }
            let interrupted = interrupt_current_task(
                store,
                id,
                Some(record.executor_epoch),
                FailureCode::WorkerLost,
            )?;
            return Ok(report_cancel_interruption(
                id,
                paths,
                "worker process is gone",
                &interrupted,
            )
            .await);
        }
        IdentityCheck::Mismatch(reason) => {
            if !is_proven_identity_mismatch(reason) {
                return refuse_unverifiable_cancel(
                    store,
                    id,
                    paths,
                    reason,
                    "before signal delivery",
                )
                .await;
            }
            if let Err(error) = force_cleanup_orphaned_nested_harness(paths).await {
                return refuse_unverifiable_cancel(
                    store,
                    id,
                    paths,
                    &format!(
                        "outer process identity mismatch ({reason}) and nested harness cleanup failed: {error:#}"
                    ),
                    "after proven worker replacement",
                )
                .await;
            }
            let interrupted = interrupt_current_task(
                store,
                id,
                Some(record.executor_epoch),
                FailureCode::ControlUnavailable,
            )?;
            return Ok(report_cancel_interruption(
                id,
                paths,
                &format!("process identity mismatch ({reason}); refusing to signal"),
                &interrupted,
            )
            .await);
        }
    }

    if record.state == DurableTaskState::Running {
        record = request_cancel_current(store, id, record.executor_epoch)?;
        if record.state.is_terminal() {
            return Ok(finish_observed_terminal_cancel(id, paths, &record).await);
        }
        if record.executor_epoch != controller_epoch {
            eprintln!(
                "{}",
                crate::output::format_cancel_ownership_changed_line(id)
            );
            return Ok(ExitCode::from(1));
        }
    }

    match verify_controller_identity(pid, pgid, started_at, birth_fingerprint.as_deref()) {
        IdentityCheck::Match => {}
        IdentityCheck::Dead => {
            if let Err(error) = force_cleanup_orphaned_nested_harness(paths).await {
                return refuse_unverifiable_cancel(
                    store,
                    id,
                    paths,
                    &format!(
                        "worker exited before signal delivery and nested harness cleanup failed: {error:#}"
                    ),
                    "after worker loss",
                )
                .await;
            }
            let interrupted =
                interrupt_current_task(store, id, Some(controller_epoch), FailureCode::WorkerLost)?;
            return Ok(report_cancel_interruption(
                id,
                paths,
                "worker exited before signal delivery",
                &interrupted,
            )
            .await);
        }
        IdentityCheck::Mismatch(reason) => {
            if !is_proven_identity_mismatch(reason) {
                return refuse_unverifiable_cancel(
                    store,
                    id,
                    paths,
                    reason,
                    "before signal delivery",
                )
                .await;
            }
            if let Err(error) = force_cleanup_orphaned_nested_harness(paths).await {
                return refuse_unverifiable_cancel(
                    store,
                    id,
                    paths,
                    &format!(
                        "outer process identity changed ({reason}) and nested harness cleanup failed: {error:#}"
                    ),
                    "after proven worker replacement",
                )
                .await;
            }
            let interrupted = interrupt_current_task(
                store,
                id,
                Some(controller_epoch),
                FailureCode::ControlUnavailable,
            )?;
            return Ok(report_cancel_interruption(
                id,
                paths,
                &format!("process identity changed before signal delivery ({reason})"),
                &interrupted,
            )
            .await);
        }
    }

    signal_group(pgid, SIGTERM);
    // Do not signal the nested harness independently during the graceful
    // phase. The worker's SIGTERM handler sets the cancellation token, letting
    // the harness classify the outcome as Cancelled. A direct nested TERM could
    // win the child-wait race and be misclassified as HarnessFailed. The
    // sidecar is reserved for verified SIGKILL escalation if the worker cannot
    // forward cancellation within the grace period.
    if wait_until(
        NESTED_HARNESS_CANCEL_GRACE,
        Duration::from_millis(100),
        || !nested_harness_group_pending(paths),
    )
    .await
    .is_none()
    {
        // A stopped outer worker cannot reap a SIGKILLed nested leader, so the
        // group may remain visible as a zombie until outer escalation. Signal
        // exact identity here and enforce final two-group emptiness below.
        if let Err(error) = signal_nested_harness(paths, SIGKILL) {
            return refuse_unverifiable_cancel(
                store,
                id,
                paths,
                &format!("nested harness controller unavailable: {error:#}"),
                "before SIGKILL escalation",
            )
            .await;
        }
    }

    // The harness reporter finished or an exact SIGKILL was delivered. Keep a
    // separate budget for reaping, ledger, and SQLite settlement so the outer
    // worker is not killed at the exact edge of the inner cleanup window.
    if wait_until(WORKER_SETTLEMENT_GRACE, Duration::from_millis(100), || {
        !process_group_alive(pgid)
    })
    .await
    .is_none()
    {
        match verify_controller_identity(pid, pgid, started_at, birth_fingerprint.as_deref()) {
            IdentityCheck::Match => signal_group(pgid, SIGKILL),
            IdentityCheck::Dead => {
                let interrupted = interrupt_current_task(
                    store,
                    id,
                    Some(controller_epoch),
                    FailureCode::ControlUnavailable,
                )?;
                return Ok(
                    report_cancel_interruption(
                        id,
                        paths,
                        "worker leader exited but its group remains; refusing unsafe SIGKILL escalation",
                        &interrupted,
                    )
                    .await,
                );
            }
            IdentityCheck::Mismatch(reason) => {
                if !is_proven_identity_mismatch(reason) {
                    return refuse_unverifiable_cancel(
                        store,
                        id,
                        paths,
                        reason,
                        "before SIGKILL escalation",
                    )
                    .await;
                }
                let interrupted = interrupt_current_task(
                    store,
                    id,
                    Some(controller_epoch),
                    FailureCode::ControlUnavailable,
                )?;
                return Ok(report_cancel_interruption(
                    id,
                    paths,
                    &format!(
                        "process identity changed before SIGKILL ({reason}); refusing escalation"
                    ),
                    &interrupted,
                )
                .await);
            }
        }
    }

    let process_cleanup = wait_until(
        FORCED_PROCESS_CLEANUP_GRACE,
        Duration::from_millis(50),
        || !process_group_alive(pgid) && !nested_harness_group_pending(paths),
    )
    .await
    .is_some();
    if !process_cleanup {
        let interrupted = interrupt_current_task(
            store,
            id,
            Some(controller_epoch),
            FailureCode::ControlUnavailable,
        )?;
        return Ok(report_cancel_interruption(
            id,
            paths,
            "verified signal delivery did not finish every owned process group",
            &interrupted,
        )
        .await);
    }

    let finalized = wait_until(Duration::from_secs(2), Duration::from_millis(50), || {
        store
            .get(LOCAL_TASK_OWNER, id)
            .ok()
            .flatten()
            .is_some_and(|current| current.state.is_terminal())
    })
    .await
    .is_some();

    if finalized {
        let current = store
            .get(LOCAL_TASK_OWNER, id)?
            .ok_or_else(|| anyhow!("durable task `{id}` disappeared after cancellation"))?;
        Ok(finish_observed_terminal_cancel(id, paths, &current).await)
    } else {
        let interrupted = interrupt_current_task(
            store,
            id,
            Some(record.executor_epoch),
            FailureCode::ControlUnavailable,
        )?;
        Ok(report_cancel_interruption(
            id,
            paths,
            "kill delivered; worker did not settle metadata",
            &interrupted,
        )
        .await)
    }
}

/// A control-side interruption can race the worker's own final settlement. A
/// natural terminal result is an idempotent successful no-op; only an
/// `interrupted` record produced by the failed control path exits nonzero.
async fn report_cancel_interruption(
    id: &str,
    paths: &TaskPaths,
    diagnostic: &str,
    record: &TaskRecord,
) -> ExitCode {
    if record.state.is_terminal() && !cleanup_observed_terminal(id, paths, record).await {
        return ExitCode::from(1);
    }
    if record.state != DurableTaskState::Interrupted && record.state.is_terminal() {
        println!(
            "{}",
            crate::output::format_task_already_state_line(id, record.state)
        );
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "{}",
            crate::output::format_cancel_diagnostic_line(id, diagnostic, record.state)
        );
        ExitCode::from(1)
    }
}

fn is_proven_identity_mismatch(reason: &str) -> bool {
    matches!(
        reason,
        "process group mismatch"
            | "process start time mismatch"
            | "process birth fingerprint mismatch"
    )
}

/// Process control fails closed when identity cannot be read, but absence of
/// evidence is not evidence of worker loss. Preserve the active state so a
/// later retry or the real worker's settlement remains authoritative.
async fn refuse_unverifiable_cancel(
    store: &SqliteTaskStore,
    id: &str,
    paths: &TaskPaths,
    reason: &str,
    phase: &str,
) -> Result<ExitCode> {
    let current = store
        .get(LOCAL_TASK_OWNER, id)?
        .ok_or_else(|| anyhow!("durable task `{id}` disappeared during cancellation"))?;
    if current.state.is_terminal() {
        return Ok(finish_observed_terminal_cancel(id, paths, &current).await);
    }
    eprintln!(
        "{}",
        crate::output::format_process_identity_unavailable_line(id, phase, reason, current.state)
    );
    Ok(ExitCode::from(1))
}

/// Every terminal snapshot observed by detached cancellation is also a cleanup
/// obligation. Terminal metadata can race ahead of process exit (or be written
/// by an external recovery path), so success is reported only after both exact
/// controllers have been reconciled.
async fn finish_observed_terminal_cancel(
    id: &str,
    paths: &TaskPaths,
    record: &TaskRecord,
) -> ExitCode {
    if !cleanup_observed_terminal(id, paths, record).await {
        return ExitCode::from(1);
    }
    println!(
        "{}",
        crate::output::format_task_already_state_line(id, record.state)
    );
    ExitCode::SUCCESS
}

async fn cleanup_observed_terminal(id: &str, paths: &TaskPaths, record: &TaskRecord) -> bool {
    debug_assert!(record.state.is_terminal());
    match cleanup_terminal_detached_processes(record, paths).await {
        Ok(()) => true,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_task_already_cleanup_failed_line(
                    id,
                    record.state,
                    &format!("{error:#}")
                )
            );
            false
        }
    }
}

/// Terminal metadata is not proof that its recorded OS controllers are gone:
/// an older recovery path may have terminalized a SIGSTOP'ed worker. Explicit
/// cancel cleans both exact groups, killing the outer worker as well so a
/// nested zombie can be reparented and reaped before the final emptiness check.
async fn cleanup_terminal_detached_processes(record: &TaskRecord, paths: &TaskPaths) -> Result<()> {
    let outer_pgid = match &record.controller {
        Some(ControllerRef::ProcessGroup {
            pid,
            pgid,
            started_at,
            birth_fingerprint,
        }) => {
            match verify_controller_identity(*pid, *pgid, *started_at, birth_fingerprint.as_deref())
            {
                IdentityCheck::Match => Some(*pgid),
                IdentityCheck::Dead => None,
                IdentityCheck::Mismatch(reason) if is_proven_identity_mismatch(reason) => None,
                IdentityCheck::Mismatch(reason) => {
                    bail!("terminal outer worker identity is unavailable ({reason})")
                }
            }
        }
        Some(ControllerRef::InProcess { .. }) => {
            bail!("detached task has an in-process terminal controller")
        }
        None => None,
    };

    if let Some(pgid) = outer_pgid {
        signal_group(pgid, SIGKILL);
        // A SIGSTOP'ed outer cannot reap a dead nested leader. Give its hard
        // kill a bounded chance to release/reparent that zombie before judging
        // a dead nested sentinel against a still-visible numeric PGID.
        let _ = wait_until(
            FORCED_PROCESS_CLEANUP_GRACE,
            Duration::from_millis(50),
            || !process_group_alive(pgid),
        )
        .await;
    }
    signal_nested_harness(paths, SIGKILL)?;
    if wait_until(
        FORCED_PROCESS_CLEANUP_GRACE,
        Duration::from_millis(50),
        || {
            outer_pgid.is_none_or(|pgid| !process_group_alive(pgid))
                && !nested_harness_group_pending(paths)
        },
    )
    .await
    .is_none()
    {
        bail!("terminal task controllers did not become empty after verified SIGKILL");
    }
    Ok(())
}

async fn cleanup_terminal_legacy_processes(status: &StatusFile, paths: &TaskPaths) -> Result<()> {
    let outer_pgid = match verify_identity(status.pid, status.pgid, status.started_at) {
        IdentityCheck::Match => Some(status.pgid),
        IdentityCheck::Dead => None,
        IdentityCheck::Mismatch(reason) if is_proven_identity_mismatch(reason) => None,
        IdentityCheck::Mismatch(reason) => {
            bail!("terminal legacy worker identity is unavailable ({reason})")
        }
    };
    if let Some(pgid) = outer_pgid {
        signal_group(pgid, SIGKILL);
        let _ = wait_until(
            FORCED_PROCESS_CLEANUP_GRACE,
            Duration::from_millis(50),
            || !process_group_alive(pgid),
        )
        .await;
    }
    signal_nested_harness(paths, SIGKILL)?;
    if wait_until(
        FORCED_PROCESS_CLEANUP_GRACE,
        Duration::from_millis(50),
        || {
            outer_pgid.is_none_or(|pgid| !process_group_alive(pgid))
                && !nested_harness_group_pending(paths)
        },
    )
    .await
    .is_none()
    {
        bail!("terminal legacy controllers did not become empty after verified SIGKILL");
    }
    Ok(())
}

/// Force-clean a nested harness after its outer worker can no longer forward a
/// cancellation token. The sidecar identity is verified before SIGKILL and the
/// call does not return success until the process group is empty and the exact
/// sidecar has been removed.
async fn force_cleanup_orphaned_nested_harness(paths: &TaskPaths) -> Result<()> {
    signal_nested_harness(paths, SIGKILL)?;
    if wait_until(
        FORCED_PROCESS_CLEANUP_GRACE,
        Duration::from_millis(50),
        || !nested_harness_group_pending(paths),
    )
    .await
    .is_none()
    {
        bail!("verified nested harness SIGKILL did not empty the reported process group");
    }
    Ok(())
}

/// Signal the currently reported nested CLI harness only after exact process
/// identity verification. A corrupt, stale, or temporarily unverifiable
/// sidecar is never converted into a blind PID/PGID signal.
fn signal_nested_harness(paths: &TaskPaths, signal: i32) -> Result<()> {
    let Some(controller) = paths.read_harness_controller_optional()? else {
        return Ok(());
    };
    match verify_controller_identity(
        controller.pid,
        controller.pgid,
        controller.started_at,
        controller.birth_fingerprint.as_deref(),
    ) {
        IdentityCheck::Match => {
            signal_group(controller.pgid, signal);
            Ok(())
        }
        IdentityCheck::Dead if !process_group_alive(controller.pgid) => {
            paths.remove_harness_controller(&controller)
        }
        IdentityCheck::Dead => bail!(
            "nested harness sentinel {} exited while numeric process group {} remains; refusing an unauthenticated group signal",
            controller.pid,
            controller.pgid
        ),
        IdentityCheck::Mismatch(reason) => bail!(
            "nested harness identity mismatch for pid {} pgid {} ({reason})",
            controller.pid,
            controller.pgid
        ),
    }
}

/// Conservative liveness used only to decide whether cancellation cleanup has
/// finished. An unreadable sidecar counts as pending so escalation cannot
/// silently ignore a potentially live nested process group.
fn nested_harness_group_pending(paths: &TaskPaths) -> bool {
    let controller = match paths.read_harness_controller_optional() {
        Ok(Some(controller)) => controller,
        Ok(None) => return false,
        Err(_) => return true,
    };
    let identity = verify_controller_identity(
        controller.pid,
        controller.pgid,
        controller.started_at,
        controller.birth_fingerprint.as_deref(),
    );
    match identity {
        IdentityCheck::Match | IdentityCheck::Dead => observed_nested_harness_group_pending(
            paths,
            &controller,
            identity,
            process_group_alive(controller.pgid),
        ),
        IdentityCheck::Mismatch(_) => true,
    }
}

/// Finish one already-verified nested-controller liveness observation.
///
/// Identity and process-group probes are necessarily separate syscalls. A
/// matching sentinel may exit between them; a now-empty group must therefore
/// remove the exact sidecar instead of being reported as already clean. The
/// follow-up read keeps a concurrently replaced controller pending: the
/// conditional remove never erases a different generation.
fn observed_nested_harness_group_pending(
    paths: &TaskPaths,
    controller: &HarnessControllerFile,
    identity: IdentityCheck,
    group_alive: bool,
) -> bool {
    debug_assert!(matches!(
        identity,
        IdentityCheck::Match | IdentityCheck::Dead
    ));
    if group_alive {
        return true;
    }
    if paths.remove_harness_controller(controller).is_err() {
        return true;
    }
    !matches!(paths.read_harness_controller_optional(), Ok(None))
}

fn request_cancel_current(
    store: &SqliteTaskStore,
    id: &str,
    expected_executor_epoch: u64,
) -> Result<TaskRecord> {
    loop {
        let record = store
            .get(LOCAL_TASK_OWNER, id)?
            .ok_or_else(|| anyhow!("durable task `{id}` was not found"))?;
        if record.state.is_terminal() || record.state == DurableTaskState::Cancelling {
            return Ok(record);
        }
        if record.executor_epoch != expected_executor_epoch {
            return Ok(record);
        }
        match store.request_cancel(
            LOCAL_TASK_OWNER,
            id,
            record.revision,
            record.executor_epoch,
            chrono::Utc::now(),
        ) {
            Ok(cancelling) => return Ok(cancelling),
            Err(TaskStoreError::Conflict { .. }) => continue,
            Err(TaskStoreError::InvalidState { .. }) => {
                let latest = store
                    .get(LOCAL_TASK_OWNER, id)?
                    .ok_or_else(|| anyhow!("durable task `{id}` was not found"))?;
                if latest.state.is_terminal()
                    || latest.state == DurableTaskState::Cancelling
                    || latest.executor_epoch != expected_executor_epoch
                {
                    return Ok(latest);
                }
                return Err(anyhow!(
                    "task `{id}` remained {} while cancellation was rejected",
                    latest.state
                ));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// Poll `predicate` every `interval` until it is true or `budget` elapses.
/// Returns `Some(())` if it became true in time, `None` on timeout.
async fn wait_until(
    budget: Duration,
    interval: Duration,
    mut predicate: impl FnMut() -> bool,
) -> Option<()> {
    let deadline = std::time::Instant::now() + budget;
    loop {
        if predicate() {
            return Some(());
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(interval).await;
    }
}

/// Build a `TaskSpec` from a frozen [`JobSpec`], reusing the shared task
/// assembly so a detached run and an online run are constructed identically.
fn task_from_job(job: &JobSpec) -> Result<TaskSpec> {
    let mut task = vyane_service::build_task_spec(
        job.task.clone(),
        job.workdir.clone(),
        job.sandbox.into(),
        job.system.clone(),
        job.timeout_secs,
        job.labels.clone(),
    )?;
    if let Some(session) = &job.session {
        task.session = Some(SessionRef::try_new(session.clone())?);
    }
    Ok(task)
}

/// Map a completed run's status onto the persisted task state.
fn run_status_to_task_state(status: RunStatus) -> TaskState {
    match status {
        RunStatus::Success => TaskState::Success,
        RunStatus::Error => TaskState::Error,
        RunStatus::Timeout => TaskState::Timeout,
        RunStatus::Cancelled => TaskState::Cancelled,
    }
}

fn verify_target_snapshot(
    expected: &[TargetSnapshot],
    actual: &[BoundTarget],
    config: &ResolvedConfig,
) -> Result<()> {
    // Empty snapshots retain read compatibility with jobs created before this
    // field existed. Every new detached submission writes a non-empty chain.
    if expected.is_empty() {
        return Ok(());
    }
    let actual = actual
        .iter()
        .map(|bound| TargetSnapshot::from_bound(bound, config))
        .collect::<Result<Vec<_>>>()?;
    if expected != actual {
        bail!(
            "detached target configuration changed after submission; refusing to execute stale routing labels"
        );
    }
    Ok(())
}

/// A cancellation token wired to `SIGTERM` (in addition to ctrl-c). `task
/// cancel` SIGTERMs the worker's group; catching it here cancels the kernel so
/// the dispatch unwinds and records a `cancelled` run.
fn worker_cancellation_token() -> Result<CancellationToken> {
    let token = CancellationToken::new();

    // ctrl-c, same as an online dispatch.
    let ctrl_c_token = token.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            ctrl_c_token.cancel();
        }
    });

    // SIGTERM: the signal `task cancel` delivers.
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        // Constructing the stream installs Tokio's OS handler synchronously.
        // Do this before returning the token; putting `signal(...)` inside the
        // spawned future would leave a scheduling window where SIGTERM still
        // has its default process-terminating action.
        let mut term =
            signal(SignalKind::terminate()).context("install detached worker SIGTERM handler")?;
        let term_token = token.clone();
        tokio::spawn(async move {
            term.recv().await;
            term_token.cancel();
        });
    }

    Ok(token)
}

async fn run_broadcast(config_path: Option<PathBuf>, args: BroadcastArgs) -> Result<ExitCode> {
    let rules_request = match resolve_rules_manifest_request(
        args.rules_manifest.as_deref(),
        std::env::var_os(RULES_MANIFEST_ENV),
        args.rules_target.as_deref(),
    ) {
        Ok(request) => request,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };
    // Same config-phase exit-code contract as `run_dispatch`.
    let phase = precheck_rules_manifest(rules_request.as_ref())
        .and_then(|()| load_config(config_path.as_deref()))
        .and_then(|loaded| {
            let targets = split_targets(&args.targets)?;
            if args.compare && targets.len() > vyane_service::MAX_BROADCAST_COMPARE_TARGETS {
                return Err(anyhow::Error::from(vyane_service::BroadcastCompareLimit));
            }
            let mut chains = Vec::with_capacity(targets.len());
            for target in &targets {
                chains.push(resolve_target_chain(&loaded, target)?);
            }
            Ok((loaded, targets, chains))
        });
    let (loaded, targets, chains) = match phase {
        Ok(value) => value,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };
    let json = args.json;
    let compare = args.compare;
    let mut task = task_from_broadcast(args)?;
    vyane_service::validate_user_routing_labels(&task.labels)?;
    let runtime = if let Some((manifest_path, explicit_target)) = rules_request {
        let rules_target = explicit_target.as_deref().unwrap_or(DEFAULT_RULES_TARGET);
        let rules_config = vyane_service::ServiceRulesConfig::new(&manifest_path, rules_target);
        let applied = VyaneService::from_loaded(loaded)
            .and_then(|service| service.with_rules_manifest(&rules_config))
            .and_then(|service| {
                let ruled = service.task_from_dispatch(vyane_service::DispatchParams {
                    task: task.prompt.clone(),
                    target: rules_target.to_owned(),
                    workdir: task.workdir.clone(),
                    sandbox: task.sandbox,
                    session: None,
                    system: task.system.clone(),
                    timeout_secs: task.timeout.map(|duration| duration.as_secs()),
                    labels: Vec::new(),
                })?;
                Ok((service.runtime().clone(), ruled.system))
            });
        match applied {
            Ok((runtime, ruled_system)) => {
                task.system = ruled_system;
                runtime
            }
            Err(error) => {
                eprintln!(
                    "{}",
                    crate::output::format_config_error_line(&format!("{error:#}"))
                );
                return Ok(ExitCode::from(2));
            }
        }
    } else {
        Runtime::new(loaded.config, StoragePaths::resolve()?)?
    };
    let cancel = cancellation_token();
    let results = runtime.dispatcher.broadcast(&task, chains, cancel).await;

    let mut rows = Vec::with_capacity(results.len());
    let mut json_rows = Vec::with_capacity(results.len());
    let mut run_failed = false;
    let mut persistence_incomplete = false;

    for (target, result) in targets.into_iter().zip(results) {
        match result {
            Ok(outcome) => {
                if outcome.record.status != RunStatus::Success {
                    run_failed = true;
                }
                if !outcome.persistence.is_complete() {
                    persistence_incomplete = true;
                    eprintln!(
                        "{}",
                        crate::output::format_dispatch_persistence_warning_line(
                            &outcome.persistence
                        )
                    );
                }
                let record = outcome.record;
                let output = outcome.output;
                json_rows.push(BroadcastJson {
                    target: target.clone(),
                    record: Some(record.clone()),
                    output: output.clone(),
                    error: None,
                    persistence: Some(outcome.persistence),
                });
                rows.push(BroadcastRow {
                    target,
                    record: Some(record),
                    output,
                    error: None,
                });
            }
            Err(error) => {
                run_failed = true;
                let message = error.to_string();
                json_rows.push(BroadcastJson {
                    target: target.clone(),
                    record: None,
                    output: None,
                    error: Some(message.clone()),
                    persistence: None,
                });
                rows.push(BroadcastRow {
                    target,
                    record: None,
                    output: None,
                    error: Some(message),
                });
            }
        }
    }

    let comparison = if compare {
        let inputs: Vec<_> = rows
            .iter()
            .map(|row| vyane_service::BroadcastCompareInput {
                target: &row.target,
                record: row.record.as_ref(),
                output: row.output.as_deref(),
            })
            .collect();
        Some(vyane_service::compare_broadcast_results(&inputs)?)
    } else {
        None
    };
    if json {
        if let Some(comparison) = comparison {
            let body = serde_json::json!({"results": json_rows, "comparison": comparison});
            println!("{}", serde_json::to_string_pretty(&body)?);
        } else {
            println!("{}", serde_json::to_string_pretty(&json_rows)?);
        }
    } else {
        crate::output::print_broadcast_table(&rows);
        if let Some(comparison) = comparison {
            print!(
                "{}",
                crate::output::format_broadcast_comparison(&comparison)
            );
        }
    }

    // Exit 1 means at least one model call failed. Exit 3 means every call
    // finished and at least one post-run write did not. Callers must not
    // treat 3 as "run the task again".
    Ok(if run_failed {
        ExitCode::from(1)
    } else if persistence_incomplete {
        ExitCode::from(3)
    } else {
        ExitCode::SUCCESS
    })
}

async fn harness_available(kind: HarnessKind) -> bool {
    match kind {
        HarnessKind::ClaudeCode => ClaudeCodeHarness::new().available().await,
        HarnessKind::CodexCli => CodexCliHarness::new().available().await,
        HarnessKind::OpenCode | HarnessKind::Other(_) => false,
    }
}

/// Print one feedback/outcome failure and return its exit code.
///
/// Caller-input errors (`Config`) exit 2; a missing or foreign run and storage
/// failures exit 1. Only fixed service messages are printed: no path, no raw
/// I/O error, and no echo of the rejected input.
fn print_feedback_error(error: &anyhow::Error, json: bool) -> ExitCode {
    let found = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<VyaneError>());
    let kind = found.map_or(ErrorKind::Other, |error| error.kind);
    let message = match (kind, found) {
        (ErrorKind::Config | ErrorKind::NotFound, Some(error)) => error.message.clone(),
        _ => {
            tracing::warn!(error_kind = kind.as_str(), "feedback storage failure");
            "feedback storage unavailable".to_owned()
        }
    };
    if json {
        eprintln!(
            "{}",
            serde_json::json!({
                "status": "error",
                "error": { "kind": kind.as_str(), "message": message },
            })
        );
    } else {
        eprintln!("{}", crate::output::format_error_line(&message));
    }
    ExitCode::from(if kind == ErrorKind::Config { 2 } else { 1 })
}

fn feedback_config_error(message: &'static str) -> anyhow::Error {
    VyaneError::new(ErrorKind::Config, message).into()
}

async fn run_feedback(command: FeedbackCommand) -> Result<ExitCode> {
    let json = match &command {
        FeedbackCommand::Rate(args) => args.json,
        FeedbackCommand::List(args) => args.json,
    };
    let service = match StoragePaths::resolve().and_then(VyaneService::from_local_storage) {
        Ok(service) => service,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "open feedback storage");
            let error = anyhow::Error::from(VyaneError::new(ErrorKind::Io, "open storage"));
            return Ok(print_feedback_error(&error, json));
        }
    };
    let result = match command {
        FeedbackCommand::Rate(args) => run_feedback_rate(&service, args).await,
        FeedbackCommand::List(args) => run_feedback_list(&service, args).await,
    };
    Ok(result.unwrap_or_else(|error| print_feedback_error(&error, json)))
}

async fn run_feedback_rate(service: &VyaneService, args: FeedbackRateArgs) -> Result<ExitCode> {
    let (run_id, raw_rating) = match (args.last, args.run_id, args.rating) {
        (false, Some(run_id), Some(rating)) => (Some(run_id), rating),
        (true, Some(rating), None) => (None, rating),
        (true, _, _) => {
            return Err(feedback_config_error(
                "with --last, pass only RATING (feedback rate --last <RATING>)",
            ));
        }
        (false, _, _) => {
            return Err(feedback_config_error(
                "expected RUN_ID and RATING (feedback rate <RUN_ID> <RATING>)",
            ));
        }
    };
    let rating = raw_rating
        .parse::<u8>()
        .map_err(|_| feedback_config_error("rating must be an integer from 1 to 5"))
        .and_then(|value| {
            vyane_ledger::Rating::try_from(value)
                .map(vyane_ledger::Rating::get)
                .map_err(anyhow::Error::from)
        })?;
    if let Some(source) = args.source.as_deref() {
        source.parse::<vyane_ledger::FeedbackSource>()?;
    }
    let run_id = match run_id {
        Some(run_id) => run_id,
        None => service.last_run_id().await?,
    };
    let view = service
        .record_feedback(&run_id, rating, args.source.as_deref())
        .await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&view)?);
    } else {
        println!("{}", crate::output::format_feedback_line(&view));
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_feedback_list(service: &VyaneService, args: FeedbackListArgs) -> Result<ExitCode> {
    let list = service
        .feedback(args.run_id.as_deref(), Some(args.limit))
        .await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&list)?);
    } else {
        for view in &list.items {
            println!("{}", crate::output::format_feedback_line(view));
        }
        if list.skipped_lines > 0 {
            eprintln!(
                "{}",
                crate::output::format_feedback_skipped_line(list.skipped_lines)
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_history_outcomes(args: HistoryArgs) -> Result<ExitCode> {
    let json = args.json;
    let result = async {
        if args
            .since
            .zip(args.until)
            .is_some_and(|(since, until)| since > until)
        {
            return Err(feedback_config_error("since must not be later than until"));
        }
        // Parsed here rather than by clap so a rejected value is never echoed.
        let group_by = match args.group_by.as_deref() {
            None => vyane_service::DEFAULT_OUTCOME_GROUP_BY.to_vec(),
            Some(raw) => vyane_service::parse_outcome_group_by(raw)?,
        };
        let status = args
            .status
            .as_deref()
            .map(vyane_service::parse_run_status_filter)
            .transpose()?;
        let service = VyaneService::from_local_storage(StoragePaths::resolve()?)?;
        service
            .outcomes(
                vyane_service::HistoryFilter {
                    limit: None,
                    provider: args.provider,
                    status,
                    since: args.since,
                    until: args.until,
                },
                group_by,
                args.include_auto_ratings,
            )
            .await
    }
    .await;
    let report = match result {
        Ok(report) => report,
        Err(error) => return Ok(print_feedback_error(&error, json)),
    };
    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        crate::output::print_outcome_report(&report);
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_history(args: HistoryArgs) -> Result<ExitCode> {
    if args.outcomes {
        return run_history_outcomes(args).await;
    }
    // Parsed here rather than by clap so a rejected value is never echoed.
    let status = match args
        .status
        .as_deref()
        .map(vyane_service::parse_run_status_filter)
        .transpose()
    {
        Ok(status) => status,
        Err(error) => {
            eprintln!("{}", crate::output::format_error_line(&error.message));
            return Ok(ExitCode::from(2));
        }
    };
    if args
        .since
        .zip(args.until)
        .is_some_and(|(since, until)| since > until)
    {
        bail!("since must not be later than until");
    }
    let labels = args
        .labels
        .iter()
        .map(|label| {
            label
                .split_once('=')
                .filter(|(key, _)| !key.is_empty())
                .ok_or_else(|| {
                    anyhow!("history label filter must be KEY=VALUE with a nonempty key")
                })
        })
        .collect::<Result<Vec<_>>>()?;
    if !args.stats && args.limit == 0 {
        if args.json {
            println!("[]");
        }
        return Ok(ExitCode::SUCCESS);
    }
    if args.include_archives {
        return run_history_archives(&args, status, &labels).await;
    }
    let has_local_filters = args.session.is_some() || !labels.is_empty();
    // These predicates inspect only the already owner-scoped local records.
    // They are not fields of the generic HTTP/MCP history filters or views.
    let matches_local = |record: &RunRecord| {
        args.session
            .as_deref()
            .is_none_or(|session| record.session_id.as_deref() == Some(session))
            && labels
                .iter()
                .all(|&(key, value)| record.labels.get(key).is_some_and(|actual| actual == value))
    };
    if args.stats {
        let service = vyane_service::VyaneService::from_local_storage(StoragePaths::resolve()?)?;
        let mut records = service
            .history(vyane_service::HistoryFilter {
                limit: Some(usize::MAX),
                provider: args.provider,
                status,
                since: args.since,
                until: args.until,
            })
            .await?;
        records.retain(matches_local);
        let stats = vyane_service::HistoryStats::from_records(&records);
        crate::history_view::emit_stats(&stats, args.json)?;
        return Ok(ExitCode::SUCCESS);
    }
    let runtime = Runtime::new(ResolvedConfig::default(), StoragePaths::resolve()?)?;
    let mut records = runtime
        .ledger
        .query(RunQuery {
            owner: Some("local".to_string()),
            provider: args.provider.map(ProviderId::new),
            status,
            since: args.since,
            until: args.until,
            limit: Some(if has_local_filters {
                usize::MAX
            } else {
                args.limit
            }),
        })
        .await?;
    if has_local_filters {
        records.retain(matches_local);
        records.truncate(args.limit);
    }

    if args.provenance {
        crate::history_view::emit_provenance(&records, args.json)?;
    } else if args.json {
        println!("{}", serde_json::to_string_pretty(&records)?);
    } else {
        for record in &records {
            crate::output::print_record_line(record);
        }
    }

    Ok(ExitCode::SUCCESS)
}

async fn run_history_archives(
    args: &HistoryArgs,
    status: Option<RunStatus>,
    labels: &[(&str, &str)],
) -> Result<ExitCode> {
    let paths = StoragePaths::resolve()?;
    let mut records = crate::history_view::query_including_archives(
        &paths.ledger_path,
        &crate::history_view::HistorySelect {
            provider: args.provider.as_deref(),
            status,
            since: args.since,
            until: args.until,
            session: args.session.as_deref(),
            labels,
        },
    )?;
    if args.stats {
        let stats = vyane_service::HistoryStats::from_records(&records);
        crate::history_view::emit_stats(&stats, args.json)?;
        return Ok(ExitCode::SUCCESS);
    }
    records.truncate(args.limit);
    if args.provenance {
        crate::history_view::emit_provenance(&records, args.json)?;
    } else if args.json {
        println!("{}", serde_json::to_string_pretty(&records)?);
    } else {
        for record in &records {
            crate::output::print_record_line(record);
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_sessions(args: SessionsArgs) -> Result<ExitCode> {
    let runtime = Runtime::new(ResolvedConfig::default(), StoragePaths::resolve()?)?;
    let sessions = runtime.sessions.list("local").await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&sessions)?);
    } else {
        for session in &sessions {
            crate::output::print_legacy_session_line(session);
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_session(command: SessionCommand) -> Result<ExitCode> {
    run_session_with_paths(command, StoragePaths::resolve()).await
}

async fn run_session_with_paths(
    command: SessionCommand,
    paths: Result<StoragePaths>,
) -> Result<ExitCode> {
    let json = match &command {
        SessionCommand::List(args) => args.json,
        SessionCommand::Inspect(args) => args.json,
        SessionCommand::ResetNative(args) => args.json,
    };
    let paths = match paths {
        Ok(paths) => paths,
        Err(_) => return print_session_control_error(ErrorKind::Io, json),
    };
    let service = match VyaneService::from_local_storage(paths) {
        Ok(service) => service,
        Err(_) => return print_session_control_error(ErrorKind::Io, json),
    };
    match command {
        SessionCommand::List(args) => {
            let sessions = match service.session_views().await {
                Ok(sessions) => sessions,
                Err(error) => {
                    return print_session_control_error(vyane_error_kind(&error), args.json);
                }
            };
            if args.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "status": "ok",
                        "operation": "list",
                        "items": sessions,
                    }))?
                );
            } else {
                for session in &sessions {
                    crate::output::print_session_view_line(session);
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        SessionCommand::Inspect(args) => run_session_inspect(&service, args).await,
        SessionCommand::ResetNative(args) => run_session_reset_native(&service, args).await,
    }
}

fn vyane_error_kind(error: &anyhow::Error) -> ErrorKind {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<VyaneError>())
        .map_or(ErrorKind::Other, |error| error.kind)
}

async fn run_session_inspect(service: &VyaneService, args: SessionInspectArgs) -> Result<ExitCode> {
    match service.session(&args.id).await {
        Ok(Some(session)) => {
            print_session_view("inspect", &session, args.json)?;
            Ok(ExitCode::SUCCESS)
        }
        Ok(None) => Ok(print_session_control_error(ErrorKind::NotFound, args.json)?),
        Err(error) => Ok(print_session_control_error(error.kind, args.json)?),
    }
}

async fn run_session_reset_native(
    service: &VyaneService,
    args: SessionResetNativeArgs,
) -> Result<ExitCode> {
    match service
        .reset_native_session(&args.id, args.expected_revision)
        .await
    {
        Ok(session) => {
            // Kind-only pure Reset transition on success (WP-428); revision stays
            // out of the closed token.
            let transition = vyane_core::NativeSessionTransition::Reset {
                expected_revision: args.expected_revision,
            };
            tracing::info!(
                transition = transition.as_str(),
                "{}",
                crate::output::format_native_session_transition_line(&transition)
            );
            print_session_view("reset_native", &session, args.json)?;
            Ok(ExitCode::SUCCESS)
        }
        Err(error) => Ok(print_session_control_error(error.kind, args.json)?),
    }
}

fn print_session_view(operation: &'static str, session: &SessionView, json: bool) -> Result<()> {
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "status": "ok",
                "operation": operation,
                "session": session,
            }))?
        );
    } else {
        crate::output::print_session_view_line(session);
    }
    Ok(())
}

fn print_session_control_error(kind: ErrorKind, json: bool) -> Result<ExitCode> {
    // Kind-only pure ErrorKind on session control failure (WP-429).
    tracing::warn!(
        error_kind = kind.as_str(),
        "{}",
        crate::output::format_error_kind_line_token(kind)
    );
    let view = crate::output::session_control_error_view(kind);
    if json {
        eprintln!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "status": "error",
                "error": {
                    "kind": view.kind_code,
                    "message": view.message,
                    "retryable": false,
                    "inspect_before_retry": view.inspect_before_retry,
                },
            }))?
        );
    } else {
        eprintln!(
            "{}",
            crate::output::format_session_control_error_line(&view)
        );
    }
    Ok(ExitCode::from(view.exit_code))
}

async fn submit_daemon_workflow(args: WorkflowSubmitArgs) -> Result<ExitCode> {
    let WorkflowSubmitArgs {
        file,
        id,
        vars,
        json,
    } = args;
    let vars = match parse_vars(vars) {
        Ok(vars) => vars,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };

    // The resident daemon cannot isolate steps in worktrees. Fail closed on
    // the bounded TOML alone, before contacting the daemon or reading prompt
    // files. A file that cannot be read or parsed here falls through to the
    // established path, which reports it after authentication.
    if matches!(
        vyane_workflow::workflow_file_requests_isolation(&file),
        Ok(true)
    ) {
        let error = WorkflowError::IsolationUnsupported {
            reason: ISOLATION_UNSUPPORTED_BY_DAEMON,
        };
        print_workflow_error(&error);
        return Ok(workflow_error_exit(&error));
    }

    // Submission is daemon-only. Authenticate the exact resident daemon before
    // reading and packaging a potentially large local source tree; there is no
    // foreground fallback on any control or transport failure.
    let client = DaemonWorkflowClient::connect()
        .await
        .context("workflow was definitely not submitted")?;
    let bundle = match WorkflowSourceBundle::from_path(&file) {
        Ok(bundle) => bundle,
        Err(error) => {
            print_workflow_error(&error);
            return Ok(workflow_error_exit(&error));
        }
    };
    let execution_cwd = canonical_workflow_submission_cwd()?;
    // Generate only after all bounded workflow sources were collected. The
    // caller can instead supply this exact UUIDv7 for an idempotent retry.
    let run_id = id.unwrap_or_else(WorkflowRunId::generate);

    // stderr remains separate from successful `--json` stdout. Flush before
    // POST so a timeout/reset can always be reconciled with this exact id.
    {
        let stderr = std::io::stderr();
        let mut stderr = stderr.lock();
        if json {
            writeln!(stderr, "{}", workflow_submission_id_event(&run_id))
        } else {
            writeln!(stderr, "workflow submission id: {run_id}")
        }
        .context("workflow was definitely not submitted: write submission id")?;
        stderr
            .flush()
            .context("workflow was definitely not submitted: flush submission id")?;
    }

    let view = match client.submit(&run_id, execution_cwd, bundle, vars).await {
        Ok(view) => view,
        Err(error) => {
            if json {
                eprintln!("{}", serde_json::to_string(&error.json_value())?);
            } else {
                eprintln!("{}", crate::output::format_error_line(&error.to_string()));
            }
            return Ok(ExitCode::from(error.exit_code()));
        }
    };
    if json {
        println!("{}", serde_json::to_string_pretty(&view)?);
    } else {
        crate::output::print_daemon_workflow_view(&view);
    }
    Ok(ExitCode::SUCCESS)
}

fn workflow_submission_id_event(run_id: &WorkflowRunId) -> serde_json::Value {
    serde_json::json!({
        "event": "workflow_submission_id",
        "workflow_run_id": run_id,
    })
}

fn canonical_workflow_submission_cwd() -> Result<PathBuf> {
    let current = std::env::current_dir()
        .context("workflow was definitely not submitted: read current directory")?;
    let canonical = std::fs::canonicalize(current)
        .context("workflow was definitely not submitted: canonicalize current directory")?;
    if !canonical.is_absolute() {
        bail!("workflow was definitely not submitted: canonical current directory is not absolute");
    }
    if canonical.to_str().is_none() {
        bail!("workflow was definitely not submitted: canonical current directory is not UTF-8");
    }
    Ok(canonical)
}

async fn status_daemon_workflow(args: WorkflowStatusArgs) -> Result<ExitCode> {
    let client = DaemonWorkflowClient::connect().await?;
    let view = client.status(&args.wf_run_id).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&view)?);
    } else {
        crate::output::print_daemon_workflow_view(&view);
    }
    Ok(ExitCode::SUCCESS)
}

async fn cancel_daemon_workflow(args: WorkflowCancelArgs) -> Result<ExitCode> {
    let client = DaemonWorkflowClient::connect().await?;
    let task = client.cancel(&args.wf_run_id).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&task)?);
    } else {
        println!(
            "{}",
            crate::output::format_workflow_cancel_line(&task.id, task.state)
        );
    }
    Ok(ExitCode::SUCCESS)
}

fn plan_workflow(args: WorkflowPlanArgs) -> Result<ExitCode> {
    let plan = match Workflow::from_path(&args.file).and_then(|workflow| workflow.compile_plan()) {
        Ok(plan) => plan,
        Err(error) => {
            print_workflow_error(&error);
            return Ok(workflow_error_exit(&error));
        }
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&plan)?);
    } else {
        println!("Workflow: {}", plan.name);
        println!("Static plan: targets are unresolved; templates are not rendered.");
        println!(
            "Steps: {}; max concurrency: {}; requested maximum sandbox: {}",
            plan.steps.len(),
            plan.max_concurrency,
            plan.capability_manifest.maximum_sandbox.as_str()
        );
        for step in &plan.steps {
            let isolation = if step.isolation.is_none() {
                String::new()
            } else {
                format!(" | isolation={}", step.isolation.as_str())
            };
            println!(
                "  {} | needs: [{}] | targets: [{}] | requested sandbox: {}{isolation}",
                step.id,
                step.needs.join(", "),
                step.targets.target_names().join(", "),
                step.sandbox.as_str()
            );
        }
        println!("Plan digest: {}", plan.plan_sha256);
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_workflow(config_path: Option<PathBuf>, args: WorkflowRunArgs) -> Result<ExitCode> {
    let vars = match parse_vars(args.vars) {
        Ok(vars) => vars,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };
    let phase = load_config(config_path.as_deref()).and_then(|loaded| {
        let wf = Workflow::from_path(&args.file).map_err(anyhow::Error::from)?;
        Ok((loaded, wf))
    });
    let (loaded, wf) = match phase {
        Ok(value) => value,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };

    let paths = StoragePaths::resolve()?;
    let runtime = Runtime::new(loaded.config.clone(), paths.clone())?;
    let resolver = Arc::new(CliWorkflowResolver::new(loaded, runtime.dispatcher.clone()));
    let mut engine = WorkflowEngine::new(
        Arc::new(runtime.dispatcher.clone()),
        resolver,
        paths.workflows_dir.clone(),
    )
    .with_worktree_provisioner(foreground_worktree_provisioner(&paths));
    if !args.json {
        engine = engine.with_observer(Arc::new(CliWorkflowObserver));
    }

    let outcome = match engine.run(&wf, vars, cancellation_token()).await {
        Ok(outcome) => outcome,
        Err(error) => {
            print_workflow_error(&error);
            return Ok(workflow_error_exit(&error));
        }
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&outcome)?);
    } else {
        crate::output::print_workflow_summary(&outcome);
    }
    Ok(if outcome.status.is_success() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}

async fn resume_workflow(
    config_path: Option<PathBuf>,
    args: WorkflowResumeArgs,
) -> Result<ExitCode> {
    if !args.vars.is_empty() {
        eprintln!(
            "{}",
            crate::output::format_config_error_line(
                "workflow resume uses variables from the journal; --var is not allowed"
            )
        );
        return Ok(ExitCode::from(2));
    }
    let phase = load_config(config_path.as_deref()).and_then(|loaded| {
        let wf = Workflow::from_path(&args.file).map_err(anyhow::Error::from)?;
        Ok((loaded, wf))
    });
    let (loaded, wf) = match phase {
        Ok(value) => value,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };

    let paths = StoragePaths::resolve()?;
    let runtime = Runtime::new(loaded.config.clone(), paths.clone())?;
    let resolver = Arc::new(CliWorkflowResolver::new(loaded, runtime.dispatcher.clone()));
    let mut engine = WorkflowEngine::new(
        Arc::new(runtime.dispatcher.clone()),
        resolver,
        paths.workflows_dir.clone(),
    )
    .with_worktree_provisioner(foreground_worktree_provisioner(&paths));
    if !args.json {
        engine = engine.with_observer(Arc::new(CliWorkflowObserver));
    }

    let outcome = match engine
        .resume(&args.wf_run_id, &wf, cancellation_token())
        .await
    {
        Ok(outcome) => outcome,
        Err(error) => {
            print_workflow_error(&error);
            return Ok(workflow_error_exit(&error));
        }
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&outcome)?);
    } else {
        crate::output::print_workflow_summary(&outcome);
    }
    Ok(if outcome.status.is_success() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}

async fn replay_workflow(
    config_path: Option<PathBuf>,
    args: WorkflowReplayArgs,
) -> Result<ExitCode> {
    if !args.vars.is_empty() {
        eprintln!(
            "{}",
            crate::output::format_config_error_line(
                "workflow replay uses variables from the source journal; --var is not allowed"
            )
        );
        return Ok(ExitCode::from(2));
    }
    let phase = load_config(config_path.as_deref()).and_then(|loaded| {
        let wf = Workflow::from_path(&args.file).map_err(anyhow::Error::from)?;
        Ok((loaded, wf))
    });
    let (loaded, wf) = match phase {
        Ok(value) => value,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };

    let paths = StoragePaths::resolve()?;
    let runtime = Runtime::new(loaded.config.clone(), paths.clone())?;
    let resolver = Arc::new(CliWorkflowResolver::new(loaded, runtime.dispatcher.clone()));
    let mut engine = WorkflowEngine::new(
        Arc::new(runtime.dispatcher.clone()),
        resolver,
        paths.workflows_dir.clone(),
    )
    .with_worktree_provisioner(foreground_worktree_provisioner(&paths));
    if !args.json {
        engine = engine.with_observer(Arc::new(CliWorkflowObserver));
    }

    let new_id = args.id.unwrap_or_else(WorkflowRunId::generate);
    // Publish and flush the exact identity before create-only journal
    // publication or any live suffix call. A killed foreground process can
    // therefore be reconciled without generating a second replay identity.
    {
        let stderr = std::io::stderr();
        let mut stderr = stderr.lock();
        if args.json {
            writeln!(
                stderr,
                "{}",
                workflow_replay_id_event(&args.source_wf_run_id, &new_id)
            )
        } else {
            writeln!(stderr, "workflow replay id: {new_id}")
        }
        .context("workflow replay was definitely not started: write replay id")?;
        stderr
            .flush()
            .context("workflow replay was definitely not started: flush replay id")?;
    }
    let outcome = match engine
        .replay_with_id(
            new_id,
            args.source_wf_run_id.as_str(),
            &wf,
            cancellation_token(),
        )
        .await
    {
        Ok(outcome) => outcome,
        Err(error) => {
            print_workflow_error(&error);
            return Ok(workflow_error_exit(&error));
        }
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&outcome)?);
    } else {
        crate::output::print_workflow_summary(&outcome);
    }
    Ok(if outcome.status.is_success() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}

fn workflow_replay_id_event(
    source_wf_run_id: &WorkflowRunId,
    new_wf_run_id: &WorkflowRunId,
) -> serde_json::Value {
    serde_json::json!({
        "event": "workflow_replay_id",
        "source_workflow_run_id": source_wf_run_id,
        "workflow_run_id": new_wf_run_id,
    })
}

async fn run_review_command(config_path: Option<PathBuf>, args: ReviewArgs) -> Result<ExitCode> {
    let reviewers = crate::review::ReviewArgs::parse_reviewers(&args.reviewers);
    if reviewers.len() < 2 {
        eprintln!(
            "{}",
            crate::output::format_config_error_line(
                "--reviewers needs at least 2 targets for independent review"
            )
        );
        return Ok(ExitCode::from(2));
    }

    let loaded = match load_config(config_path.as_deref()) {
        Ok(loaded) => loaded,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };

    let paths = StoragePaths::resolve()?;
    let runtime = Runtime::new(loaded.config.clone(), paths.clone())?;
    let resolver = Arc::new(CliWorkflowResolver::new(loaded, runtime.dispatcher.clone()));
    let json = args.json;

    let review_args = crate::review::ReviewArgs {
        task: args.task,
        implementer: args.implementer,
        reviewers,
        synthesizer: args.synthesizer,
        workdir: args.workdir,
        timeout_secs: args.timeout_secs,
    };

    let outcome = match crate::review::run_review(
        review_args,
        Arc::new(runtime.dispatcher.clone()),
        resolver,
        paths.workflows_dir.clone(),
        cancellation_token(),
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(1));
        }
    };

    if json {
        println!("{}", serde_json::to_string_pretty(&outcome)?);
    } else {
        crate::output::print_workflow_summary(&outcome);
    }
    Ok(if outcome.status.is_success() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}

async fn run_route_command(config_path: Option<PathBuf>, args: RouteArgs) -> Result<ExitCode> {
    let loaded = match load_config(config_path.as_deref()) {
        Ok(loaded) => loaded,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };

    let extra_tags = args
        .tags
        .as_deref()
        .map(|t| {
            t.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let candidate_profiles = args
        .candidates
        .as_deref()
        .map(|c| {
            c.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let route_params = vyane_service::RouteParams {
        task: args.task,
        stage: args.stage,
        explicit_tier: args.tier,
        explicit_effort: None,
        extra_tags,
        changed_files: args.changed_files,
        dependency_edges: args.dependency_edges,
        retry_count: args.retry_count,
        candidate_profiles,
        allow_frontier: !args.no_frontier,
        quota_snapshot: args.quota_snapshot,
    };

    let result = match vyane_service::route_task(&loaded.config, route_params) {
        Ok(result) => result,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(1));
        }
    };

    if args.json {
        println!("{}", serde_json::to_string_pretty(&result.decision)?);
    } else {
        crate::output::print_route_result(&result.profile, &result.decision);
    }

    Ok(ExitCode::SUCCESS)
}

async fn list_workflows(args: crate::cli::WorkflowListArgs) -> Result<ExitCode> {
    let paths = StoragePaths::resolve()?;
    let summaries = vyane_workflow::list_journals(&paths.workflows_dir)?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&summaries)?);
    } else {
        crate::output::print_workflow_list(&summaries);
    }
    Ok(ExitCode::SUCCESS)
}

fn task_from_broadcast(args: BroadcastArgs) -> Result<TaskSpec> {
    vyane_service::build_task_spec(
        args.task,
        args.workdir,
        args.sandbox.into(),
        args.system,
        args.timeout,
        args.label,
    )
}

fn parse_vars(raw: Vec<String>) -> Result<BTreeMap<String, String>> {
    let mut vars = BTreeMap::new();
    for var in raw {
        let (key, value) = var
            .split_once('=')
            .ok_or_else(|| anyhow!("workflow variable `{var}` must be in key=value form"))?;
        if key.is_empty() {
            bail!("workflow variable `{var}` has an empty key");
        }
        vars.insert(key.to_string(), value.to_string());
    }
    Ok(vars)
}

fn cancellation_token() -> CancellationToken {
    let token = CancellationToken::new();
    let child = token.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            child.cancel();
        }
    });
    token
}

fn print_run_json(
    record: vyane_core::RunRecord,
    output: Option<String>,
    persistence: vyane_kernel::DispatchPersistence,
    native_session_id: Option<String>,
) -> Result<()> {
    println!(
        "{}",
        serde_json::to_string_pretty(&RunJson {
            record,
            output,
            persistence,
            native_session_id,
        })?
    );
    Ok(())
}

/// Process status for a finished dispatch.
///
/// Exit 1 is a failed model call. Exit 3 is a finished call whose ledger or
/// session write failed. Those are different: retrying exit 3 would repeat a
/// side effect that already happened. The stderr warning says so as well.
fn exit_for_completed_dispatch(
    status: RunStatus,
    persistence: &vyane_kernel::DispatchPersistence,
) -> ExitCode {
    if !persistence.is_complete() {
        eprintln!(
            "{}",
            crate::output::format_dispatch_persistence_warning_line(persistence)
        );
    }
    ExitCode::from(completed_dispatch_status_code(status, persistence))
}

/// Exit status for a durable task a caller is observing.
///
/// A succeeded task with incomplete persistence exits 3, matching a foreground
/// dispatch. A missing persistence record is unknown, so it does not exit 3 and
/// does not claim the writes landed. Any other unhappy terminal state exits 1,
/// including when persistence is also incomplete.
fn exit_for_observed_task(record: &TaskRecord) -> ExitCode {
    let persistence = record
        .persistence
        .as_ref()
        .map(crate::output::dispatch_persistence_from_task);
    if let Some(persistence) = persistence.as_ref().filter(|value| !value.is_complete()) {
        eprintln!(
            "{}",
            crate::output::format_dispatch_persistence_warning_line(persistence)
        );
    }
    let running_or_succeeded = matches!(
        record.state,
        DurableTaskState::Queued
            | DurableTaskState::Running
            | DurableTaskState::Cancelling
            | DurableTaskState::Succeeded
    );
    if !running_or_succeeded {
        return ExitCode::from(1);
    }
    if record.state == DurableTaskState::Succeeded
        && persistence
            .as_ref()
            .is_some_and(|value| !value.is_complete())
    {
        return ExitCode::from(3);
    }
    ExitCode::SUCCESS
}

fn completed_dispatch_status_code(
    status: RunStatus,
    persistence: &vyane_kernel::DispatchPersistence,
) -> u8 {
    if status != RunStatus::Success {
        1
    } else if !persistence.is_complete() {
        3
    } else {
        0
    }
}

fn print_workflow_error(error: &WorkflowError) {
    eprintln!(
        "{}",
        crate::output::format_workflow_error_line(
            error.is_validation_or_config(),
            &error.to_string()
        )
    );
}

/// Reason shown when a resident-daemon surface receives an isolation request.
pub(crate) const ISOLATION_UNSUPPORTED_BY_DAEMON: &str =
    "worktree isolation is not supported by the resident daemon; use `vyane workflow run`";

/// Worktree provisioner for foreground `workflow run/resume/replay`. Worktrees
/// live below the current owner's data directory, next to the journals.
fn foreground_worktree_provisioner(
    paths: &StoragePaths,
) -> Arc<dyn vyane_workflow::WorktreeProvisioner> {
    Arc::new(vyane_workflow::GitWorktreeProvisioner::new(
        paths.worktrees_dir.clone(),
    ))
}

fn workflow_error_exit(error: &WorkflowError) -> ExitCode {
    if error.is_validation_or_config() {
        ExitCode::from(2)
    } else {
        ExitCode::from(1)
    }
}

pub(crate) struct CliWorkflowResolver {
    loaded: LoadedConfig,
    dispatcher: vyane_kernel::Dispatcher,
}

impl CliWorkflowResolver {
    pub(crate) fn new(loaded: LoadedConfig, dispatcher: vyane_kernel::Dispatcher) -> Self {
        Self { loaded, dispatcher }
    }
}

impl TargetResolver for CliWorkflowResolver {
    fn resolve(&self, target: &str) -> vyane_core::Result<Vec<BoundTarget>> {
        resolve_target_chain(&self.loaded, target).map_err(|error| {
            vyane_core::VyaneError::new(vyane_core::ErrorKind::Config, error.to_string())
        })
    }

    fn resolve_for_validation(&self, target: &str) -> vyane_core::Result<Option<Vec<BoundTarget>>> {
        if target.eq_ignore_ascii_case("auto") {
            Ok(None)
        } else {
            self.resolve(target).map(Some)
        }
    }

    fn resolve_for_task(
        &self,
        target: &str,
        task: &mut TaskSpec,
    ) -> vyane_core::Result<Vec<BoundTarget>> {
        if !target.eq_ignore_ascii_case("auto") {
            return self.resolve(target);
        }
        vyane_service::plan_dispatch(&self.loaded, target, task)
            .map(|plan| plan.chain)
            .map_err(|error| {
                vyane_core::VyaneError::new(vyane_core::ErrorKind::Config, error.to_string())
            })
    }

    fn validate_deferred(
        &self,
        target: &str,
        route: &vyane_workflow::WorkflowRouteHints,
    ) -> vyane_core::Result<()> {
        if !target.eq_ignore_ascii_case("auto") {
            return Ok(());
        }
        let mut task = TaskSpec::new("workflow route validation");
        route.apply_to_labels(&mut task.labels);
        vyane_service::validate_auto_route_candidates(&self.loaded, &task.labels).map_err(|error| {
            vyane_core::VyaneError::new(vyane_core::ErrorKind::Config, error.to_string())
        })
    }

    fn validate_deferred_admission(
        &self,
        target: &str,
        route: &vyane_workflow::WorkflowRouteHints,
        sandbox: Sandbox,
    ) -> vyane_core::Result<()> {
        if !target.eq_ignore_ascii_case("auto") {
            return Ok(());
        }
        let mut task = TaskSpec::new("workflow permission validation").with_sandbox(sandbox);
        route.apply_to_labels(&mut task.labels);
        let chains = vyane_service::resolve_auto_route_candidate_chains(&self.loaded, &task.labels)
            .map_err(|error| {
                vyane_core::VyaneError::new(vyane_core::ErrorKind::Config, error.to_string())
            })?;
        for chain in chains {
            self.dispatcher.validate_harness_sandbox(&task, &chain)?;
        }
        Ok(())
    }
}

struct CliWorkflowObserver;

impl vyane_workflow::WorkflowObserver for CliWorkflowObserver {
    fn on_event(&self, event: StepEvent) {
        match event {
            StepEvent::Started { step_id } => {
                eprintln!(
                    "{}",
                    crate::output::format_workflow_step_started_line(&step_id)
                );
            }
            StepEvent::Succeeded { step_id, duration } => {
                eprintln!(
                    "{}",
                    crate::output::format_workflow_step_succeeded_line(
                        &step_id,
                        duration.as_millis()
                    )
                );
            }
            StepEvent::Failed {
                step_id,
                duration,
                error,
            } => {
                eprintln!(
                    "{}",
                    crate::output::format_workflow_step_failed_line(
                        &step_id,
                        duration.as_millis(),
                        &error.to_string()
                    )
                );
            }
            StepEvent::Skipped { step_id, reason } => {
                eprintln!(
                    "{}",
                    crate::output::format_workflow_step_skipped_line(&step_id, &reason)
                );
            }
            StepEvent::Cancelled { step_id, duration } => {
                eprintln!(
                    "{}",
                    crate::output::format_workflow_step_cancelled_line(
                        &step_id,
                        duration.as_millis()
                    )
                );
            }
        }
    }
}

fn env_vars_for_profile(config: &ResolvedConfig, profile_name: &str) -> Vec<String> {
    let mut out = BTreeSet::new();
    add_profile_env_vars(config, profile_name, &mut out, &mut BTreeSet::new());
    out.into_iter().collect()
}

fn add_profile_env_vars(
    config: &ResolvedConfig,
    profile_name: &str,
    out: &mut BTreeSet<String>,
    seen: &mut BTreeSet<String>,
) {
    if !seen.insert(profile_name.to_string()) {
        return;
    }
    let Some(profile) = config.profiles.get(profile_name) else {
        return;
    };
    if let Some(provider_id) = profile.provider.as_deref()
        && let Ok(provider) = config.providers.get(provider_id)
        && let Some(env) = &provider.api_key_env
    {
        out.insert(env.clone());
    }
    if let Some(failover) = &profile.failover {
        for element in failover {
            match element {
                vyane_config::RawFailoverElement::ProfileName(name) => {
                    add_profile_env_vars(config, name, out, seen);
                }
                vyane_config::RawFailoverElement::ProviderModel { provider, .. } => {
                    if let Ok(provider_config) = config.providers.get(provider)
                        && let Some(env) = &provider_config.api_key_env
                    {
                        out.insert(env.clone());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    #[cfg(target_os = "linux")]
    use crate::task::spawn::SpawnedWorker;

    fn session_test_service(directory: &TempDir) -> VyaneService {
        VyaneService::from_loaded_with_paths(
            vyane_service::LoadedConfig {
                config: ResolvedConfig::default(),
                files: Vec::new(),
                secrets: BTreeMap::new(),
            },
            StoragePaths::from_data_dir(directory.path()),
        )
        .unwrap()
    }

    #[test]
    fn completed_dispatch_exit_distinguishes_persistence_from_run_failure() {
        use vyane_core::ErrorKind;
        use vyane_kernel::{DispatchPersistence, PersistenceStep};

        let failed_ledger = DispatchPersistence {
            ledger: PersistenceStep::Failed {
                kind: ErrorKind::Io,
            },
            session: PersistenceStep::NotRequested,
        };
        assert_eq!(
            completed_dispatch_status_code(RunStatus::Success, &failed_ledger),
            3
        );
        assert_eq!(
            completed_dispatch_status_code(RunStatus::Error, &failed_ledger),
            1
        );
        let saved = DispatchPersistence {
            ledger: PersistenceStep::Saved,
            session: PersistenceStep::Saved,
        };
        assert_eq!(
            completed_dispatch_status_code(RunStatus::Success, &saved),
            0
        );
        let warning = crate::output::format_dispatch_persistence_warning_line(&failed_ledger);
        assert!(warning.contains("ledger (io)"), "{warning}");
        assert!(warning.contains("must not be repeated"), "{warning}");
    }

    #[tokio::test]
    async fn session_reset_cli_is_exact_revision_only_and_never_retries_conflict() {
        let directory = crate::test_support::private_tempdir();
        let service = session_test_service(&directory);
        let now = chrono::Utc::now();
        service
            .runtime()
            .sessions
            .save(
                "local",
                &vyane_core::SessionRecord {
                    session_id: "control".into(),
                    owner: "local".into(),
                    target: vyane_core::Target {
                        provider: ProviderId::new("provider"),
                        protocol: vyane_core::Protocol::OpenaiChat,
                        harness: None,
                        model: vyane_core::ModelId::new("model"),
                    },
                    native_session_id: Some("native".into()),
                    transcript: vec![vyane_core::ChatMessage::user("preserve")],
                    created_at: now,
                    updated_at: now,
                    run_count: 2,
                },
            )
            .await
            .unwrap();
        let revision = service
            .session("control")
            .await
            .unwrap()
            .unwrap()
            .session_revision;

        let success = run_session_reset_native(
            &service,
            SessionResetNativeArgs {
                id: "control".into(),
                expected_revision: revision,
                json: true,
            },
        )
        .await
        .unwrap();
        assert_eq!(success, ExitCode::SUCCESS);
        let after = service.session("control").await.unwrap().unwrap();
        assert_eq!(
            after.native_state,
            vyane_service::SessionNativeState::Absent
        );
        assert_eq!(after.run_count, 2);
        assert_eq!(after.transcript_messages, 1);

        let stale = run_session_reset_native(
            &service,
            SessionResetNativeArgs {
                id: "control".into(),
                expected_revision: revision,
                json: true,
            },
        )
        .await
        .unwrap();
        assert_eq!(stale, ExitCode::from(3));
        assert_eq!(
            service
                .session("control")
                .await
                .unwrap()
                .unwrap()
                .session_revision,
            after.session_revision,
            "a conflict must not auto-reload and retry"
        );
    }

    #[tokio::test]
    async fn session_control_initialization_failure_uses_bounded_exit_contract() {
        let directory = crate::test_support::private_tempdir();
        let blocked_root = directory.path().join("not-a-directory");
        std::fs::write(&blocked_root, "block directory creation").unwrap();
        let code = run_session_with_paths(
            SessionCommand::Inspect(SessionInspectArgs {
                id: "session".into(),
                json: true,
            }),
            Ok(StoragePaths::from_data_dir(blocked_root)),
        )
        .await
        .unwrap();
        assert_eq!(code, ExitCode::from(1));
    }

    #[test]
    fn session_control_error_exit_codes_distinguish_uncertain_outcomes() {
        assert_eq!(
            print_session_control_error(ErrorKind::NotFound, true).unwrap(),
            ExitCode::from(2)
        );
        assert_eq!(
            print_session_control_error(ErrorKind::Conflict, true).unwrap(),
            ExitCode::from(3)
        );
        assert_eq!(
            print_session_control_error(ErrorKind::Indeterminate, true).unwrap(),
            ExitCode::from(4)
        );
    }

    #[tokio::test]
    async fn serve_rejects_non_loopback_before_loading_config() {
        let directory = crate::test_support::private_tempdir();
        let missing_config = directory.path().join("missing-config.toml");
        let code = run_serve(
            Some(missing_config),
            ServeArgs {
                addr: "0.0.0.0:0".into(),
                rules_manifest: None,
                rules_target: None,
                webhook_secret_env: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(code, ExitCode::from(2));
    }

    #[test]
    fn mcp_http_config_enforces_loopback_and_safe_bearer_env() {
        let ok = build_mcp_http_config_with("127.0.0.1:0", None, None, |_| {
            Err(std::env::VarError::NotPresent)
        })
        .unwrap();
        assert_eq!(ok.path(), "/mcp");
        assert!(!ok.has_bearer_token());

        let with_bearer = build_mcp_http_config_with(
            "[::1]:8765",
            Some("VYANE_TEST_TOKEN"),
            Some("/custom-mcp"),
            |name| {
                assert_eq!(name, "VYANE_TEST_TOKEN");
                Ok("secret-token-value-123".to_owned())
            },
        )
        .unwrap();
        assert_eq!(with_bearer.path(), "/custom-mcp");
        assert!(with_bearer.has_bearer_token());
        assert!(!format!("{with_bearer:?}").contains("secret-token-value-123"));

        for bad_addr in [
            "0.0.0.0:8765",
            "192.0.2.1:8765",
            "127.0.0.2:8765",
            "not-an-addr",
        ] {
            assert!(
                build_mcp_http_config_with(bad_addr, None, None, |_| {
                    Err(std::env::VarError::NotPresent)
                })
                .is_err(),
                "{bad_addr} must fail closed"
            );
        }

        let missing = build_mcp_http_config_with("127.0.0.1:0", Some("MISSING_ENV"), None, |_| {
            Err(std::env::VarError::NotPresent)
        })
        .unwrap_err();
        assert!(format!("{missing:#}").contains("MISSING_ENV"));

        let bad_name =
            build_mcp_http_config_with("127.0.0.1:0", Some("RAW=secret-value"), None, |_| {
                Ok("unused".to_owned())
            })
            .unwrap_err();
        assert!(!format!("{bad_name:#}").contains("secret-value"));

        let bad_token =
            build_mcp_http_config_with("127.0.0.1:0", Some("BAD_TOKEN_ENV"), None, |_| {
                Ok("token with space".to_owned())
            })
            .unwrap_err();
        assert!(!format!("{bad_token:#}").contains("token with space"));
    }

    #[test]
    fn rules_manifest_request_prefers_cli_and_ignores_empty_env() {
        assert_eq!(
            resolve_rules_manifest_request(None, None, None).unwrap(),
            None
        );
        assert_eq!(
            resolve_rules_manifest_request(None, Some(OsString::from("")), None).unwrap(),
            None
        );
        assert_eq!(
            resolve_rules_manifest_request(
                None,
                Some(OsString::from("env-rules.yaml")),
                Some(" worker "),
            )
            .unwrap(),
            Some((PathBuf::from("env-rules.yaml"), Some("worker".to_owned())))
        );
        assert_eq!(
            resolve_rules_manifest_request(
                Some(Path::new("cli-rules.yaml")),
                Some(OsString::from("env-rules.yaml")),
                None,
            )
            .unwrap(),
            Some((PathBuf::from("cli-rules.yaml"), None))
        );
        assert!(resolve_rules_manifest_request(Some(Path::new("")), None, None).is_err());
        assert!(resolve_rules_manifest_request(None, None, Some("worker")).is_err());
        assert!(
            resolve_rules_manifest_request(Some(Path::new("rules.yaml")), None, Some("   "))
                .is_err()
        );
    }

    #[test]
    fn workflow_submission_id_json_event_is_one_bounded_line() {
        let run_id: WorkflowRunId = "01890f3e-7b7c-7cc2-98d2-3f9a2b6c7d8e".parse().unwrap();
        let rendered = serde_json::to_string(&workflow_submission_id_event(&run_id)).unwrap();

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&rendered).unwrap(),
            serde_json::json!({
                "event": "workflow_submission_id",
                "workflow_run_id": run_id,
            })
        );
        assert!(!rendered.contains('\n'));
        assert!(rendered.len() < 256);
    }

    #[test]
    fn workflow_replay_id_json_event_is_one_bounded_line() {
        let source: WorkflowRunId = "01890f3e-7b7c-7cc2-98d2-3f9a2b6c7d8e".parse().unwrap();
        let new: WorkflowRunId = "01890f3e-7b7d-7cc2-98d2-3f9a2b6c7d8e".parse().unwrap();
        let rendered = serde_json::to_string(&workflow_replay_id_event(&source, &new)).unwrap();

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&rendered).unwrap(),
            serde_json::json!({
                "event": "workflow_replay_id",
                "source_workflow_run_id": source,
                "workflow_run_id": new,
            })
        );
        assert!(!rendered.contains('\n'));
        assert!(rendered.len() < 256);
    }

    fn create_detached(
        store: &SqliteTaskStore,
        id: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> TaskRecord {
        create_detached_for_owner(store, LOCAL_TASK_OWNER, id, created_at)
    }

    fn create_detached_for_owner(
        store: &SqliteTaskStore,
        owner: &str,
        id: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> TaskRecord {
        store
            .create(
                owner,
                NewTask {
                    id: id.into(),
                    kind: TaskKind::Dispatch,
                    origin: TaskOrigin::CliDetached,
                    task_digest: "a".repeat(64),
                    target_key: "review".into(),
                    created_at,
                },
            )
            .unwrap()
    }

    #[tokio::test]
    async fn detached_scope_rejects_same_origin_workflows_and_foreign_owners() {
        let directory = crate::test_support::private_tempdir();
        let store = SqliteTaskStore::open(directory.path().join("tasks.sqlite3")).unwrap();
        let created_at = chrono::Utc::now();

        let workflow = NewTask {
            id: "detached-scope-workflow".into(),
            kind: TaskKind::Workflow,
            origin: TaskOrigin::CliDetached,
            task_digest: "a".repeat(64),
            target_key: "workflow".into(),
            created_at,
        };
        let foreign = NewTask {
            id: "detached-scope-foreign".into(),
            kind: TaskKind::Dispatch,
            origin: TaskOrigin::CliDetached,
            task_digest: "b".repeat(64),
            target_key: "review".into(),
            created_at,
        };

        let workflow = store.create(LOCAL_TASK_OWNER, workflow).unwrap();
        let foreign = store.create("other-owner", foreign).unwrap();

        let visible = list_all_local_tasks(&store)
            .unwrap()
            .into_iter()
            .filter(is_local_detached_dispatch)
            .collect::<Vec<_>>();
        assert!(visible.is_empty());

        for record in [workflow, foreign] {
            assert!(!is_local_detached_dispatch(&record));
            let paths = TaskPaths::new(&directory.path().join("tasks"), &record.id);
            assert_eq!(
                reconcile_detached_process(&store, &paths, record.clone()).unwrap(),
                record
            );
            let error = attach_detached_controller(
                &store,
                &record.id,
                std::process::id() as i32,
                std::process::id() as i32,
            )
            .unwrap_err();
            if record.owner == LOCAL_TASK_OWNER {
                assert!(error.to_string().contains("not a local detached dispatch"));
            } else {
                let missing = attach_detached_controller(
                    &store,
                    "actually-missing",
                    std::process::id() as i32,
                    std::process::id() as i32,
                )
                .unwrap_err();
                assert_eq!(
                    error.to_string().replace(&record.id, "<id>"),
                    missing.to_string().replace("actually-missing", "<id>")
                );
            }

            let cancel = run_durable_task_cancel(&record.id, &paths, &store, record.clone()).await;
            assert_eq!(cancel.unwrap(), ExitCode::from(1));
            let stored = store.get(&record.owner, &record.id).unwrap().unwrap();
            assert_eq!(stored.state, DurableTaskState::Queued);
        }
    }

    #[test]
    fn old_queued_task_is_not_interrupted_by_a_read() {
        let directory = crate::test_support::private_tempdir();
        let store = SqliteTaskStore::open(directory.path().join("tasks.sqlite3")).unwrap();
        let created = create_detached(
            &store,
            "queued-slow-start",
            chrono::Utc::now() - chrono::Duration::hours(24),
        );
        let paths = TaskPaths::new(&directory.path().join("tasks"), &created.id);

        let observed = reconcile_detached_process(&store, &paths, created.clone()).unwrap();
        assert_eq!(observed, created);
        assert_eq!(
            store
                .get(LOCAL_TASK_OWNER, &created.id)
                .unwrap()
                .unwrap()
                .state,
            DurableTaskState::Queued
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn temporarily_unverifiable_controller_is_not_interrupted_by_a_read() {
        let directory = crate::test_support::private_tempdir();
        let store = SqliteTaskStore::open(directory.path().join("tasks.sqlite3")).unwrap();
        let created = create_detached(&store, "unverifiable-worker", chrono::Utc::now());
        let pid = std::process::id() as i32;
        let pgid = pgid_of(pid).unwrap();
        let started_at = crate::task::proc::process_start_time(pid).unwrap();
        let running = store
            .attach_controller(
                LOCAL_TASK_OWNER,
                &created.id,
                created.revision,
                created.executor_epoch,
                ControllerRef::ProcessGroup {
                    pid,
                    pgid,
                    started_at,
                    // Models an old row or a transiently unavailable procfs
                    // fingerprint: signalling fails closed, reading must not.
                    birth_fingerprint: None,
                },
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        let paths = TaskPaths::new(&directory.path().join("tasks"), &created.id);

        let observed = reconcile_detached_process(&store, &paths, running.clone()).unwrap();
        assert_eq!(observed, running);
        assert_eq!(
            store.get(LOCAL_TASK_OWNER, &created.id).unwrap().unwrap(),
            running
        );

        let _ = refuse_unverifiable_cancel(
            &store,
            &created.id,
            &paths,
            "could not read process birth fingerprint",
            "during test",
        )
        .await
        .unwrap();
        assert_eq!(
            store.get(LOCAL_TASK_OWNER, &created.id).unwrap().unwrap(),
            running,
            "a failed identity probe must not terminalize a live worker"
        );
    }

    #[test]
    fn stopped_matching_harness_is_unlinked_but_a_replacement_stays_pending() {
        let directory = crate::test_support::private_tempdir();
        let paths = TaskPaths::new(&directory.path().join("tasks"), "nested-observation");
        paths.ensure_dir().unwrap();
        let old = HarnessControllerFile {
            schema: HARNESS_CONTROLLER_SCHEMA,
            pid: 101,
            pgid: 101,
            started_at: chrono::Utc::now(),
            birth_fingerprint: Some("old-birth".into()),
        };
        paths.write_harness_controller(&old).unwrap();

        assert!(!observed_nested_harness_group_pending(
            &paths,
            &old,
            IdentityCheck::Match,
            false,
        ));
        assert!(
            !paths.harness_controller().exists(),
            "a sentinel that dies between identity and group probes must be unlinked"
        );

        let new = HarnessControllerFile {
            pid: 202,
            pgid: 202,
            birth_fingerprint: Some("new-birth".into()),
            ..old.clone()
        };
        paths.write_harness_controller(&new).unwrap();
        assert!(observed_nested_harness_group_pending(
            &paths,
            &old,
            IdentityCheck::Match,
            false,
        ));
        assert_eq!(paths.read_harness_controller().unwrap(), new);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn dead_sentinel_never_authorizes_a_live_numeric_pgid() {
        let directory = crate::test_support::private_tempdir();
        let paths = TaskPaths::new(&directory.path().join("tasks"), "reused-group");
        paths.ensure_dir().unwrap();
        let grandchild_pid = directory.path().join("released-grandchild.pid");
        let script = format!(
            "( exec >/dev/null 2>&1; trap '' TERM; while :; do /bin/sleep 1; done ) & echo $! > '{}'; /bin/sleep 0.2; exit 0",
            grandchild_pid.display()
        );
        let mut command = std::process::Command::new("/bin/sh");
        command
            .args(["-c", &script])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        crate::task::proc::install_process_group(&mut command);
        let mut leader = command.spawn().unwrap();
        let pid = leader.id() as i32;
        let controller = HarnessControllerFile {
            schema: HARNESS_CONTROLLER_SCHEMA,
            pid,
            pgid: pid,
            started_at: crate::task::proc::process_start_time(pid).unwrap(),
            birth_fingerprint: Some(process_birth_fingerprint(pid).unwrap()),
        };
        paths.write_harness_controller(&controller).unwrap();
        assert!(
            wait_until(Duration::from_secs(2), Duration::from_millis(20), || {
                grandchild_pid.exists()
            })
            .await
            .is_some()
        );
        assert!(leader.wait().unwrap().success());
        assert!(process_group_alive(pid));
        assert!(
            signal_nested_harness(&paths, SIGKILL).is_err(),
            "a dead sentinel must fail closed while the numeric PGID is live"
        );
        assert!(process_group_alive(pid), "unproven group was signalled");
        assert!(paths.harness_controller().exists());

        signal_group(pid, SIGKILL);
        assert!(
            wait_until(Duration::from_secs(5), Duration::from_millis(20), || {
                !nested_harness_group_pending(&paths)
            })
            .await
            .is_some()
        );
        assert!(!paths.harness_controller().exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn terminal_race_after_running_snapshot_cleans_stopped_outer_and_nested() {
        let directory = crate::test_support::private_tempdir();
        let tasks_root = directory.path().join("tasks");
        let paths = TaskPaths::new(&tasks_root, "terminal-request-race");
        paths.ensure_dir().unwrap();
        let store = SqliteTaskStore::open(directory.path().join("tasks.sqlite3")).unwrap();

        let mut outer_command = std::process::Command::new("/bin/sleep");
        outer_command
            .arg("30")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        crate::task::proc::install_process_group(&mut outer_command);
        let mut outer = outer_command.spawn().unwrap();
        let outer_pid = outer.id() as i32;

        let mut nested_command = std::process::Command::new("/bin/sleep");
        nested_command
            .arg("30")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        crate::task::proc::install_process_group(&mut nested_command);
        let mut nested = nested_command.spawn().unwrap();
        let nested_pid = nested.id() as i32;

        let created = create_detached(&store, "terminal-request-race", chrono::Utc::now());
        let running = store
            .attach_controller(
                LOCAL_TASK_OWNER,
                &created.id,
                created.revision,
                created.executor_epoch,
                ControllerRef::ProcessGroup {
                    pid: outer_pid,
                    pgid: outer_pid,
                    started_at: chrono::Utc::now(),
                    birth_fingerprint: Some(process_birth_fingerprint(outer_pid).unwrap()),
                },
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        paths
            .write_harness_controller(&HarnessControllerFile {
                schema: HARNESS_CONTROLLER_SCHEMA,
                pid: nested_pid,
                pgid: nested_pid,
                started_at: chrono::Utc::now(),
                birth_fingerprint: Some(process_birth_fingerprint(nested_pid).unwrap()),
            })
            .unwrap();

        signal_group(outer_pid, 19); // SIGSTOP: the exact outer cannot settle itself.
        assert_eq!(
            verify_controller_identity(
                outer_pid,
                outer_pid,
                chrono::Utc::now(),
                match running.controller.as_ref().unwrap() {
                    ControllerRef::ProcessGroup {
                        birth_fingerprint, ..
                    } => birth_fingerprint.as_deref(),
                    ControllerRef::InProcess { .. } => None,
                },
            ),
            IdentityCheck::Match
        );

        // `running` is the stale snapshot already read by task cancel. The
        // terminal write wins immediately before request_cancel_current, which
        // must treat its returned terminal record as a cleanup obligation.
        store
            .interrupt(
                LOCAL_TASK_OWNER,
                &running.id,
                running.revision,
                running.executor_epoch,
                FailureCode::ControlUnavailable,
                chrono::Utc::now(),
            )
            .unwrap();
        let outer_wait = std::thread::spawn(move || outer.wait());
        let nested_wait = std::thread::spawn(move || nested.wait());

        let id = running.id.clone();
        let exit = run_durable_task_cancel(&id, &paths, &store, running)
            .await
            .unwrap();
        assert_eq!(exit, ExitCode::SUCCESS);
        assert!(outer_wait.join().unwrap().is_ok());
        assert!(nested_wait.join().unwrap().is_ok());
        assert!(!process_group_alive(outer_pid));
        assert!(!process_group_alive(nested_pid));
        assert!(!paths.harness_controller().exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn unverifiable_reread_of_terminal_still_cleans_exact_outer() {
        let directory = crate::test_support::private_tempdir();
        let paths = TaskPaths::new(&directory.path().join("tasks"), "terminal-refusal-race");
        paths.ensure_dir().unwrap();
        let store = SqliteTaskStore::open(directory.path().join("tasks.sqlite3")).unwrap();
        let created = create_detached(&store, "terminal-refusal-race", chrono::Utc::now());

        let mut command = std::process::Command::new("/bin/sleep");
        command
            .arg("30")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        crate::task::proc::install_process_group(&mut command);
        let mut outer = command.spawn().unwrap();
        let pid = outer.id() as i32;
        let running = store
            .attach_controller(
                LOCAL_TASK_OWNER,
                &created.id,
                created.revision,
                created.executor_epoch,
                ControllerRef::ProcessGroup {
                    pid,
                    pgid: pid,
                    started_at: chrono::Utc::now(),
                    birth_fingerprint: Some(process_birth_fingerprint(pid).unwrap()),
                },
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        signal_group(pid, 19);
        store
            .interrupt(
                LOCAL_TASK_OWNER,
                &running.id,
                running.revision,
                running.executor_epoch,
                FailureCode::ControlUnavailable,
                chrono::Utc::now(),
            )
            .unwrap();
        let wait = std::thread::spawn(move || outer.wait());

        let exit = refuse_unverifiable_cancel(
            &store,
            &running.id,
            &paths,
            "simulated transient identity failure",
            "during terminal race",
        )
        .await
        .unwrap();
        assert_eq!(exit, ExitCode::SUCCESS);
        assert!(wait.join().unwrap().is_ok());
        assert!(!process_group_alive(pid));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn spawn_failure_settles_only_the_exact_attached_controller() {
        let directory = crate::test_support::private_tempdir();
        let store = SqliteTaskStore::open(directory.path().join("tasks.sqlite3")).unwrap();
        let pid = std::process::id() as i32;
        let pgid = pgid_of(pid).unwrap();
        let fingerprint = process_birth_fingerprint(pid).unwrap();

        let created = create_detached(&store, "attached-epipe", chrono::Utc::now());
        store
            .attach_controller(
                LOCAL_TASK_OWNER,
                &created.id,
                created.revision,
                created.executor_epoch,
                ControllerRef::ProcessGroup {
                    pid,
                    pgid,
                    started_at: chrono::Utc::now(),
                    birth_fingerprint: Some(fingerprint.clone()),
                },
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        let exact = SpawnedWorker {
            pid,
            pgid,
            birth_fingerprint: Some(fingerprint),
        };
        let settled = settle_spawn_failure(&store, &created, Some(&exact)).unwrap();
        assert_eq!(settled.state, DurableTaskState::Failed);
        assert_eq!(settled.failure_code, Some(FailureCode::SpawnFailed));

        let foreign = create_detached_for_owner(
            &store,
            "other-owner",
            "foreign-controller",
            chrono::Utc::now(),
        );
        store
            .attach_controller(
                "other-owner",
                &foreign.id,
                foreign.revision,
                foreign.executor_epoch,
                ControllerRef::ProcessGroup {
                    pid,
                    pgid,
                    started_at: chrono::Utc::now(),
                    birth_fingerprint: Some("foreign-birth".into()),
                },
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        assert!(settle_spawn_failure(&store, &foreign, Some(&exact)).is_err());
        assert_eq!(
            store
                .get("other-owner", &foreign.id)
                .unwrap()
                .unwrap()
                .state,
            DurableTaskState::Running
        );
    }

    #[cfg(unix)]
    #[test]
    fn fixture_parent_is_private_and_group_writable_parent_is_still_rejected() {
        use std::os::unix::fs::PermissionsExt as _;

        let directory = crate::test_support::private_tempdir();
        let group_writable = directory.path().join("group-writable");
        std::fs::create_dir(&group_writable).unwrap();
        // 0775 is the mode a 0777 directory creation receives under umask 002.
        std::fs::set_permissions(&group_writable, std::fs::Permissions::from_mode(0o775)).unwrap();
        match SqliteTaskStore::open(group_writable.join("tasks.sqlite3")) {
            Err(TaskStoreError::InvalidInput(message)) => {
                assert!(message.contains("group- or world-writable"), "{message}");
            }
            other => panic!("group-writable parent must still be rejected, got {other:?}"),
        }

        let fixture = crate::test_support::private_tempdir();
        assert_eq!(
            std::fs::metadata(fixture.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o022,
            0,
            "fixture parent must not be group- or world-writable"
        );
        SqliteTaskStore::open(fixture.path().join("tasks.sqlite3")).unwrap();
    }
}
