//! Authenticated loopback lifecycle for the resident workflow supervisor.

use std::future::IntoFuture as _;
use std::io::{Read as _, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use futures::StreamExt as _;
use serde::{Deserialize, Serialize};
use tokio::process::Command;
#[cfg(windows)]
use vyane_core::localipc::{LoopbackDatagramListener, send_loopback_datagram};
#[cfg(windows)]
use vyane_core::securefile::{
    PRIVATE_DIR_MODE, PRIVATE_FILE_MODE, SecureTarget, fsync_directory, make_private,
    private_problem, replace as secure_replace,
};
use vyane_service::{StoragePaths, VyaneService};
use vyane_workflow::WORKFLOW_SOURCE_MAX_TOTAL_BYTES;

use crate::cli::{DaemonGoalArgs, DaemonRunArgs, DaemonStartArgs, DaemonStatusArgs};
use crate::daemon_workflow::{DaemonWorkflowSupervisor, WORKFLOW_VARS_MAX_TOTAL_BYTES};
use crate::supervisor::{PreparedShutdownSignal, acquire_task_supervisor_lock};
use crate::task::LOCAL_TASK_OWNER;
#[cfg(windows)]
use crate::task::proc::kill_exact_process_by_fingerprint;
use crate::task::proc::{
    IdentityCheck, process_birth_fingerprint, process_start_time, spawn_tokio_in_session,
    verify_controller_identity,
};
#[cfg(not(windows))]
use crate::task::proc::{SIGKILL, SIGTERM, pgid_of, signal_process};

const DAEMON_DESCRIPTOR_SCHEMA: u32 = 1;
const DAEMON_DESCRIPTOR_FILE: &str = "daemon.json";
const DAEMON_TOKEN_FILE: &str = "daemon.token";
const DAEMON_CONTROL_PORT_FILE: &str = "daemon.control.port";
const DAEMON_LOG_FILE: &str = "daemon.log";
const DAEMON_CONTROL_LOCK_FILE: &str = "daemon-control.lock";
const SUPERVISOR_LOCK_FILE: &str = "task-supervisor.lock";
#[cfg_attr(not(windows), allow(dead_code))]
const DAEMON_STOP_PREFIX: &[u8] = b"stop:";
const MAX_DESCRIPTOR_BYTES: usize = 16 * 1024;
const MAX_TOKEN_BYTES: usize = 128;
const HEALTH_BODY_LIMIT: usize = 16 * 1024;
const HEALTH_TIMEOUT: Duration = Duration::from_secs(2);
const START_TIMEOUT: Duration = Duration::from_secs(30);
const HTTP_DRAIN_BUDGET: Duration = Duration::from_secs(10);
// The HTTP and workflow supervisor cooperative phase budgets total 68 seconds:
// 10 seconds to close in-flight requests, then 58 seconds for initializer,
// execution, controller, watcher and SQLite quiescence. Leave scheduling
// margin before an external stop treats a safety fallback as wedged.
const TERM_GRACE: Duration = Duration::from_secs(75);
const KILL_GRACE: Duration = Duration::from_secs(2);
const CONTROL_POLL: Duration = Duration::from_millis(50);
const CONTROL_LOCK_BUDGET: Duration = Duration::from_millis(500);
const CONTROL_LOCK_POLL: Duration = Duration::from_millis(10);
// JSON may escape each source byte as `\u00xx`. Leave additional structural
// overhead so every semantically valid source bundle fits under one fixed
// transport limit.
const DAEMON_BODY_LIMIT: usize =
    (WORKFLOW_SOURCE_MAX_TOTAL_BYTES + WORKFLOW_VARS_MAX_TOTAL_BYTES) * 6 + 1024 * 1024;

#[derive(Debug, Clone)]
struct DaemonPaths {
    data_dir: PathBuf,
}

impl DaemonPaths {
    fn from_storage(storage: &StoragePaths) -> Self {
        Self {
            data_dir: storage.data_dir.clone(),
        }
    }

    fn descriptor(&self) -> PathBuf {
        self.data_dir.join(DAEMON_DESCRIPTOR_FILE)
    }

    fn token(&self) -> PathBuf {
        self.data_dir.join(DAEMON_TOKEN_FILE)
    }

    fn control_port(&self) -> PathBuf {
        self.data_dir.join(DAEMON_CONTROL_PORT_FILE)
    }

    fn log(&self) -> PathBuf {
        self.data_dir.join(DAEMON_LOG_FILE)
    }

    fn control_lock(&self) -> PathBuf {
        self.data_dir.join(DAEMON_CONTROL_LOCK_FILE)
    }

    fn supervisor_lock(&self) -> PathBuf {
        self.data_dir.join(SUPERVISOR_LOCK_FILE)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct DaemonDescriptor {
    schema: u32,
    instance_id: String,
    pid: i32,
    pgid: i32,
    started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    birth_fingerprint: Option<String>,
    addr: SocketAddr,
}

/// Minimal verified control material consumed by local daemon clients.
/// Process-birth fields stay private to this module so every client shares one
/// descriptor parser, permission check, lock, and identity decision.
pub(crate) struct DaemonClientControl {
    pub(crate) addr: SocketAddr,
    pub(crate) instance_id: String,
    pub(crate) token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HealthResponse {
    status: String,
    instance_id: String,
}

#[derive(Debug, Serialize)]
struct DaemonStatusView<'a> {
    status: &'static str,
    instance_id: &'a str,
    pid: i32,
    addr: SocketAddr,
}

#[derive(Clone)]
pub(crate) struct DaemonHttpState {
    pub(crate) instance_id: Arc<str>,
    pub(crate) workflows: DaemonWorkflowSupervisor,
    #[cfg(target_os = "linux")]
    pub(crate) agents: Option<crate::daemon_agent::DaemonAgentHost>,
}

#[derive(Clone)]
struct BearerToken(Arc<str>);

struct StartingDaemon {
    child: Option<tokio::process::Child>,
}

impl StartingDaemon {
    fn new(child: tokio::process::Child) -> Self {
        Self { child: Some(child) }
    }

    fn child_mut(&mut self) -> Result<&mut tokio::process::Child> {
        self.child
            .as_mut()
            .context("starting daemon child was already disarmed")
    }

    async fn kill_and_reap(&mut self) -> Result<()> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        let _ = child.start_kill();
        child
            .wait()
            .await
            .context("reap daemon after failed startup")?;
        Ok(())
    }

    fn disarm(mut self) {
        drop(self.child.take());
    }
}

impl Drop for StartingDaemon {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            // Cancellation cannot await a reap, but it must not leave the
            // not-yet-ready daemon running. Tokio queues the killed child for
            // best-effort orphan reaping when its handle is dropped.
            let _ = child.start_kill();
        }
    }
}

pub(crate) async fn run_daemon(
    config_path: Option<PathBuf>,
    args: DaemonRunArgs,
) -> Result<ExitCode> {
    let requested = parse_loopback_addr(&args.addr)?;
    let service = Arc::new(VyaneService::load(config_path.as_deref())?);
    let goal_config = crate::daemon_goal::DaemonGoalConfig::from_args(&service, &args.goals)?;
    let paths = DaemonPaths::from_storage(service.storage_paths());
    let listener = tokio::net::TcpListener::bind(requested)
        .await
        .with_context(|| format!("bind daemon listener {requested}"))?;
    let addr = listener
        .local_addr()
        .context("read daemon listen address")?;

    // Binding happens before ownership/recovery. A port conflict must never
    // mutate another supervisor's task state or control files.
    let _supervisor_lock = acquire_task_supervisor_lock(&paths.supervisor_lock())?;
    let token = generate_bearer_token()?;
    let descriptor = current_descriptor(addr)?;
    let workflows =
        DaemonWorkflowSupervisor::open(Arc::clone(&service), descriptor.instance_id.clone())
            .await
            .context("open daemon workflow supervisor")?;
    let recovered = workflows
        .recover_interrupted()
        .await
        .context("recover interrupted daemon workflows")?;
    if recovered > 0 {
        tracing::warn!(recovered, "marked abandoned daemon workflows interrupted");
    }
    #[cfg(target_os = "linux")]
    let (agents, agent_supervisor) =
        crate::daemon_agent::DaemonAgentHost::open(Arc::clone(&service), &descriptor.instance_id)
            .await
            .context("open daemon AgentRun host")?;
    #[cfg(target_os = "linux")]
    let agent_cancel = vyane_core::CancellationToken::new();
    #[cfg(target_os = "linux")]
    let agent_task = tokio::spawn(crate::daemon_agent::run_supervisor(
        agent_supervisor,
        agent_cancel.clone(),
    ));
    let broker_supervisor = service
        .resident_broker(LOCAL_TASK_OWNER)
        .context("construct daemon broker supervisor")?;
    let broker_cancel = vyane_core::CancellationToken::new();
    let broker_task_cancel = broker_cancel.clone();
    let broker_task = tokio::spawn(async move { broker_supervisor.run(broker_task_cancel).await });
    let goal_cancel = vyane_core::CancellationToken::new();
    let goal_supervisor = goal_config
        .map(|config| crate::daemon_goal::DaemonGoalSupervisor::open(Arc::clone(&service), config))
        .transpose()
        .context("open resident goal supervisor")?;
    let app = daemon_router(
        &descriptor.instance_id,
        &token,
        workflows.clone(),
        #[cfg(target_os = "linux")]
        Some(agents.clone()),
    );
    let shutdown = PreparedShutdownSignal::install()
        .context("install daemon shutdown handlers before control publication")?;

    #[cfg(windows)]
    let (mut control_listener, control_stop_cancel) =
        start_windows_control_listener(&paths.control_port(), descriptor.instance_id.clone())
            .context("start daemon Windows control listener before control publication")?;

    let publish_result = publish_control_then_start_goal(&paths, &token, &descriptor, || {
        goal_supervisor.map(|supervisor| {
            let cancel = goal_cancel.clone();
            tokio::spawn(async move {
                if let Err(error) = supervisor.run(cancel).await {
                    // Kind-only pure line when store-shaped; never log free-form (WP-380).
                    if let Some(store_error) = error.downcast_ref::<vyane_goal::GoalStoreError>() {
                        tracing::error!(
                            error = store_error.as_str(),
                            "{}",
                            crate::output::format_goal_store_error_kind_line(store_error)
                        );
                    } else {
                        tracing::error!(error = "internal", "resident goal supervisor failed");
                    }
                }
            })
        })
    });
    #[cfg(windows)]
    if publish_result.is_err() {
        control_listener.close();
        let _ = std::fs::remove_file(paths.control_port());
    }
    let goal_task = publish_result?;

    eprintln!("{}", crate::output::format_daemon_listening_line(addr));
    let (signal_seen_tx, signal_seen_rx) = tokio::sync::oneshot::channel();
    let shutdown_workflows = workflows.clone();
    #[cfg(target_os = "linux")]
    let shutdown_agents = agents.clone();
    let shutdown_broker_cancel = broker_cancel.clone();
    let shutdown_goal_cancel = goal_cancel.clone();
    #[cfg(windows)]
    let shutdown_control_stop = control_stop_cancel.clone();
    let graceful_shutdown = async move {
        #[cfg(windows)]
        {
            tokio::select! {
                _ = shutdown.wait() => {}
                _ = shutdown_control_stop.cancelled() => {}
            }
        }
        #[cfg(not(windows))]
        {
            shutdown.wait().await;
        }
        shutdown_workflows.begin_shutdown();
        #[cfg(target_os = "linux")]
        shutdown_agents.begin_shutdown();
        shutdown_broker_cancel.cancel();
        shutdown_goal_cancel.cancel();
        let _ = signal_seen_tx.send(());
    };
    let serve_result = {
        let serve = axum::serve(listener, app)
            .with_graceful_shutdown(graceful_shutdown)
            .into_future();
        tokio::pin!(serve);
        tokio::select! {
            result = &mut serve => result,
            signal_seen = signal_seen_rx => {
                match signal_seen {
                    Ok(()) => match tokio::time::timeout(HTTP_DRAIN_BUDGET, &mut serve).await {
                        Ok(result) => result,
                        Err(_) => {
                            tracing::warn!(
                                budget_seconds = HTTP_DRAIN_BUDGET.as_secs(),
                                "forcing close of in-flight daemon HTTP requests"
                            );
                            Ok(())
                        }
                    },
                    Err(_) => (&mut serve).await,
                }
            }
        }
    };
    // Stop advertising the endpoint as soon as its listener closes. The
    // supervisor lock remains held until all admitted work has drained.
    #[cfg(windows)]
    control_listener.close();
    remove_control_if_matches(&paths, &descriptor.instance_id);
    #[cfg(target_os = "linux")]
    let drain_result = {
        agents.begin_shutdown();
        agents.drain_submissions().await;
        agent_cancel.cancel();
        broker_cancel.cancel();
        goal_cancel.cancel();
        let (workflow_result, agent_result, broker_result, goal_result) = tokio::join!(
            workflows.shutdown_and_drain(),
            agent_task,
            broker_task,
            await_optional_task(goal_task),
        );
        if agent_result.is_err() {
            tracing::warn!("daemon AgentRun supervisor task failed during shutdown");
        }
        if broker_result.is_err() {
            tracing::warn!("daemon broker supervisor task failed during shutdown");
        }
        if goal_result.is_err() {
            tracing::warn!("daemon goal supervisor task failed during shutdown");
        }
        workflow_result
    };
    #[cfg(not(target_os = "linux"))]
    let drain_result = {
        broker_cancel.cancel();
        goal_cancel.cancel();
        let (workflow_result, broker_result, goal_result) = tokio::join!(
            workflows.shutdown_and_drain(),
            broker_task,
            await_optional_task(goal_task),
        );
        if broker_result.is_err() {
            tracing::warn!("daemon broker supervisor task failed during shutdown");
        }
        if goal_result.is_err() {
            tracing::warn!("daemon goal supervisor task failed during shutdown");
        }
        workflow_result
    };
    serve_result.with_context(|| format!("serve daemon on {addr}"))?;
    drain_result.context("drain daemon workflows during shutdown")?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn start_daemon(
    config_path: Option<PathBuf>,
    args: DaemonStartArgs,
) -> Result<ExitCode> {
    let requested = parse_loopback_addr(&args.addr)?;
    let storage = StoragePaths::resolve()?;
    let paths = DaemonPaths::from_storage(&storage);
    secure_directory(&paths.data_dir)?;

    if let Some((existing, token)) = read_live_control(&paths)? {
        authenticated_health(&existing, &token)
            .await
            .with_context(|| {
                format!(
                    "recorded daemon {} is alive but its authenticated health check failed",
                    existing.pid
                )
            })?;
        if args.goals.goal_auto_pursue {
            bail!(
                "a daemon is already running; stop it before changing or reasserting automatic goal pursuit"
            );
        }
        println!(
            "{}",
            crate::output::format_daemon_already_running_line(existing.addr)
        );
        return Ok(ExitCode::SUCCESS);
    }

    let executable = std::env::current_exe().context("resolve current vyane executable")?;
    let log = open_private_log(&paths.log())?;
    let stderr = log.try_clone().context("clone daemon log handle")?;
    let mut command = Command::new(executable);
    if let Some(config_path) = config_path {
        command.arg("--config").arg(config_path);
    }
    command
        .arg("daemon")
        .arg("run")
        .arg("--addr")
        .arg(requested.to_string());
    append_goal_args(&mut command, &args.goals);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(stderr));
    // The resident supervisor must outlive its launcher and own an isolated
    // process group. A new POSIX session preserves that daemon architecture;
    // a group-only spawn would remain attached to the launcher's session.
    let child = spawn_tokio_in_session(command).context("spawn resident vyane daemon")?;
    let mut starting = StartingDaemon::new(child);
    let readiness: Result<(SocketAddr, i32)> = async {
        let child_pid = starting
            .child_mut()?
            .id()
            .and_then(|pid| i32::try_from(pid).ok())
            .context("spawned daemon did not expose a valid pid")?;
        let deadline = tokio::time::Instant::now() + START_TIMEOUT;
        loop {
            if let Some(status) = starting
                .child_mut()?
                .try_wait()
                .context("poll starting daemon")?
            {
                bail!(
                    "vyane daemon exited during startup with {status}; see {}",
                    paths.log().display()
                );
            }
            if let Some((descriptor, Some(token))) = read_starting_control_optional(&paths)?
                && descriptor.pid == child_pid
                && matches!(
                    classify_descriptor_identity(&descriptor),
                    DescriptorIdentity::Exact
                )
                && authenticated_health(&descriptor, &token).await.is_ok()
            {
                break Ok((descriptor.addr, child_pid));
            }
            if tokio::time::Instant::now() >= deadline {
                bail!(
                    "timed out waiting for daemon readiness; see {}",
                    paths.log().display()
                );
            }
            tokio::time::sleep(CONTROL_POLL).await;
        }
    }
    .await;

    match readiness {
        Ok((addr, child_pid)) => {
            starting.disarm();
            println!(
                "{}",
                crate::output::format_daemon_started_line(addr, child_pid)
            );
            Ok(ExitCode::SUCCESS)
        }
        Err(error) => {
            if let Err(cleanup_error) = starting.kill_and_reap().await {
                return Err(error.context(format!(
                    "failed to stop daemon after readiness error: {cleanup_error:#}"
                )));
            }
            Err(error)
        }
    }
}

async fn await_optional_task(
    task: Option<tokio::task::JoinHandle<()>>,
) -> std::result::Result<(), tokio::task::JoinError> {
    match task {
        Some(task) => task.await,
        None => Ok(()),
    }
}

fn append_goal_args(command: &mut Command, args: &DaemonGoalArgs) {
    if !args.goal_auto_pursue {
        return;
    }
    command.arg("--goal-auto-pursue");
    if let Some(target) = &args.goal_target {
        command.arg("--goal-target").arg(target);
    }
    if let Some(workdir) = &args.goal_workdir {
        command.arg("--goal-workdir").arg(workdir);
    }
    command
        .arg("--goal-sandbox")
        .arg(args.goal_sandbox.to_string())
        .arg("--goal-overall-timeout-seconds")
        .arg(args.goal_overall_timeout_seconds.to_string())
        .arg("--goal-segment-timeout-seconds")
        .arg(args.goal_segment_timeout_seconds.to_string())
        .arg("--goal-verifier-timeout-seconds")
        .arg(args.goal_verifier_timeout_seconds.to_string())
        .arg("--goal-max-segments")
        .arg(args.goal_max_segments.to_string())
        .arg("--goal-max-failures")
        .arg(args.goal_max_failures.to_string())
        .arg("--goal-poll-millis")
        .arg(args.goal_poll_millis.to_string());
}

pub(crate) async fn status_daemon(args: DaemonStatusArgs) -> Result<ExitCode> {
    let storage = StoragePaths::resolve()?;
    let paths = DaemonPaths::from_storage(&storage);
    let Some((descriptor, token)) = read_live_control(&paths)? else {
        eprintln!("{}", crate::output::format_daemon_not_running_line());
        return Ok(ExitCode::from(1));
    };
    authenticated_health(&descriptor, &token).await?;
    let view = DaemonStatusView {
        status: "running",
        instance_id: &descriptor.instance_id,
        pid: descriptor.pid,
        addr: descriptor.addr,
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&view)?);
    } else {
        println!(
            "{}",
            crate::output::format_daemon_running_line(descriptor.addr, descriptor.pid)
        );
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn read_verified_client_control() -> Result<DaemonClientControl> {
    let storage = StoragePaths::resolve()?;
    let paths = DaemonPaths::from_storage(&storage);
    let Some((descriptor, token)) = read_live_control(&paths)? else {
        bail!("workflow daemon is not running (control descriptor is absent)");
    };
    Ok(DaemonClientControl {
        addr: descriptor.addr,
        instance_id: descriptor.instance_id,
        token,
    })
}

pub(crate) async fn stop_daemon() -> Result<ExitCode> {
    let storage = StoragePaths::resolve()?;
    let paths = DaemonPaths::from_storage(&storage);
    stop_daemon_at(&paths, TERM_GRACE, KILL_GRACE).await
}

async fn stop_daemon_at(
    paths: &DaemonPaths,
    term_grace: Duration,
    kill_grace: Duration,
) -> Result<ExitCode> {
    let Some(descriptor) = read_descriptor_optional(paths)? else {
        eprintln!("{}", crate::output::format_daemon_not_running_line());
        return Ok(ExitCode::from(1));
    };
    match classify_descriptor_identity(&descriptor) {
        DescriptorIdentity::Exact => {}
        DescriptorIdentity::Gone => {
            remove_control_if_matches(paths, &descriptor.instance_id);
            eprintln!("{}", crate::output::format_daemon_not_running_stale_line());
            return Ok(ExitCode::from(1));
        }
        DescriptorIdentity::Unverifiable(reason) => {
            bail!(
                "refusing to signal unverifiable daemon {}: {reason}",
                descriptor.pid
            )
        }
    }

    #[cfg(not(windows))]
    {
        signal_process(descriptor.pid, SIGTERM);
        if wait_for_descriptor_exit(&descriptor, term_grace).await? {
            remove_control_if_matches(paths, &descriptor.instance_id);
            println!("{}", crate::output::format_daemon_stopped_line());
            return Ok(ExitCode::SUCCESS);
        }

        // Revalidate immediately before forced termination. A stale numeric pid is
        // never sufficient authority to send SIGKILL.
        match classify_descriptor_identity(&descriptor) {
            DescriptorIdentity::Exact => signal_process(descriptor.pid, SIGKILL),
            DescriptorIdentity::Gone => {
                remove_control_if_matches(paths, &descriptor.instance_id);
                println!("{}", crate::output::format_daemon_stopped_line());
                return Ok(ExitCode::SUCCESS);
            }
            DescriptorIdentity::Unverifiable(reason) => {
                bail!(
                    "daemon did not stop after TERM and its identity became unverifiable: {reason}"
                )
            }
        }
        if !wait_for_descriptor_exit(&descriptor, kill_grace).await? {
            bail!("daemon {} remained alive after SIGKILL", descriptor.pid);
        }
    }

    #[cfg(windows)]
    {
        let payload = encode_stop_datagram(&descriptor.instance_id);
        let graceful_budget = match send_loopback_datagram(paths.control_port(), &payload, None) {
            Ok(()) => term_grace,
            Err(error) if error.refused().is_some() => {
                bail!(
                    "refusing to send Windows daemon stop control datagram via {}: {error}",
                    paths.control_port().display()
                );
            }
            Err(_) => {
                // Control port file missing or transient send error; poll briefly
                // in case the daemon is already exiting before revalidated exact kill.
                CONTROL_POLL.min(term_grace)
            }
        };
        if wait_for_descriptor_exit(&descriptor, graceful_budget).await? {
            remove_control_if_matches(paths, &descriptor.instance_id);
            println!("{}", crate::output::format_daemon_stopped_line());
            return Ok(ExitCode::SUCCESS);
        }

        // Revalidate immediately before forced termination and kill only via the
        // exact single-handle birth fingerprint (never a blind numeric PID kill).
        match classify_descriptor_identity(&descriptor) {
            DescriptorIdentity::Exact => {
                let Some(expected_fp) = descriptor.birth_fingerprint.as_deref() else {
                    bail!(
                        "refusing to force-kill Windows daemon {} without a recorded birth fingerprint",
                        descriptor.pid
                    );
                };
                let _ = kill_exact_process_by_fingerprint(descriptor.pid, expected_fp);
            }
            DescriptorIdentity::Gone => {
                remove_control_if_matches(paths, &descriptor.instance_id);
                println!("{}", crate::output::format_daemon_stopped_line());
                return Ok(ExitCode::SUCCESS);
            }
            DescriptorIdentity::Unverifiable(reason) => {
                bail!(
                    "daemon did not stop after graceful stop and its identity became unverifiable: {reason}"
                )
            }
        }
        if !wait_for_descriptor_exit(&descriptor, kill_grace).await? {
            bail!(
                "daemon {} remained alive after exact termination",
                descriptor.pid
            );
        }
    }

    remove_control_if_matches(paths, &descriptor.instance_id);
    println!("{}", crate::output::format_daemon_stopped_line());
    Ok(ExitCode::SUCCESS)
}

#[cfg_attr(not(windows), allow(dead_code))]
fn encode_stop_datagram(instance_id: &str) -> Vec<u8> {
    let mut payload = Vec::with_capacity(DAEMON_STOP_PREFIX.len() + instance_id.len());
    payload.extend_from_slice(DAEMON_STOP_PREFIX);
    payload.extend_from_slice(instance_id.as_bytes());
    payload
}

#[cfg_attr(not(windows), allow(dead_code))]
fn matches_stop_datagram(payload: &[u8], expected_instance_id: &str) -> bool {
    let Some(raw_id) = payload.strip_prefix(DAEMON_STOP_PREFIX) else {
        return false;
    };
    let Ok(candidate) = std::str::from_utf8(raw_id) else {
        return false;
    };
    validate_instance_id(candidate).is_ok() && bearer_tokens_equal(candidate, expected_instance_id)
}

#[cfg(windows)]
fn start_windows_control_listener(
    port_path: &Path,
    instance_id: String,
) -> Result<(LoopbackDatagramListener, vyane_core::CancellationToken)> {
    let parent = port_path
        .parent()
        .with_context(|| format!("{} has no parent", port_path.display()))?;
    secure_directory(parent)?;
    let stop_cancel = vyane_core::CancellationToken::new();
    let cancel_cb = stop_cancel.clone();
    let mut listener = LoopbackDatagramListener::new(port_path, move |payload| {
        if matches_stop_datagram(payload, &instance_id) {
            cancel_cb.cancel();
        }
    })
    .with_context(|| format!("create daemon control listener {}", port_path.display()))?;
    listener
        .start()
        .with_context(|| format!("start daemon control listener {}", port_path.display()))?;
    Ok((listener, stop_cancel))
}

fn daemon_router(
    instance_id: &str,
    token: &str,
    workflows: DaemonWorkflowSupervisor,
    #[cfg(target_os = "linux")] agents: Option<crate::daemon_agent::DaemonAgentHost>,
) -> Router {
    daemon_router_with_body_limit(
        instance_id,
        token,
        workflows,
        #[cfg(target_os = "linux")]
        agents,
        DAEMON_BODY_LIMIT,
    )
}

fn daemon_router_with_body_limit(
    instance_id: &str,
    token: &str,
    workflows: DaemonWorkflowSupervisor,
    #[cfg(target_os = "linux")] agents: Option<crate::daemon_agent::DaemonAgentHost>,
    body_limit: usize,
) -> Router {
    let state = DaemonHttpState {
        instance_id: Arc::from(instance_id),
        workflows,
        #[cfg(target_os = "linux")]
        agents,
    };
    let router = Router::new()
        .route("/health", get(daemon_health))
        .merge(crate::daemon_workflow::routes());
    #[cfg(target_os = "linux")]
    let router = router.merge(crate::daemon_agent::routes());
    router
        .layer(DefaultBodyLimit::max(body_limit))
        .with_state(state)
        .layer(middleware::from_fn_with_state(
            BearerToken(Arc::from(token)),
            require_bearer,
        ))
}

async fn daemon_health(State(state): State<DaemonHttpState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".into(),
        instance_id: state.instance_id.to_string(),
    })
}

async fn require_bearer(
    State(token): State<BearerToken>,
    request: Request,
    next: Next,
) -> Response {
    let authorized = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|provided| bearer_tokens_equal(provided, token.0.as_ref()));
    if !authorized {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

pub(crate) fn bearer_tokens_equal(provided: &str, expected: &str) -> bool {
    if provided.len() != expected.len() {
        return false;
    }
    provided
        .bytes()
        .zip(expected.bytes())
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

async fn authenticated_health(descriptor: &DaemonDescriptor, token: &str) -> Result<()> {
    if !descriptor.addr.ip().is_loopback() {
        bail!(
            "daemon descriptor contains non-loopback address {}",
            descriptor.addr
        );
    }
    let client = reqwest::Client::builder()
        .timeout(HEALTH_TIMEOUT)
        .no_proxy()
        .gzip(false)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build daemon health client")?;
    let response = client
        .get(format!("http://{}/health", descriptor.addr))
        .bearer_auth(token)
        .send()
        .await
        .with_context(|| format!("connect to daemon at {}", descriptor.addr))?;
    if response.status() != reqwest::StatusCode::OK {
        bail!("daemon health returned HTTP {}", response.status());
    }
    if response
        .content_length()
        .is_some_and(|length| length > HEALTH_BODY_LIMIT as u64)
    {
        bail!("daemon health response exceeds {HEALTH_BODY_LIMIT} bytes");
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("read daemon health response")?;
        if bytes.len().saturating_add(chunk.len()) > HEALTH_BODY_LIMIT {
            bail!("daemon health response exceeds {HEALTH_BODY_LIMIT} bytes");
        }
        bytes.extend_from_slice(&chunk);
    }
    let health: HealthResponse =
        serde_json::from_slice(&bytes).context("parse daemon health response")?;
    if health.status != "ok" || health.instance_id != descriptor.instance_id {
        bail!("daemon health identity does not match its control descriptor");
    }
    Ok(())
}

fn current_descriptor(addr: SocketAddr) -> Result<DaemonDescriptor> {
    let pid = i32::try_from(std::process::id()).context("daemon pid does not fit i32")?;
    #[cfg(not(windows))]
    let pgid = pgid_of(pid).context("read daemon process group")?;
    #[cfg(windows)]
    let pgid = pid;
    let started_at = process_start_time(pid).context("read daemon process start time")?;
    let birth_fingerprint = process_birth_fingerprint(pid);
    #[cfg(any(target_os = "linux", windows))]
    if birth_fingerprint.is_none() {
        bail!("read daemon birth fingerprint");
    }
    Ok(DaemonDescriptor {
        schema: DAEMON_DESCRIPTOR_SCHEMA,
        instance_id: format!("daemon:{}", uuid::Uuid::now_v7()),
        pid,
        pgid,
        started_at,
        birth_fingerprint,
        addr,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DescriptorIdentity {
    Exact,
    Gone,
    Unverifiable(&'static str),
}

fn classify_descriptor_identity(descriptor: &DaemonDescriptor) -> DescriptorIdentity {
    match verify_controller_identity(
        descriptor.pid,
        descriptor.pgid,
        descriptor.started_at,
        descriptor.birth_fingerprint.as_deref(),
    ) {
        IdentityCheck::Match => DescriptorIdentity::Exact,
        IdentityCheck::Dead => DescriptorIdentity::Gone,
        IdentityCheck::Mismatch(
            "process group mismatch"
            | "process start time mismatch"
            | "process birth fingerprint mismatch",
        ) => DescriptorIdentity::Gone,
        IdentityCheck::Mismatch(reason) => DescriptorIdentity::Unverifiable(reason),
    }
}

async fn wait_for_descriptor_exit(descriptor: &DaemonDescriptor, grace: Duration) -> Result<bool> {
    let deadline = tokio::time::Instant::now() + grace;
    loop {
        match classify_descriptor_identity(descriptor) {
            DescriptorIdentity::Gone => return Ok(true),
            DescriptorIdentity::Exact => {}
            DescriptorIdentity::Unverifiable(reason) => {
                bail!("lost exact daemon identity while waiting for exit: {reason}")
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(false);
        }
        tokio::time::sleep(CONTROL_POLL).await;
    }
}

fn parse_loopback_addr(value: &str) -> Result<SocketAddr> {
    let addr: SocketAddr = value
        .parse()
        .with_context(|| format!("invalid daemon listen address `{value}`"))?;
    if !addr.ip().is_loopback() {
        bail!("daemon listen address must be loopback, got {addr}");
    }
    Ok(addr)
}

pub(crate) fn generate_bearer_token() -> Result<String> {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).context("generate daemon bearer token")?;
    let mut token = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut token, "{byte:02x}");
    }
    Ok(token)
}

pub(crate) fn validate_bearer_token(token: &str) -> Result<()> {
    if token.len() != 64
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("daemon bearer token file is malformed");
    }
    Ok(())
}

fn read_token_unlocked(path: &Path) -> Result<String> {
    let bytes = read_bounded(path, MAX_TOKEN_BYTES)?;
    let token = std::str::from_utf8(&bytes)
        .context("daemon token is not UTF-8")?
        .trim_end_matches(['\r', '\n'])
        .to_string();
    validate_bearer_token(&token)?;
    require_owner_only(path)?;
    Ok(token)
}

fn read_descriptor_optional_unlocked(path: &Path) -> Result<Option<DaemonDescriptor>> {
    let bytes = match read_bounded(path, MAX_DESCRIPTOR_BYTES) {
        Ok(bytes) => bytes,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    require_owner_only(path)?;
    let descriptor: DaemonDescriptor =
        serde_json::from_slice(&bytes).context("parse daemon control descriptor")?;
    if descriptor.schema != DAEMON_DESCRIPTOR_SCHEMA {
        bail!("unsupported daemon descriptor schema {}", descriptor.schema);
    }
    if descriptor.pid <= 0 || descriptor.pgid <= 0 || !descriptor.addr.ip().is_loopback() {
        bail!("daemon control descriptor contains invalid process or address fields");
    }
    validate_instance_id(&descriptor.instance_id)?;
    Ok(Some(descriptor))
}

fn validate_instance_id(value: &str) -> Result<()> {
    let Some(raw) = value.strip_prefix("daemon:") else {
        bail!("daemon control descriptor contains invalid instance identity");
    };
    let parsed = uuid::Uuid::parse_str(raw)
        .context("daemon control descriptor contains invalid instance identity")?;
    if parsed.get_version_num() != 7
        || parsed.get_variant() != uuid::Variant::RFC4122
        || parsed.hyphenated().to_string() != raw
    {
        bail!("daemon control descriptor contains non-canonical instance identity");
    }
    Ok(())
}

#[derive(Debug)]
struct DaemonControlLock {
    file: std::fs::File,
}

#[derive(Debug)]
struct DaemonControlLockTimeout {
    path: PathBuf,
}

impl std::fmt::Display for DaemonControlLockTimeout {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "timed out after {} ms waiting for daemon control lock {}",
            CONTROL_LOCK_BUDGET.as_millis(),
            self.path.display()
        )
    }
}

impl std::error::Error for DaemonControlLockTimeout {}

impl Drop for DaemonControlLock {
    fn drop(&mut self) {
        let _ = fs4::fs_std::FileExt::unlock(&self.file);
    }
}

fn acquire_control_lock(paths: &DaemonPaths) -> Result<DaemonControlLock> {
    secure_directory(&paths.data_dir)?;
    let path = paths.control_lock();
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if !metadata.file_type().is_file() => {
            bail!(
                "daemon control lock {} is not a regular file",
                path.display()
            )
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("stat daemon control lock {}", path.display()));
        }
    }
    let mut options = std::fs::OpenOptions::new();
    options.create(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let file = options
        .open(&path)
        .with_context(|| format!("open daemon control lock {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("chmod daemon control lock {}", path.display()))?;
    }
    #[cfg(windows)]
    {
        make_private(&path, Some(PRIVATE_FILE_MODE))
            .with_context(|| format!("restrict daemon control lock {}", path.display()))?;
    }

    let deadline = std::time::Instant::now() + CONTROL_LOCK_BUDGET;
    loop {
        match fs4::fs_std::FileExt::try_lock_exclusive(&file) {
            Ok(true) => return Ok(DaemonControlLock { file }),
            Ok(false) if std::time::Instant::now() < deadline => {
                std::thread::sleep(CONTROL_LOCK_POLL);
            }
            Ok(false) => {
                return Err(DaemonControlLockTimeout { path }.into());
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("lock daemon control file {}", path.display()));
            }
        }
    }
}

/// A daemon that is still publishing its control generation may briefly own
/// the lock when its launcher polls readiness. Treat only that typed
/// contention as "not ready yet"; the outer startup deadline remains the
/// bound, while malformed control data and filesystem failures stay fatal.
fn read_starting_control_optional(
    paths: &DaemonPaths,
) -> Result<Option<(DaemonDescriptor, Option<String>)>> {
    match read_control_optional(paths) {
        Ok(control) => Ok(control),
        Err(error)
            if error
                .chain()
                .any(|cause| cause.downcast_ref::<DaemonControlLockTimeout>().is_some()) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn read_control_optional(
    paths: &DaemonPaths,
) -> Result<Option<(DaemonDescriptor, Option<String>)>> {
    let _lock = acquire_control_lock(paths)?;
    let Some(descriptor) = read_descriptor_optional_unlocked(&paths.descriptor())? else {
        return Ok(None);
    };
    let token = if paths.token().try_exists().with_context(|| {
        format!(
            "check daemon token existence at {}",
            paths.token().display()
        )
    })? {
        Some(read_token_unlocked(&paths.token())?)
    } else {
        None
    };
    Ok(Some((descriptor, token)))
}

/// Read one internally consistent, live control generation.
///
/// Identity is classified while the control lock is held. A dead generation
/// is removed before returning, without consulting its token; a live or
/// unverifiable generation is never replaced merely because its token is
/// missing or malformed.
fn read_live_control(paths: &DaemonPaths) -> Result<Option<(DaemonDescriptor, String)>> {
    let _lock = acquire_control_lock(paths)?;
    let Some(descriptor) = read_descriptor_optional_unlocked(&paths.descriptor())? else {
        return Ok(None);
    };
    match classify_descriptor_identity(&descriptor) {
        DescriptorIdentity::Gone => {
            let _ = std::fs::remove_file(paths.descriptor());
            let _ = std::fs::remove_file(paths.token());
            let _ = std::fs::remove_file(paths.control_port());
            let _ = sync_directory(&paths.data_dir);
            Ok(None)
        }
        DescriptorIdentity::Unverifiable(reason) => {
            bail!("workflow daemon control identity is unverifiable: {reason}")
        }
        DescriptorIdentity::Exact => {
            if !paths.token().try_exists().with_context(|| {
                format!(
                    "check daemon token existence at {}",
                    paths.token().display()
                )
            })? {
                bail!("workflow daemon control is incomplete (bearer token is absent)");
            }
            let token = read_token_unlocked(&paths.token())?;
            Ok(Some((descriptor, token)))
        }
    }
}

fn read_descriptor_optional(paths: &DaemonPaths) -> Result<Option<DaemonDescriptor>> {
    let _lock = acquire_control_lock(paths)?;
    read_descriptor_optional_unlocked(&paths.descriptor())
}

fn publish_control(paths: &DaemonPaths, token: &str, descriptor: &DaemonDescriptor) -> Result<()> {
    let _lock = acquire_control_lock(paths)?;
    write_private_atomic(&paths.token(), token.as_bytes())?;
    if let Err(error) = write_private_json(&paths.descriptor(), descriptor) {
        let _ = std::fs::remove_file(paths.token());
        return Err(error);
    }
    Ok(())
}

fn publish_control_then_start_goal<T>(
    paths: &DaemonPaths,
    token: &str,
    descriptor: &DaemonDescriptor,
    start_goal: impl FnOnce() -> T,
) -> Result<T> {
    publish_control(paths, token, descriptor)?;
    Ok(start_goal())
}

fn read_bounded(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let metadata = std::fs::symlink_metadata(path)
        .map_err(anyhow::Error::new)
        .with_context(|| format!("stat {}", path.display()))?;
    if !metadata.file_type().is_file() {
        bail!("{} is not a regular file", path.display());
    }
    require_owner_only(path)?;
    if metadata.len() > limit as u64 {
        bail!("{} exceeds {limit} bytes", path.display());
    }
    let mut file = std::fs::File::open(path)
        .map_err(anyhow::Error::new)
        .with_context(|| format!("open {}", path.display()))?;
    let mut bytes = Vec::new();
    std::io::Read::by_ref(&mut file)
        .take(u64::try_from(limit).unwrap_or(u64::MAX) + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("read {}", path.display()))?;
    if bytes.len() > limit {
        bail!("{} exceeds {limit} bytes", path.display());
    }
    Ok(bytes)
}

fn write_private_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(value).context("serialize daemon descriptor")?;
    write_private_atomic(path, &bytes)
}

pub(crate) fn write_private_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .with_context(|| format!("{} has no parent", path.display()))?;
    secure_directory(parent)?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .context("private control filename is not UTF-8")?;
    let temp = parent.join(format!(
        ".{name}.{}.{}.tmp",
        std::process::id(),
        uuid::Uuid::now_v7()
    ));
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut file = options
        .open(&temp)
        .with_context(|| format!("create {}", temp.display()))?;
    let result = (|| -> Result<()> {
        #[cfg(windows)]
        make_private(&temp, Some(PRIVATE_FILE_MODE))
            .with_context(|| format!("restrict {}", temp.display()))?;
        file.write_all(bytes)
            .with_context(|| format!("write {}", temp.display()))?;
        file.sync_all()
            .with_context(|| format!("sync {}", temp.display()))?;
        drop(file);
        #[cfg(windows)]
        secure_replace(&temp, path).with_context(|| format!("publish {}", path.display()))?;
        #[cfg(not(windows))]
        std::fs::rename(&temp, path).with_context(|| format!("publish {}", path.display()))?;
        sync_directory(parent)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

fn secure_directory(path: &Path) -> Result<()> {
    std::fs::create_dir_all(path).with_context(|| format!("create {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("chmod {}", path.display()))?;
    }
    #[cfg(windows)]
    {
        make_private(path, Some(PRIVATE_DIR_MODE))
            .with_context(|| format!("restrict directory {}", path.display()))?;
    }
    Ok(())
}

fn open_private_log(path: &Path) -> Result<std::fs::File> {
    let parent = path
        .parent()
        .with_context(|| format!("{} has no parent", path.display()))?;
    secure_directory(parent)?;
    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true).read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let file = options
        .open(path)
        .with_context(|| format!("open daemon log {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("chmod daemon log {}", path.display()))?;
    }
    #[cfg(windows)]
    {
        make_private(path, Some(PRIVATE_FILE_MODE))
            .with_context(|| format!("restrict daemon log {}", path.display()))?;
    }
    Ok(file)
}

fn require_owner_only(path: &Path) -> Result<()> {
    #[cfg(not(any(unix, windows)))]
    let _ = path;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(path)
            .with_context(|| format!("stat {}", path.display()))?
            .permissions()
            .mode()
            & 0o777;
        if mode & 0o077 != 0 {
            bail!("{} is not owner-only (mode {mode:o})", path.display());
        }
    }
    #[cfg(windows)]
    {
        let problem = private_problem(SecureTarget::Path(path), None, true)
            .with_context(|| format!("inspect private permissions of {}", path.display()))?;
        if let Some(problem) = problem {
            bail!(
                "{} is not owner-only (Windows security descriptor problem: {problem})",
                path.display()
            );
        }
    }
    Ok(())
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> Result<()> {
    std::fs::File::open(path)
        .with_context(|| format!("open directory {} for sync", path.display()))?
        .sync_all()
        .with_context(|| format!("sync directory {}", path.display()))
}

#[cfg(windows)]
fn sync_directory(path: &Path) -> Result<()> {
    fsync_directory(path).with_context(|| format!("sync directory {}", path.display()))
}

#[cfg(not(any(unix, windows)))]
fn sync_directory(_path: &Path) -> Result<()> {
    Ok(())
}

fn remove_control_if_matches(paths: &DaemonPaths, instance_id: &str) {
    let Ok(_lock) = acquire_control_lock(paths) else {
        return;
    };
    let matches = read_descriptor_optional_unlocked(&paths.descriptor())
        .ok()
        .flatten()
        .is_some_and(|descriptor| descriptor.instance_id == instance_id);
    if !matches {
        return;
    }
    let _ = std::fs::remove_file(paths.descriptor());
    let _ = std::fs::remove_file(paths.token());
    let _ = std::fs::remove_file(paths.control_port());
    let _ = sync_directory(&paths.data_dir);
}

/// Most schedules one [`tick_due_schedules`] call advances.
pub(crate) const SCHEDULE_TICK_BATCH: usize = 64;

/// Result of one scheduler tick.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ScheduleTick {
    /// Schedules this tick triggered, after their atomic advance. Each one has
    /// one more run in flight; the runner must call
    /// [`vyane_task::SqliteDispatchStore::finish_run`] when that run ends.
    pub triggered: Vec<vyane_task::ScheduleRecord>,
    /// Due schedules another scheduler advanced first, or that reached their
    /// in-flight limit between the read and the write.
    pub skipped: Vec<String>,
}

/// Advance every due schedule of the local owner at `now`.
///
/// This is a polling hook, not a loop: callers decide the cadence and what a
/// trigger runs. It changes nothing in the default workflow or goal daemon.
#[allow(dead_code)] // Embedding hook; the bundled daemon does not run schedules yet.
pub(crate) fn tick_due_schedules(
    store: &vyane_task::SqliteDispatchStore,
    now: DateTime<Utc>,
) -> vyane_task::Result<ScheduleTick> {
    tick_due_schedules_for(store, LOCAL_TASK_OWNER, now, SCHEDULE_TICK_BATCH)
}

/// [`tick_due_schedules`] for an explicit owner and batch size.
///
/// Each trigger goes through [`vyane_task::SqliteDispatchStore::mark_triggered`]
/// with the revision read in the same tick, so two schedulers racing on one
/// database trigger a schedule at most once per due slot, and a schedule never
/// exceeds its `max_concurrency` runs in flight. Losing such a race is a skip,
/// not an error; any other store error stops the tick.
pub(crate) fn tick_due_schedules_for(
    store: &vyane_task::SqliteDispatchStore,
    owner: &str,
    now: DateTime<Utc>,
    limit: usize,
) -> vyane_task::Result<ScheduleTick> {
    let due = store.due_schedules(owner, now, limit)?;
    trigger_due_snapshot(store, owner, due, now)
}

/// Trigger each schedule of a due list read earlier, skipping any that another
/// scheduler advanced (or that filled up) since that read.
fn trigger_due_snapshot(
    store: &vyane_task::SqliteDispatchStore,
    owner: &str,
    due: Vec<vyane_task::ScheduleRecord>,
    now: DateTime<Utc>,
) -> vyane_task::Result<ScheduleTick> {
    let mut tick = ScheduleTick::default();
    for schedule in due {
        match store.mark_triggered(owner, &schedule.id, schedule.revision, now) {
            Ok(record) => tick.triggered.push(record),
            Err(
                vyane_task::TaskStoreError::Conflict { .. }
                | vyane_task::TaskStoreError::InvalidInput(_)
                | vyane_task::TaskStoreError::NotFound { .. },
            ) => tick.skipped.push(schedule.id),
            Err(error) => return Err(error),
        }
    }
    Ok(tick)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod schedule_tick_tests {
    use super::*;
    use vyane_task::{ScheduleSpec, SqliteDispatchStore};

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).unwrap()
    }

    fn store() -> (tempfile::TempDir, SqliteDispatchStore) {
        let dir = crate::test_support::private_tempdir();
        let store = SqliteDispatchStore::open(dir.path().join("dispatch.db")).unwrap();
        (dir, store)
    }

    #[test]
    fn tick_advances_only_due_schedules() {
        let (_dir, store) = store();
        store
            .create_schedule(
                LOCAL_TASK_OWNER,
                ScheduleSpec::new("due", 60, at(100)),
                at(0),
            )
            .unwrap();
        store
            .create_schedule(
                LOCAL_TASK_OWNER,
                ScheduleSpec::new("later", 60, at(500)),
                at(0),
            )
            .unwrap();
        let mut disabled = ScheduleSpec::new("off", 60, at(50));
        disabled.enabled = false;
        store
            .create_schedule(LOCAL_TASK_OWNER, disabled, at(0))
            .unwrap();
        store
            .create_schedule("someone-else", ScheduleSpec::new("due", 60, at(50)), at(0))
            .unwrap();

        let tick = tick_due_schedules(&store, at(130)).unwrap();
        assert_eq!(tick.skipped, Vec::<String>::new());
        assert_eq!(tick.triggered.len(), 1);
        let record = &tick.triggered[0];
        assert_eq!(record.id, "due");
        assert_eq!(record.in_flight, 1);
        assert_eq!(record.trigger_count, 1);
        assert_eq!(record.next_due_at, at(160));
        assert_eq!(record.last_triggered_at, Some(at(130)));
        let other = store.get_schedule("someone-else", "due").unwrap().unwrap();
        assert_eq!(other.trigger_count, 0);
    }

    #[test]
    fn tick_respects_the_reentrancy_limit_until_the_run_finishes() {
        let (_dir, store) = store();
        store
            .create_schedule(LOCAL_TASK_OWNER, ScheduleSpec::new("job", 10, at(0)), at(0))
            .unwrap();
        assert_eq!(
            tick_due_schedules(&store, at(0)).unwrap().triggered.len(),
            1
        );
        // Due again, but the single allowed run is still in flight.
        let blocked = tick_due_schedules(&store, at(25)).unwrap();
        assert!(blocked.triggered.is_empty());
        assert!(blocked.skipped.is_empty());
        store.finish_run(LOCAL_TASK_OWNER, "job", at(26)).unwrap();
        let resumed = tick_due_schedules(&store, at(27)).unwrap();
        assert_eq!(resumed.triggered.len(), 1);
        // Missed slots are skipped, not replayed.
        assert_eq!(resumed.triggered[0].trigger_count, 2);
        assert_eq!(resumed.triggered[0].next_due_at, at(30));
    }

    #[test]
    fn tick_allows_bounded_concurrency() {
        let (_dir, store) = store();
        let mut spec = ScheduleSpec::new("fan", 10, at(0));
        spec.max_concurrency = 2;
        store
            .create_schedule(LOCAL_TASK_OWNER, spec, at(0))
            .unwrap();
        assert_eq!(
            tick_due_schedules(&store, at(0)).unwrap().triggered.len(),
            1
        );
        assert_eq!(
            tick_due_schedules(&store, at(10)).unwrap().triggered.len(),
            1
        );
        assert!(
            tick_due_schedules(&store, at(20))
                .unwrap()
                .triggered
                .is_empty()
        );
        let record = store
            .get_schedule(LOCAL_TASK_OWNER, "fan")
            .unwrap()
            .unwrap();
        assert_eq!(record.in_flight, 2);
    }

    #[test]
    fn competing_ticks_trigger_each_slot_once() {
        let (_dir, store) = store();
        store
            .create_schedule(
                LOCAL_TASK_OWNER,
                ScheduleSpec::new("race", 60, at(0)),
                at(0),
            )
            .unwrap();
        // Two schedulers read the same due list before either writes.
        let first_read = store.due_schedules(LOCAL_TASK_OWNER, at(5), 10).unwrap();
        let second_read = store.due_schedules(LOCAL_TASK_OWNER, at(5), 10).unwrap();
        let first = trigger_due_snapshot(&store, LOCAL_TASK_OWNER, first_read, at(5)).unwrap();
        let second = trigger_due_snapshot(&store, LOCAL_TASK_OWNER, second_read, at(5)).unwrap();
        assert_eq!(first.triggered.len(), 1);
        assert!(first.skipped.is_empty());
        assert!(second.triggered.is_empty());
        assert_eq!(second.skipped, ["race"]);
        let record = store
            .get_schedule(LOCAL_TASK_OWNER, "race")
            .unwrap()
            .unwrap();
        assert_eq!(record.trigger_count, 1);
        assert_eq!(record.in_flight, 1);
    }

    #[test]
    fn tick_batch_is_bounded_and_reports_store_errors() {
        let (_dir, store) = store();
        for index in 0..5 {
            store
                .create_schedule(
                    LOCAL_TASK_OWNER,
                    ScheduleSpec::new(format!("s{index}"), 60, at(index)),
                    at(0),
                )
                .unwrap();
        }
        let tick = tick_due_schedules_for(&store, LOCAL_TASK_OWNER, at(10), 3).unwrap();
        assert_eq!(
            tick.triggered
                .iter()
                .map(|r| r.id.as_str())
                .collect::<Vec<_>>(),
            ["s0", "s1", "s2"]
        );
        assert_eq!(
            tick_due_schedules(&store, at(10)).unwrap().triggered.len(),
            2
        );
        assert!(tick_due_schedules_for(&store, LOCAL_TASK_OWNER, at(10), 0).is_err());
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use tower::ServiceExt as _;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const INSTANCE_A: &str = "daemon:01890f3e-7b7c-7cc2-98d2-3f9a2b6c7d8e";
    const INSTANCE_B: &str = "daemon:01890f3e-7b7d-7cc2-98d2-3f9a2b6c7d8e";

    async fn test_workflow_supervisor(
        data_dir: &Path,
        instance_id: &str,
    ) -> DaemonWorkflowSupervisor {
        let service = VyaneService::from_loaded_with_paths(
            vyane_service::LoadedConfig {
                config: vyane_config::ResolvedConfig::default(),
                files: Vec::new(),
                secrets: std::collections::BTreeMap::new(),
            },
            StoragePaths::from_data_dir(data_dir),
        )
        .unwrap();
        DaemonWorkflowSupervisor::open(Arc::new(service), instance_id.to_string())
            .await
            .unwrap()
    }

    #[test]
    fn tokens_are_256_bit_lowercase_hex() {
        let first = generate_bearer_token().unwrap();
        let second = generate_bearer_token().unwrap();
        validate_bearer_token(&first).unwrap();
        assert_eq!(first.len(), 64);
        assert_ne!(first, second);
    }

    #[test]
    fn daemon_rejects_non_loopback_addresses() {
        assert!(parse_loopback_addr("127.0.0.1:0").is_ok());
        assert!(parse_loopback_addr("[::1]:0").is_ok());
        assert!(parse_loopback_addr("0.0.0.0:9722").is_err());
        assert!(parse_loopback_addr("192.0.2.1:9722").is_err());
    }

    #[tokio::test]
    async fn health_requires_the_exact_bearer_token() {
        let directory = crate::test_support::private_tempdir();
        let workflows = test_workflow_supervisor(directory.path(), INSTANCE_A).await;
        let app = daemon_router(
            INSTANCE_A,
            &"a".repeat(64),
            workflows,
            #[cfg(target_os = "linux")]
            None,
        );
        for authorization in [None, Some("Bearer wrong")] {
            let mut request = HttpRequest::get("/health");
            if let Some(value) = authorization {
                request = request.header(header::AUTHORIZATION, value);
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }

        let response = app
            .oneshot(
                HttpRequest::get("/health")
                    .header(header::AUTHORIZATION, format!("Bearer {}", "a".repeat(64)))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn workflow_routes_are_authenticated_cors_closed_and_body_bounded() {
        let directory = crate::test_support::private_tempdir();
        let workflows = test_workflow_supervisor(directory.path(), INSTANCE_A).await;
        let token = "a".repeat(64);
        let app = daemon_router_with_body_limit(
            INSTANCE_A,
            &token,
            workflows,
            #[cfg(target_os = "linux")]
            None,
            32,
        );

        let preflight = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .method("OPTIONS")
                    .uri("/v1/workflows")
                    .header(header::ORIGIN, "https://attacker.invalid")
                    .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(preflight.status(), StatusCode::UNAUTHORIZED);
        assert!(
            preflight
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );

        let oversized = app
            .oneshot(
                HttpRequest::post("/v1/workflows")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(vec![b'x'; 33]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn health_response_is_rejected_above_the_streaming_limit() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(
                ResponseTemplate::new(200).set_body_bytes(vec![b'x'; HEALTH_BODY_LIMIT + 1]),
            )
            .mount(&server)
            .await;
        let descriptor = DaemonDescriptor {
            schema: DAEMON_DESCRIPTOR_SCHEMA,
            instance_id: INSTANCE_A.into(),
            pid: 1,
            pgid: 1,
            started_at: Utc::now(),
            birth_fingerprint: Some("unused".into()),
            addr: *server.address(),
        };

        let error = authenticated_health(&descriptor, &"a".repeat(64))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("exceeds 16384 bytes"));
    }

    #[cfg(unix)]
    #[test]
    fn control_files_and_directory_are_owner_only() {
        use std::os::unix::fs::PermissionsExt as _;

        let directory = crate::test_support::private_tempdir();
        let data_dir = directory.path().join("data");
        let path = data_dir.join("control");
        write_private_atomic(&path, b"private").unwrap();
        assert_eq!(
            std::fs::metadata(&data_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn old_generation_cleanup_cannot_remove_new_descriptor_or_token() {
        let directory = crate::test_support::private_tempdir();
        let storage = StoragePaths::from_data_dir(directory.path());
        let paths = DaemonPaths::from_storage(&storage);
        let descriptor = |instance_id: &str, pid: i32| DaemonDescriptor {
            schema: DAEMON_DESCRIPTOR_SCHEMA,
            instance_id: instance_id.into(),
            pid,
            pgid: pid,
            started_at: Utc::now(),
            birth_fingerprint: Some(format!("birth-{pid}")),
            addr: "127.0.0.1:9722".parse().unwrap(),
        };
        let old = descriptor(INSTANCE_A, 101);
        let new = descriptor(INSTANCE_B, 202);
        let old_token = "a".repeat(64);
        let new_token = "b".repeat(64);

        publish_control(&paths, &old_token, &old).unwrap();
        publish_control(&paths, &new_token, &new).unwrap();
        remove_control_if_matches(&paths, &old.instance_id);

        let (current, token) = read_control_optional(&paths).unwrap().unwrap();
        assert_eq!(current, new);
        assert_eq!(token.as_deref(), Some(new_token.as_str()));
    }

    #[test]
    fn descriptor_only_read_is_not_blocked_by_a_malformed_token() {
        let directory = crate::test_support::private_tempdir();
        let storage = StoragePaths::from_data_dir(directory.path());
        let paths = DaemonPaths::from_storage(&storage);
        let descriptor = DaemonDescriptor {
            schema: DAEMON_DESCRIPTOR_SCHEMA,
            instance_id: INSTANCE_A.into(),
            pid: 101,
            pgid: 101,
            started_at: Utc::now(),
            birth_fingerprint: Some("birth-101".into()),
            addr: "127.0.0.1:9722".parse().unwrap(),
        };
        publish_control(&paths, &"a".repeat(64), &descriptor).unwrap();
        write_private_atomic(&paths.token(), b"malformed").unwrap();

        assert!(read_control_optional(&paths).is_err());
        assert!(read_starting_control_optional(&paths).is_err());
        assert_eq!(read_descriptor_optional(&paths).unwrap(), Some(descriptor));
    }

    #[test]
    fn startup_read_retries_only_typed_control_lock_contention() {
        let directory = crate::test_support::private_tempdir();
        let storage = StoragePaths::from_data_dir(directory.path());
        let paths = DaemonPaths::from_storage(&storage);
        let held = acquire_control_lock(&paths).unwrap();

        assert!(read_starting_control_optional(&paths).unwrap().is_none());

        drop(held);
        let descriptor = DaemonDescriptor {
            schema: DAEMON_DESCRIPTOR_SCHEMA,
            instance_id: INSTANCE_A.into(),
            pid: 101,
            pgid: 101,
            started_at: Utc::now(),
            birth_fingerprint: Some("birth-101".into()),
            addr: "127.0.0.1:9722".parse().unwrap(),
        };
        publish_control(&paths, &"a".repeat(64), &descriptor).unwrap();
        assert_eq!(
            read_starting_control_optional(&paths).unwrap().unwrap().0,
            descriptor
        );
    }

    #[test]
    fn stale_generation_cleanup_does_not_parse_its_malformed_token() {
        let directory = crate::test_support::private_tempdir();
        let storage = StoragePaths::from_data_dir(directory.path());
        let paths = DaemonPaths::from_storage(&storage);
        let descriptor = DaemonDescriptor {
            schema: DAEMON_DESCRIPTOR_SCHEMA,
            instance_id: INSTANCE_A.into(),
            pid: 2_000_000_000,
            pgid: 2_000_000_000,
            started_at: Utc::now(),
            birth_fingerprint: Some("definitely-not-live".into()),
            addr: "127.0.0.1:9722".parse().unwrap(),
        };
        publish_control(&paths, &"a".repeat(64), &descriptor).unwrap();
        write_private_atomic(&paths.token(), b"malformed").unwrap();

        #[cfg(any(unix, windows))]
        {
            assert!(read_live_control(&paths).unwrap().is_none());
            assert!(!paths.descriptor().exists());
            assert!(!paths.token().exists());
        }
        #[cfg(not(any(unix, windows)))]
        {
            let error = read_live_control(&paths).unwrap_err();
            assert!(error.to_string().contains("identity is unverifiable"));
            // Without process identity, do not assume that this generation is
            // stale or delete its control files. Do not parse the token either.
            assert_eq!(read_descriptor_optional(&paths).unwrap(), Some(descriptor));
            assert_eq!(std::fs::read(paths.token()).unwrap(), b"malformed");
        }
    }

    #[test]
    fn failed_control_publication_does_not_start_goal_work() {
        use vyane_goal::{GoalStatus, GoalStore as _, NewGoal, SqliteGoalStore};

        let directory = crate::test_support::private_tempdir();
        let store = SqliteGoalStore::open(directory.path().join("goals.sqlite3")).unwrap();
        let mut goal = NewGoal::new("publication-gate", Utc::now());
        goal.id = Some("publication-gate".into());
        store.create(LOCAL_TASK_OWNER, goal).unwrap();

        let blocked_control_root = directory.path().join("not-a-directory");
        std::fs::write(&blocked_control_root, b"blocked").unwrap();
        let paths = DaemonPaths {
            data_dir: blocked_control_root,
        };
        let descriptor = DaemonDescriptor {
            schema: DAEMON_DESCRIPTOR_SCHEMA,
            instance_id: INSTANCE_A.into(),
            pid: 101,
            pgid: 101,
            started_at: Utc::now(),
            birth_fingerprint: Some("birth-101".into()),
            addr: "127.0.0.1:9722".parse().unwrap(),
        };

        let result = publish_control_then_start_goal(&paths, &"a".repeat(64), &descriptor, || {
            store
                .claim(
                    LOCAL_TASK_OWNER,
                    "publication-gate",
                    "must-not-run",
                    60,
                    Utc::now(),
                )
                .unwrap()
        });

        assert!(result.is_err());
        let untouched = store
            .get(LOCAL_TASK_OWNER, "publication-gate")
            .unwrap()
            .unwrap();
        assert_eq!(untouched.status, GoalStatus::Queued);
        assert_eq!(untouched.claim_generation, 0);
        assert!(untouched.claimed_by.is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn readiness_error_cleanup_kills_and_reaps_the_child() {
        let mut command = Command::new("sh");
        command.args(["-c", "exec sleep 30"]);
        let child = spawn_tokio_in_session(command).unwrap();
        let pid = i32::try_from(child.id().unwrap()).unwrap();
        let process_pid = rustix::process::Pid::from_raw(pid).unwrap();
        assert_eq!(
            rustix::process::getsid(Some(process_pid)).unwrap(),
            process_pid,
            "resident daemon startup must create a new POSIX session"
        );
        let mut starting = StartingDaemon::new(child);

        starting.kill_and_reap().await.unwrap();

        assert!(!crate::task::proc::pid_alive(pid));
    }

    #[test]
    fn stop_datagram_encode_and_match_require_exact_canonical_instance_id() {
        let encoded_a = encode_stop_datagram(INSTANCE_A);
        assert_eq!(encoded_a, format!("stop:{INSTANCE_A}").into_bytes());
        assert!(matches_stop_datagram(&encoded_a, INSTANCE_A));
        assert!(!matches_stop_datagram(&encoded_a, INSTANCE_B));

        for malformed in [
            b"".as_slice(),
            b"stop:",
            b"stop:not-a-daemon-id",
            b"stop:daemon:not-a-uuid",
            b"wake:daemon:01890f3e-7b7c-7cc2-98d2-3f9a2b6c7d8e",
            b"stop:daemon:01890f3e-7b7c-7cc2-98d2-3f9a2b6c7d8e\n",
            b"stop:daemon:01890f3e-7b7c-7cc2-98d2-3f9a2b6c7d8e ",
            b"stop:\xff\xfe",
        ] {
            assert!(
                !matches_stop_datagram(malformed, INSTANCE_A),
                "expected malformed stop datagram to be ignored: {malformed:?}"
            );
        }
    }

    #[test]
    fn control_port_cleanup_respects_generation_and_clears_stale_entries() {
        let directory = crate::test_support::private_tempdir();
        let storage = StoragePaths::from_data_dir(directory.path());
        let paths = DaemonPaths::from_storage(&storage);
        let make_desc = |instance_id: &str, pid: i32| DaemonDescriptor {
            schema: DAEMON_DESCRIPTOR_SCHEMA,
            instance_id: instance_id.into(),
            pid,
            pgid: pid,
            started_at: Utc::now(),
            birth_fingerprint: Some(format!("birth-{pid}")),
            addr: "127.0.0.1:9722".parse().unwrap(),
        };

        // Old generation cleanup must not delete a newer generation's control port.
        let old = make_desc(INSTANCE_A, 101);
        let new = make_desc(INSTANCE_B, 202);
        publish_control(&paths, &"a".repeat(64), &old).unwrap();
        publish_control(&paths, &"b".repeat(64), &new).unwrap();
        write_private_atomic(&paths.control_port(), b"port-new").unwrap();
        remove_control_if_matches(&paths, &old.instance_id);
        assert!(paths.control_port().exists());

        // Matching generation cleanup removes descriptor, token, and control port.
        remove_control_if_matches(&paths, &new.instance_id);
        assert!(!paths.descriptor().exists());
        assert!(!paths.token().exists());
        assert!(!paths.control_port().exists());

        // Stale cleanup on dead PID removes control port alongside descriptor and token.
        #[cfg(any(unix, windows))]
        {
            let stale = make_desc(INSTANCE_A, 2_000_000_000);
            publish_control(&paths, &"a".repeat(64), &stale).unwrap();
            write_private_atomic(&paths.control_port(), b"port-stale").unwrap();
            assert!(read_live_control(&paths).unwrap().is_none());
            assert!(!paths.descriptor().exists());
            assert!(!paths.token().exists());
            assert!(!paths.control_port().exists());
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_loopback_control_listener_triggers_shutdown_only_on_matching_instance_id() {
        let directory = crate::test_support::private_tempdir();
        let storage = StoragePaths::from_data_dir(directory.path());
        let paths = DaemonPaths::from_storage(&storage);

        let (mut listener, stop_cancel) =
            start_windows_control_listener(&paths.control_port(), INSTANCE_A.to_string()).unwrap();
        assert!(listener.port().is_some());
        assert!(paths.control_port().exists());
        assert_eq!(
            private_problem(SecureTarget::Path(&paths.control_port()), None, true).unwrap(),
            None
        );

        // Malformed payload and mismatched instance id must be ignored.
        send_loopback_datagram(paths.control_port(), b"malformed", None).unwrap();
        send_loopback_datagram(
            paths.control_port(),
            &encode_stop_datagram(INSTANCE_B),
            None,
        )
        .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(120), stop_cancel.cancelled())
                .await
                .is_err(),
            "wrong instance_id or malformed datagram must not trigger shutdown"
        );
        assert!(!stop_cancel.is_cancelled());

        // Matching instance id triggers shutdown promptly.
        send_loopback_datagram(
            paths.control_port(),
            &encode_stop_datagram(INSTANCE_A),
            None,
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), stop_cancel.cancelled())
            .await
            .expect("matching stop datagram must trigger shutdown");
        assert!(stop_cancel.is_cancelled());

        listener.close();
        assert!(listener.port().is_none());
    }

    #[cfg(windows)]
    #[test]
    fn windows_control_files_and_directory_are_private_via_securefile() {
        let directory = crate::test_support::private_tempdir();
        let data_dir = directory.path().join("daemon-data");
        let storage = StoragePaths::from_data_dir(&data_dir);
        let paths = DaemonPaths::from_storage(&storage);

        let descriptor = current_descriptor("127.0.0.1:9722".parse().unwrap()).unwrap();
        assert!(
            descriptor
                .birth_fingerprint
                .as_deref()
                .is_some_and(|fp| fp.starts_with("windows:"))
        );
        assert_eq!(
            classify_descriptor_identity(&descriptor),
            DescriptorIdentity::Exact
        );

        let token = generate_bearer_token().unwrap();
        publish_control(&paths, &token, &descriptor).unwrap();
        let log = open_private_log(&paths.log()).unwrap();
        drop(log);
        sync_directory(&data_dir).unwrap();

        for target in [
            data_dir.as_path(),
            paths.descriptor().as_path(),
            paths.token().as_path(),
            paths.log().as_path(),
            paths.control_lock().as_path(),
        ] {
            assert_eq!(
                private_problem(SecureTarget::Path(target), None, true).unwrap(),
                None,
                "expected Windows securefile privacy on {}",
                target.display()
            );
            require_owner_only(target).unwrap();
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_stop_daemon_falls_back_to_exact_fingerprint_kill_and_cleans_control() {
        let directory = crate::test_support::private_tempdir();
        let storage = StoragePaths::from_data_dir(directory.path());
        let paths = DaemonPaths::from_storage(&storage);

        let mut child = std::process::Command::new("ping")
            .args(["-n", "30", "127.0.0.1"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let pid = i32::try_from(child.id()).unwrap();
        let started_at = process_start_time(pid).unwrap();
        let birth_fingerprint = process_birth_fingerprint(pid).unwrap();
        let descriptor = DaemonDescriptor {
            schema: DAEMON_DESCRIPTOR_SCHEMA,
            instance_id: INSTANCE_A.into(),
            pid,
            pgid: pid,
            started_at,
            birth_fingerprint: Some(birth_fingerprint),
            addr: "127.0.0.1:9722".parse().unwrap(),
        };
        publish_control(&paths, &generate_bearer_token().unwrap(), &descriptor).unwrap();

        let code = stop_daemon_at(&paths, Duration::from_millis(150), Duration::from_secs(5))
            .await
            .unwrap();
        let _ = child.wait();
        assert_eq!(code, ExitCode::SUCCESS);
        assert!(!crate::task::proc::pid_alive(pid));
        assert!(!paths.descriptor().exists());
        assert!(!paths.token().exists());
        assert!(!paths.control_port().exists());
    }
}
